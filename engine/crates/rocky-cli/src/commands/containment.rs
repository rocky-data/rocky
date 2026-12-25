//! Model-failure containment — continue disjoint subgraphs on failure.
//!
//! When a model's build fails, the run loop can *contain* the failure instead
//! of aborting the whole run: the failed model and its downstream closure are
//! withheld, while disjoint subgraphs still materialize. The run then reports a
//! `PartialFailure` with a manifest naming what failed and its blast radius.
//!
//! # Naming (not row-quarantine)
//!
//! This is a different axis from the quality pipeline's *row*-quarantine
//! (`rocky_core::quarantine`), which splits bad *rows* out of one table.
//! Containment operates on the *model graph*: it withholds whole downstream
//! *models* when an upstream fails. The vocabulary here is deliberately
//! distinct — `Contained` / "blocked by" — so a reader never confuses a
//! withheld model with a quarantined row.
//!
//! # Soundness — the closure must be complete, not just the declared graph
//!
//! The invariant is absolute: **a downstream of a failed model must never build
//! on that failure's stale or missing output.** So the closure is *conservative
//! and fail-closed*, and it does **not** trust the declared dependency graph
//! (`dag_nodes`) as complete or authoritative. Two escape hatches make a naive
//! `dag_nodes`-only closure unsound, and both are closed here:
//!
//! 1. **Physical-table reads.** A raw-SQL model can read a producer's *target
//!    table by physical name* (`marts.orders_current`) instead of by model name
//!    (`ref(stage_orders)`). That read produces no `dag_nodes` edge, so a
//!    `dag_nodes`-only closure would let the model build on the failed
//!    producer's stale output. We therefore resolve every physical `FROM`/`JOIN`
//!    read against the set of **produced targets** ([`ProducerIndex`]) and add
//!    an implicit containment edge when a read matches a produced target — so a
//!    model reading a failed model's output, by `ref()` *or* by physical name,
//!    is withheld. A read that resolves to no produced target is a genuinely
//!    external table this run does not produce, so a run failure cannot make it
//!    stale — no edge, build allowed.
//! 2. **Unprovable read sets.** If a model's reads cannot be fully enumerated
//!    (`rocky_sql::lineage_complete::containment_read_set` is `None` — a table
//!    function, `PIVOT`, `UNNEST`, `TABLE t`, a single-quoted table name, `WITH RECURSIVE`,
//!    unparseable SQL; CTE bodies, sub-queries and set-operation branches are
//!    listed, #2737) or a physical read is
//!    ambiguous (matches producers in more than one catalog), we cannot *prove*
//!    the model is disjoint from the failure set. Such a model **fails closed**:
//!    once any failure has occurred it is contained, never built.
//!
//! The closure is evaluated layer-by-layer in topological order, poisoning every
//! withheld model as it goes, so a one-hop upstream check is transitively
//! complete. When `contain_failures` is on, execution layers are recomputed over
//! this full edge set ([`ContainmentLedger::augmented_layers`]) so a reader is
//! scheduled strictly after every producer it reads — closing the same-layer
//! `--parallel` race for *resolvable* reads.
//!
//! # Cycle policy
//!
//! A read that may be a table or a `WITH` name, depending on the warehouse,
//! is ordered like a bare read, one tier below it (#2696, #3038).
//!
//! A cycle through declared (`depends_on`) or qualified-name edges cannot be
//! ordered, so it is contained (fail closed, a `<cycle>` run error). A
//! **bare-name** read edge is a search-path guess: when it would close a cycle
//! it is dropped from the *ordering* and reported as a warning — the same
//! policy as the fail-fast physical-read derivation
//! (`rocky_core::physical_edges`). When two models bare-read each other's
//! tables, both directions are dropped, because neither guess outranks the
//! other. The `catalog.table` reading of a two-part read (#2824) is a guess of
//! the same strength and follows the same policy. A dropped edge stays in the
//! containment closure, so a producer that is already failed (a compile
//! failure) still withholds its bare reader. What it no longer guarantees is
//! the order: the bare reader can run before, or in the same layer as, the
//! producer it reads.
//!
//! # Guarantee scope
//!
//! Failure containment is **guaranteed** for dependencies declared with
//! `depends_on` in a model's sidecar — Rocky has no `ref()`; that is dbt's, and
//! only the dbt importer parses it — and for physical reads Rocky can
//! statically resolve — 2-part `schema.table` (on DuckDB also `catalog.table`),
//! 3-part `catalog.schema.table`, quoted or unquoted. Those are folded into both
//! the closure and the execution ordering, so a downstream of a failure is never
//! built on its stale/missing output.
//!
//! Reads Rocky **cannot enumerate** — anything
//! `rocky_sql::lineage_complete::containment_read_set` returns `None` for (an
//! "uncertain" model) — are handled on a **best-effort** basis
//! *identical to a normal fail-fast run*. An uncertain model with a known failed
//! upstream is contained (the fail-closed belt in [`ContainmentLedger::evaluate`]),
//! but because its reads yield no ordering edge, under `--parallel` a same-layer
//! uncertain reader of a failing producer can still materialize on stale data —
//! **exactly as plain fail-fast does** in that case (verified by the
//! `containment_matches_fail_fast_for_same_layer_uncertain_read` parity test).
//! This is a documented boundary, not a regression: the achievable guarantee is
//! *containment never materializes anything fail-fast wouldn't*. Chasing the
//! absolute bar would mean containing every CTE model, which would false-fail
//! healthy projects. **Declare the dependency with `ref()` for a hard guarantee.**

use std::collections::{BTreeSet, HashMap, HashSet};

use rocky_core::physical_edges::unquote_identifier;
use rocky_core::traits::WarehouseAdapter;

/// How the run's warehouse can bind a two-part name `x.table`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum TwoPartReading {
    /// As `schema.table` only: every warehouse but DuckDB.
    SchemaTable,
    /// DuckDB: as `schema.table` or `catalog.table` (#2824).
    SchemaOrCatalogTable {
        /// Where the warehouse puts a target with an empty catalog
        /// (`WarehouseAdapter::default_catalog`), or `None` when it cannot
        /// say. It lets a `<default catalog>.table` read match such a target.
        default_catalog: Option<String>,
    },
}

impl TwoPartReading {
    /// The reading for a dialect, by its `SqlDialect::name` (the same string as
    /// its adapter `type`).
    pub(crate) fn for_dialect(dialect: &str, default_catalog: Option<String>) -> Self {
        if dialect == "duckdb" {
            Self::SchemaOrCatalogTable { default_catalog }
        } else {
            Self::SchemaTable
        }
    }

    /// The reading for the warehouse a run executes on.
    pub(crate) fn of(warehouse: &dyn WarehouseAdapter) -> Self {
        Self::for_dialect(warehouse.dialect().name(), warehouse.default_catalog())
    }

    /// Whether a two-part read `x.table` may also name `catalog.table`. Only
    /// DuckDB reads it so; every other warehouse reads `schema.table`.
    pub(crate) fn reads_catalog_table(&self) -> bool {
        matches!(self, Self::SchemaOrCatalogTable { .. })
    }
}

/// Index of every model's produced target, for resolving a physical `FROM` /
/// `JOIN` read back to the model that produces that table.
///
/// Four lookups mirror how a physical read can be written:
/// - `by_full` — an explicit 3-part `catalog.schema.table` read matches a
///   producer's full target exactly.
/// - `by_schema_table` — a 2-part `schema.table` read omits the catalog; it
///   matches producers on `(schema, table)`. More than one producer (across
///   catalogs) sharing that `(schema, table)` is *ambiguous* → fail closed.
/// - `by_catalog_table` — the other reading of a 2-part read, filled only for a
///   DuckDB run ([`TwoPartReading`]). DuckDB also binds `x.table` as
///   `catalog.table`, in that catalog's default schema (#2824). Rocky does not
///   model which schema that is, so every schema of the catalog matches. See
///   [`ReadResolution::CatalogTable`].
/// - `by_table` — a bare 1-part read (`orders_current`) resolved via the
///   session default schema. We do NOT model per-dialect `search_path`
///   precisely (getting it wrong is the unsound direction); instead a bare read
///   colliding with a producer's target table **in any schema** is treated as a
///   *candidate* edge to each such producer, so the reader is contained iff at
///   least one candidate producer is poisoned. This over-contains only when a
///   bare read literally matches a failed producer's output table — the
///   acceptable direction; a bare read matching no producer table is external.
///
/// All keys are lowercased. A model appears once per lookup. A reader whose
/// warehouse matches names by exact spelling (`exact_readers`) then drops the
/// producers its read does not spell (#3230).
pub(crate) struct ProducerIndex {
    by_full: HashMap<(String, String, String), Vec<String>>,
    by_schema_table: HashMap<(String, String), Vec<String>>,
    by_catalog_table: HashMap<(String, String), Vec<String>>,
    by_table: HashMap<String, Vec<String>>,
    /// `model name → its target as configured`, `[catalog, schema, table]`.
    targets: HashMap<String, [String; 3]>,
    /// Readers for which `Orders` and `orders` are two tables.
    exact_readers: HashSet<String>,
}

/// How a single physical read resolves against the produced targets.
#[derive(Debug)]
pub(crate) enum ReadResolution {
    /// Resolves to one or more candidate producers — each is added as a
    /// containment edge, so the reader is blocked iff at least one is poisoned.
    /// Exactly one candidate for an unambiguous 2/3-part read; possibly several
    /// for a bare 1-part read that collides with a producer target table across
    /// schemas.
    Edges(Vec<String>),
    /// A 2-part read that matches a producer as `catalog.table` (#2824). Every
    /// candidate is a containment edge. With more than one candidate the read
    /// also cannot be attributed, so the reader fails closed as well.
    CatalogTable {
        /// The one producer the read matches as `schema.table`, when exactly
        /// one does. Its edge is ordered like any qualified read.
        schema_edge: Option<String>,
        /// Every other candidate. Never empty. These edges order the run like
        /// bare reads: one that would close a cycle is left out of the order.
        other_edges: Vec<String>,
    },
    /// A qualified (2/3-part) read matching more than one produced target
    /// (multi-catalog collision), or an un-canonicalizable identity — cannot be
    /// attributed, so the reader fails closed.
    Ambiguous,
    /// Matches no produced target — a genuinely external table this run does
    /// not produce, which a run failure cannot make stale.
    External,
}

impl ReadResolution {
    /// Every producer the read may bind to. Empty for a read that is external,
    /// or ambiguous without a known candidate set.
    pub(crate) fn candidates(&self) -> Vec<&String> {
        match self {
            Self::Edges(models) => models.iter().collect(),
            Self::CatalogTable {
                schema_edge,
                other_edges,
            } => schema_edge.iter().chain(other_edges).collect(),
            Self::Ambiguous | Self::External => Vec::new(),
        }
    }

    /// Whether the read cannot be attributed, so its reader fails closed. A
    /// bare read with several candidates is not ambiguous in this sense.
    pub(crate) fn is_ambiguous(&self) -> bool {
        match self {
            Self::Ambiguous => true,
            Self::CatalogTable { .. } => self.candidates().len() > 1,
            Self::Edges(_) | Self::External => false,
        }
    }
}

impl ProducerIndex {
    /// The index of every model of `project`, for the reads of its models.
    /// Each reader matches names as its own warehouse does.
    pub(crate) fn of_project(
        project: &rocky_compiler::project::Project,
        reading: &TwoPartReading,
    ) -> Self {
        let mut index = Self::build(
            project.models.iter().map(|m| {
                (
                    m.config.name.as_str(),
                    m.config.target.catalog.as_str(),
                    m.config.target.schema.as_str(),
                    m.config.target.table.as_str(),
                )
            }),
            reading,
        );
        index.exact_readers = project
            .models
            .iter()
            .map(|m| &m.config.name)
            .filter(|name| project.target_dialects.matches_names_exactly(name))
            .cloned()
            .collect();
        index
    }

    /// Build from `(model_name, catalog, schema, table)` tuples. `reading`
    /// says whether a 2-part read can also name a `catalog.table`.
    pub(crate) fn build<'a, I>(models: I, reading: &TwoPartReading) -> Self
    where
        I: IntoIterator<Item = (&'a str, &'a str, &'a str, &'a str)>,
    {
        let mut by_full: HashMap<(String, String, String), Vec<String>> = HashMap::new();
        let mut by_schema_table: HashMap<(String, String), Vec<String>> = HashMap::new();
        let mut by_catalog_table: HashMap<(String, String), Vec<String>> = HashMap::new();
        let mut by_table: HashMap<String, Vec<String>> = HashMap::new();
        let mut targets: HashMap<String, [String; 3]> = HashMap::new();
        // `None`: no `catalog.table` reading at all.
        let default_catalog = match reading {
            TwoPartReading::SchemaTable => None,
            TwoPartReading::SchemaOrCatalogTable { default_catalog } => Some(
                default_catalog
                    .as_deref()
                    .unwrap_or_default()
                    .to_lowercase(),
            ),
        };
        for (name, catalog, schema, table) in models {
            targets.insert(
                name.to_string(),
                [catalog, schema, table].map(unquote_identifier),
            );
            let (c, s, t) = (
                catalog.to_lowercase(),
                schema.to_lowercase(),
                table.to_lowercase(),
            );
            if let Some(default_catalog) = &default_catalog {
                let read_catalog = if c.is_empty() { default_catalog } else { &c };
                if !read_catalog.is_empty() {
                    by_catalog_table
                        .entry((read_catalog.clone(), t.clone()))
                        .or_default()
                        .push(name.to_string());
                }
            }
            by_full
                .entry((c, s.clone(), t.clone()))
                .or_default()
                .push(name.to_string());
            by_schema_table
                .entry((s, t.clone()))
                .or_default()
                .push(name.to_string());
            by_table.entry(t).or_default().push(name.to_string());
        }
        Self {
            by_full,
            by_schema_table,
            by_catalog_table,
            by_table,
            targets,
            exact_readers: HashSet::new(),
        }
    }

    /// `read` as a read of `reader` is compared and reported: as written where
    /// names match by exact spelling, else lowercased.
    fn read_as(&self, reader: &str, read: &str) -> String {
        if self.exact_readers.contains(reader) {
            read.to_string()
        } else {
            read.to_lowercase()
        }
    }

    /// Resolve one physical read identity of the model `reader` to a produced
    /// target.
    ///
    /// The identity is first canonicalized ([`identifier_parts`]) so a
    /// quoted read (`"main"."orders_current"`, `` `main`.`orders_current` ``,
    /// mixed) matches the clean producer keys — the producer side is built from
    /// structured `config.target` parts and carries no quotes. A read that
    /// cannot be cleanly canonicalized (unbalanced quotes, an empty segment, or
    /// a quoted segment with an embedded dot that can't be slotted into the
    /// `schema.table` index) resolves to [`ReadResolution::Ambiguous`] so the
    /// reader **fails closed**.
    ///
    /// A bare (1-part) read is resolved against producer target-table names
    /// (`by_table`): a caller-known model name is skipped upstream (it is a
    /// `ref()` edge), so a bare read that reaches here and matches a producer's
    /// target table is a candidate edge to that producer. A qualified read
    /// (2/3-part) resolves uniquely or is [`ReadResolution::Ambiguous`], except
    /// that a 2-part read matching a producer as `catalog.table` is
    /// [`ReadResolution::CatalogTable`]; a read
    /// with more than three parts is out of range → [`ReadResolution::External`].
    pub(crate) fn resolve(&self, reader: &str, read: &str) -> ReadResolution {
        let Some(written) = identifier_parts(read) else {
            // Un-canonicalizable — cannot attribute the read; fail closed.
            return ReadResolution::Ambiguous;
        };
        let parts: Vec<String> = written.iter().map(|p| p.to_lowercase()).collect();
        let exact = self.exact_readers.contains(reader);
        // The lookups are keyed folded. On a warehouse that matches names by
        // exact spelling, keep only the producers whose target the read spells
        // (table last). This runs before the ambiguity test: `Orders` and
        // `orders` are then two tables, not two candidates.
        let spelled = |found: Option<&Vec<String>>| -> Vec<String> {
            found
                .into_iter()
                .flatten()
                .filter(|model| {
                    !exact
                        || self.targets.get(*model).is_some_and(|target| {
                            written
                                .iter()
                                .rev()
                                .zip(target.iter().rev())
                                .all(|(r, t)| r == t)
                        })
                })
                .cloned()
                .collect()
        };
        match parts.as_slice() {
            // Qualified reads must resolve to exactly one producer; a collision
            // (duplicate exact target, or multi-catalog `schema.table`) can't be
            // attributed, so it fails closed.
            [catalog, schema, table] => Self::qualified(spelled(self.by_full.get(&(
                catalog.clone(),
                schema.clone(),
                table.clone(),
            )))),
            [qualifier, table] => {
                let key = (qualifier.clone(), table.clone());
                // Only DuckDB reads `catalog.table`, and it ignores case.
                self.two_part(&key, spelled(self.by_schema_table.get(&key)))
            }
            // Bare read: every producer whose target table matches is a
            // candidate — contain iff at least one is poisoned. No match ⇒
            // genuinely external ⇒ build (no over-containment).
            [table] => match spelled(self.by_table.get(table)) {
                none if none.is_empty() => ReadResolution::External,
                candidates => ReadResolution::Edges(candidates),
            },
            _ => ReadResolution::External,
        }
    }

    /// Resolve a 2-part read, which is `schema.table` or `catalog.table`
    /// (#2824). `by_schema` are its `schema.table` producers. Without a
    /// `catalog.table` match it is a plain qualified read.
    fn two_part(&self, key: &(String, String), by_schema: Vec<String>) -> ReadResolution {
        let mut other_edges: Vec<String> = self
            .by_catalog_table
            .get(key)
            .into_iter()
            .flatten()
            .filter(|model| !by_schema.contains(model))
            .cloned()
            .collect();
        if other_edges.is_empty() {
            return Self::qualified(by_schema);
        }
        let schema_edge = match by_schema.as_slice() {
            [one] => Some(one.clone()),
            several => {
                other_edges.extend(several.iter().cloned());
                None
            }
        };
        ReadResolution::CatalogTable {
            schema_edge,
            other_edges,
        }
    }

    /// Resolve a qualified (2/3-part) read: exactly one producer ⇒ an edge; a
    /// collision ⇒ ambiguous (fail closed); none ⇒ external.
    fn qualified(candidates: Vec<String>) -> ReadResolution {
        match candidates.len() {
            0 => ReadResolution::External,
            1 => ReadResolution::Edges(candidates),
            _ => ReadResolution::Ambiguous,
        }
    }
}

/// Split a possibly-quoted SQL table identifier into its unquoted parts, in
/// the case each is written in, or `None` when it can't be cleanly canonicalized.
///
/// The read identity arrives from the SQL lineage walk, where sqlparser renders
/// an `ObjectName` back to a string **with** its original quote characters
/// (`"main"."orders_current"`), while the producer index keys are the clean,
/// structured `config.target` parts. Matching therefore requires stripping the
/// quotes the same way for the read side. Quote styles recognized: double-quote
/// `"…"` (DuckDB / Snowflake / Postgres), backtick `` `…` `` (BigQuery /
/// Databricks), bracket `[…]` (T-SQL). Inside a quoted segment a `.` is a
/// literal, not a separator; a doubled closing quote (`""`, ` `` `) is an
/// escaped quote character, as is `]]` inside brackets.
///
/// Returns `None` — so the caller **fails closed** — on any identity that can't
/// be unambiguously slotted into the `schema.table` index: unbalanced quotes, an
/// empty segment (`a..b`, a trailing dot), or a segment that after unquoting
/// still contains a `.` (a quoted identifier with an embedded dot). Doing string
/// surgery here rather than a naive `replace('"', "")` is deliberate — the naive
/// form would mis-split a quoted identifier that legitimately contains a dot.
fn identifier_parts(read: &str) -> Option<Vec<String>> {
    let mut parts: Vec<String> = Vec::new();
    let mut cur = String::new();
    let mut chars = read.chars().peekable();
    while let Some(ch) = chars.next() {
        match ch {
            '"' | '`' | '[' => {
                let close = if ch == '[' { ']' } else { ch };
                loop {
                    match chars.next() {
                        // Unbalanced quote — cannot canonicalize.
                        None => return None,
                        Some(c) if c == close => {
                            // A doubled closing quote (`""`, ` `` `, `]]`) is
                            // an escaped literal, not the end of the segment.
                            if chars.peek() == Some(&close) {
                                chars.next();
                                cur.push(close);
                            } else {
                                break;
                            }
                        }
                        Some(c) => cur.push(c),
                    }
                }
            }
            '.' => parts.push(std::mem::take(&mut cur)),
            c => cur.push(c),
        }
    }
    parts.push(cur);
    // An empty segment or an embedded dot (from a quoted identifier) can't be
    // slotted into the `schema.table` index — fail closed.
    if parts.iter().any(|p| p.is_empty() || p.contains('.')) {
        return None;
    }
    Some(parts)
}

/// Conservative, fail-closed downstream-closure tracker for one run.
///
/// Holds, per model, its full containment-upstream set (`ref()` deps ∪ resolved
/// physical-target edges) plus an `uncertain` flag for models whose disjointness
/// from the failure set cannot be proven; and the *poison set* — the union of
/// failed and withheld models.
pub(crate) struct ContainmentLedger {
    /// `model name → its containment upstreams` (ref-deps ∪ physical edges).
    upstreams: HashMap<String, Vec<String>>,
    /// `model name → the upstreams it reaches ONLY by a bare (1-part) read or
    /// by the `catalog.table` reading of a 2-part read` — not by a declared
    /// dependency and not by another qualified read. A subset of
    /// `upstreams`. [`Self::augmented_layers`] may drop these from the
    /// ordering when they close a cycle; the closure keeps them.
    bare_upstreams: HashMap<String, BTreeSet<String>>,
    /// `model name → the upstreams it reaches ONLY by a read that may be a
    /// `WITH` name` (#2696). A subset of `upstreams`, disjoint from
    /// `bare_upstreams`. These are the weakest guesses, ordered last.
    unsure_upstreams: HashMap<String, BTreeSet<String>>,
    /// Models whose read set could not be proven complete / unambiguous — they
    /// fail closed once any failure has occurred.
    uncertain: HashSet<String>,
    /// `model name → the reads that could not be matched to one producer`.
    /// Only for the message of a fail-closed withhold; [`Self::evaluate`]
    /// reads `uncertain`, not this.
    ambiguous_reads: HashMap<String, BTreeSet<String>>,
    /// Every model the ledger was told about (run-set coverage). A model queried
    /// but never added is treated as uncertain (fail closed).
    known: HashSet<String>,
    /// Failed ∪ withheld model names.
    poison: BTreeSet<String>,
}

/// The verdict for one model: whether to withhold it, and why.
pub(crate) struct ContainmentDecision {
    /// The poisoned models that make it unsafe to build — a proven upstream
    /// block names those upstreams; a fail-closed block names the current
    /// failure set.
    pub blocked_by: Vec<String>,
    /// `true` when contained by the conservative belt (unprovable disjointness),
    /// not by a proven poisoned upstream.
    pub fail_closed: bool,
}

/// Execution layers over the augmented containment graph, plus any models that
/// couldn't be ordered because a declared or qualified edge formed a cycle, and
/// the bare-read edges dropped from the ordering to avoid a cycle.
#[derive(Debug)]
pub(crate) struct LayerPlan {
    /// Topological execution layers (longest-path) over ref ∪ physical ∪ bare
    /// edges, minus the dropped bare edges below. A reader is strictly later
    /// than every producer it reads, except across a dropped bare edge.
    pub layers: Vec<Vec<String>>,
    /// Models in — or downstream of — a cycle of declared or qualified edges.
    /// They can't be safely ordered, so the caller contains them (fail
    /// closed). Empty in the common acyclic case.
    pub cyclic: Vec<String>,
    /// `(reader, producer)` bare-read, `catalog.table` or unsure-read edges
    /// skipped because each would close a cycle over the edges already placed. Sorted. The reader is still
    /// withheld when the producer is poisoned before it runs.
    pub skipped_bare_edges: Vec<(String, String)>,
    /// `(a, b)` pairs, `a < b`, where each model bare-reads the other's table.
    /// Both directions are dropped from the ordering. Sorted.
    pub mutual_bare_pairs: Vec<(String, String)>,
    /// `(a, b)` pairs, `a < b`, where each model reads the other's table by a
    /// read that may be a `WITH` name. Both directions are dropped from the
    /// ordering. Sorted.
    pub mutual_unsure_pairs: Vec<(String, String)>,
}

impl ContainmentLedger {
    pub(crate) fn new() -> Self {
        Self {
            upstreams: HashMap::new(),
            bare_upstreams: HashMap::new(),
            unsure_upstreams: HashMap::new(),
            uncertain: HashSet::new(),
            ambiguous_reads: HashMap::new(),
            known: HashSet::new(),
            poison: BTreeSet::new(),
        }
    }

    /// Register one model with its `ref()` deps, its enumerated physical reads,
    /// whether that read set is provably complete, and the producer index.
    ///
    /// Computes the model's full containment-upstream set (ref-deps ∪ physical
    /// edges to produced targets) and marks it `uncertain` when the read set is
    /// not provably complete or any physical read is ambiguous.
    pub(crate) fn add_model(
        &mut self,
        name: &str,
        ref_deps: &[String],
        reads: &[String],
        reads_complete: bool,
        producers: &ProducerIndex,
    ) {
        self.known.insert(name.to_string());
        let mut ups: BTreeSet<String> = ref_deps.iter().cloned().collect();
        // Upstreams reached by a guess: a bare (1-part) read, or the
        // `catalog.table` reading of a 2-part read. Those also reached by a
        // declared dependency or a qualified read are removed below: only a
        // guess-only edge is one the ordering may drop.
        let mut bare: BTreeSet<String> = BTreeSet::new();
        let mut strong: BTreeSet<String> = ref_deps.iter().cloned().collect();
        // A read set we cannot fully enumerate cannot prove disjointness.
        let mut uncertain = !reads_complete;
        let mut ambiguous: BTreeSet<String> = BTreeSet::new();
        for read in reads {
            let read = &producers.read_as(name, read);
            // A bare read is "already covered" only when the resolver made the
            // SAME call — ref-edge derivation is case-sensitive on the
            // as-written identifier, so the test must be exact membership in
            // `ref_deps`, not membership in the model-name set: a
            // case-differing bare read (`FROM ORDERS` for model `orders`) has
            // NO ref edge, and skipping it here dropped the dependency
            // entirely (where the warehouse ignores case, it IS a real data
            // dependency). Anything
            // not exactly covered falls through to producer resolution, which
            // is set-deduped and fail-closed.
            if ref_deps.iter().any(|d| d == read) {
                continue;
            }
            let resolution = producers.resolve(name, read);
            if resolution.is_ambiguous() {
                uncertain = true;
                ambiguous.insert(read.clone());
            }
            match resolution {
                // A physical read of one-or-more producers' target(s). Each is a
                // candidate edge (self-reads excluded); the model is blocked iff
                // at least one candidate is poisoned.
                ReadResolution::Edges(producers) => {
                    let is_bare = identifier_parts(read).is_some_and(|p| p.len() == 1);
                    for producer in producers {
                        if producer != name {
                            if is_bare {
                                bare.insert(producer.clone());
                            } else {
                                strong.insert(producer.clone());
                            }
                            ups.insert(producer);
                        }
                    }
                }
                // Edges to every candidate, so no reading loses its order or
                // its block (#2824).
                ReadResolution::CatalogTable {
                    schema_edge,
                    other_edges,
                } => {
                    for producer in schema_edge.into_iter().filter(|p| p != name) {
                        strong.insert(producer.clone());
                        ups.insert(producer);
                    }
                    for producer in other_edges.into_iter().filter(|p| p != name) {
                        bare.insert(producer.clone());
                        ups.insert(producer);
                    }
                }
                // Ambiguous: no bounded producer set (marked uncertain above).
                // External: a run failure cannot make it stale.
                ReadResolution::Ambiguous | ReadResolution::External => {}
            }
        }
        self.unsure_upstreams.remove(name);
        self.upstreams
            .insert(name.to_string(), ups.into_iter().collect());
        let bare_only: BTreeSet<String> = bare.difference(&strong).cloned().collect();
        if bare_only.is_empty() {
            self.bare_upstreams.remove(name);
        } else {
            self.bare_upstreams.insert(name.to_string(), bare_only);
        }
        if uncertain {
            self.uncertain.insert(name.to_string());
        }
        if ambiguous.is_empty() {
            self.ambiguous_reads.remove(name);
        } else {
            self.ambiguous_reads.insert(name.to_string(), ambiguous);
        }
    }

    /// Add the reads of an already registered model that may each be a table
    /// or a `WITH` name (#2696). Call after [`Self::add_model`].
    ///
    /// A producer such a read may reach is a containment upstream like any
    /// other. Its edge is the weakest in the ordering, unless the model also
    /// reaches that producer by another read or a declared dependency.
    pub(crate) fn add_unsure_reads(
        &mut self,
        name: &str,
        reads: &[String],
        producers: &ProducerIndex,
    ) {
        let ups = self.upstreams.entry(name.to_string()).or_default();
        let mut unsure: BTreeSet<String> = BTreeSet::new();
        for read in reads {
            let read = &producers.read_as(name, read);
            let resolution = producers.resolve(name, read);
            if resolution.is_ambiguous() {
                self.uncertain.insert(name.to_string());
                self.ambiguous_reads
                    .entry(name.to_string())
                    .or_default()
                    .insert(read.clone());
            }
            unsure.extend(
                resolution
                    .candidates()
                    .into_iter()
                    .filter(|p| *p != name && !ups.contains(p))
                    .cloned(),
            );
        }
        if !unsure.is_empty() {
            ups.extend(unsure.iter().cloned());
            self.unsure_upstreams.insert(name.to_string(), unsure);
        }
    }

    /// Why `model`'s reads cannot be proven disjoint from the failure set, in
    /// words: the reads that match no single producer, or that its read set
    /// cannot be fully listed. For the message of a fail-closed withhold.
    pub(crate) fn uncertain_reads(&self, model: &str) -> String {
        if !self.known.contains(model) {
            return "Rocky has no read set for it".to_string();
        }
        match self.ambiguous_reads.get(model) {
            Some(reads) => format!(
                "its read(s) {} cannot be matched to one model",
                reads.iter().cloned().collect::<Vec<_>>().join(", ")
            ),
            None => "its reads cannot be fully listed".to_string(),
        }
    }

    /// Seed the poison set with already-known failed models (e.g. compile
    /// failures excluded from execution). Their downstreams are withheld like a
    /// runtime failure's.
    pub(crate) fn seed_failed<I>(&mut self, models: I)
    where
        I: IntoIterator<Item = String>,
    {
        self.poison.extend(models);
    }

    /// Add a model to the poison set — a failed cause *or* a withheld
    /// downstream. Either way its descendants must be withheld, so both extend
    /// the closure identically.
    pub(crate) fn poison(&mut self, model: &str) {
        self.poison.insert(model.to_string());
    }

    /// Decide whether `model` must be withheld this run.
    ///
    /// - Any containment upstream (ref or physical) is poisoned ⇒ contained,
    ///   naming those upstreams (`fail_closed = false`).
    /// - Otherwise, if a failure has occurred (`poison` non-empty) and the model
    ///   is *uncertain* — unprovable read set, an ambiguous read, or unknown to
    ///   the ledger — ⇒ contained by the fail-closed belt, naming the current
    ///   failure set (`fail_closed = true`).
    /// - Otherwise ⇒ `None` (safe to build).
    pub(crate) fn evaluate(&self, model: &str) -> Option<ContainmentDecision> {
        let mut blockers: Vec<String> = self
            .upstreams
            .get(model)
            .map(|ups| {
                ups.iter()
                    .filter(|u| self.poison.contains(*u))
                    .cloned()
                    .collect()
            })
            .unwrap_or_default();
        if !blockers.is_empty() {
            blockers.sort();
            blockers.dedup();
            return Some(ContainmentDecision {
                blocked_by: blockers,
                fail_closed: false,
            });
        }
        let failure_occurred = !self.poison.is_empty();
        let is_uncertain = self.uncertain.contains(model) || !self.known.contains(model);
        if failure_occurred && is_uncertain {
            return Some(ContainmentDecision {
                blocked_by: self.poison.iter().cloned().collect(),
                fail_closed: true,
            });
        }
        None
    }

    /// Compute execution layers over the **full containment edge set** (ref()
    /// deps ∪ resolved physical/bare-read producer edges), so a reader is
    /// scheduled strictly after every producer it reads by any edge kind — the
    /// ordering guarantee that closes the same-layer `--parallel` race.
    ///
    /// Longest-path layering ([`rocky_ir::dag::execution_layers`]) places a node
    /// one layer after its deepest dependency, so no two models in the same
    /// layer share a containment edge, except across a bare edge dropped below
    /// to avoid a cycle; combined with the executor's per-layer
    /// barrier, every prior failure is poisoned before the next layer is
    /// evaluated.
    ///
    /// **Bare edge closing a cycle → dropped from the ordering.** "Bare" here
    /// includes the `catalog.table` reading of a 2-part read. Declared and
    /// other qualified edges are placed first. Then, if two models bare-read each
    /// other's tables, both directions are dropped
    /// ([`LayerPlan::mutual_bare_pairs`]). Each remaining bare-only edge is
    /// added in sorted `(reader, producer)` order, then each unsure-read edge
    /// the same way ([`LayerPlan::mutual_unsure_pairs`]), and skipped
    /// ([`LayerPlan::skipped_bare_edges`]) when the producer already depends,
    /// directly or transitively, on the reader. The dropped edges stay in
    /// `upstreams`, so [`Self::evaluate`] still withholds the reader of a
    /// producer that is poisoned before the reader runs.
    ///
    /// **Cycle of declared or qualified edges → fail closed.** Such a cycle
    /// cannot be ordered. Rather than let the topological sort silently drop
    /// the cyclic nodes, they are returned in [`LayerPlan::cyclic`] (the stuck
    /// set — the cycle plus everything downstream of it) for the caller to
    /// *contain*, and only the acyclic remainder is layered.
    pub(crate) fn augmented_layers(&self) -> LayerPlan {
        use std::collections::BTreeMap;

        use rocky_ir::dag::{self, DagError, DagNode};

        // Augmented graph, restricted to known models. Sorted maps keep the
        // choice of skipped bare edge independent of hash order.
        let mut depends_on: BTreeMap<String, BTreeSet<String>> = BTreeMap::new();
        let mut bare_edges: BTreeSet<(String, String)> = BTreeSet::new();
        let mut unsure_edges: BTreeSet<(String, String)> = BTreeSet::new();
        for model in &self.known {
            let bare = self.bare_upstreams.get(model);
            let unsure = self.unsure_upstreams.get(model);
            let strong = depends_on.entry(model.clone()).or_default();
            for up in self.upstreams.get(model).into_iter().flatten() {
                if !self.known.contains(up) {
                    continue;
                }
                if bare.is_some_and(|b| b.contains(up)) {
                    bare_edges.insert((model.clone(), up.clone()));
                } else if unsure.is_some_and(|u| u.contains(up)) {
                    unsure_edges.insert((model.clone(), up.clone()));
                } else {
                    strong.insert(up.clone());
                }
            }
        }

        let mut mutual_bare_pairs: Vec<(String, String)> = Vec::new();
        let mut mutual_unsure_pairs: Vec<(String, String)> = Vec::new();
        let mut skipped_bare_edges: Vec<(String, String)> = Vec::new();
        // Bare guesses are all placed before any unsure one, so the weaker
        // guess is the one left out when the two contradict.
        for (edges, mutual) in [
            (&bare_edges, &mut mutual_bare_pairs),
            (&unsure_edges, &mut mutual_unsure_pairs),
        ] {
            for (reader, producer) in edges {
                if edges.contains(&(producer.clone(), reader.clone())) {
                    if reader < producer {
                        mutual.push((reader.clone(), producer.clone()));
                    }
                    continue;
                }
                // reader→producer closes a cycle iff producer already reaches
                // reader over the edges placed so far.
                if reaches(&depends_on, producer, reader) {
                    skipped_bare_edges.push((reader.clone(), producer.clone()));
                    continue;
                }
                depends_on
                    .entry(reader.clone())
                    .or_default()
                    .insert(producer.clone());
            }
        }

        let nodes: Vec<DagNode> = depends_on
            .into_iter()
            .map(|(name, deps)| DagNode {
                name,
                depends_on: deps.into_iter().collect(),
            })
            .collect();

        match dag::execution_layers(&nodes) {
            Ok(layers) => LayerPlan {
                layers,
                cyclic: Vec::new(),
                skipped_bare_edges,
                mutual_bare_pairs,
                mutual_unsure_pairs,
            },
            // The stuck set (cycle + downstream) can't be ordered — fail closed:
            // contain it, and layer only the acyclic remainder.
            Err(DagError::CyclicDependency { nodes: stuck, .. }) => {
                let stuck_set: HashSet<&str> = stuck.iter().map(String::as_str).collect();
                let acyclic: Vec<DagNode> = nodes
                    .iter()
                    .filter(|n| !stuck_set.contains(n.name.as_str()))
                    .map(|n| DagNode {
                        name: n.name.clone(),
                        depends_on: n
                            .depends_on
                            .iter()
                            .filter(|d| !stuck_set.contains(d.as_str()))
                            .cloned()
                            .collect(),
                    })
                    .collect();
                let layers = dag::execution_layers(&acyclic).unwrap_or_default();
                let mut cyclic = stuck;
                cyclic.sort();
                LayerPlan {
                    layers,
                    cyclic,
                    skipped_bare_edges,
                    mutual_bare_pairs,
                    mutual_unsure_pairs,
                }
            }
            // `UnknownDependency` cannot arise (deps are filtered to known
            // models), but fail closed if it somehow does: contain everything.
            Err(_) => {
                let mut cyclic: Vec<String> = self.known.iter().cloned().collect();
                cyclic.sort();
                LayerPlan {
                    layers: Vec::new(),
                    cyclic,
                    skipped_bare_edges,
                    mutual_bare_pairs,
                    mutual_unsure_pairs,
                }
            }
        }
    }
}

/// Whether `from` depends, directly or transitively, on `to` over
/// `depends_on`. The visited set keeps the walk finite when the graph already
/// holds a cycle of declared or qualified edges.
pub(crate) fn reaches(
    depends_on: &std::collections::BTreeMap<String, BTreeSet<String>>,
    from: &str,
    to: &str,
) -> bool {
    let mut stack: Vec<&str> = vec![from];
    let mut seen: HashSet<&str> = HashSet::new();
    while let Some(node) = stack.pop() {
        if node == to {
            return true;
        }
        if !seen.insert(node) {
            continue;
        }
        if let Some(deps) = depends_on.get(node) {
            stack.extend(deps.iter().map(String::as_str));
        }
    }
    false
}

/// A human-readable hint telling the operator how to clear a withheld model.
pub(crate) fn unblock_hint(blocked_by: &[String], fail_closed: bool) -> String {
    if fail_closed {
        return match blocked_by {
            [] => "contained conservatively while a failure is unresolved; \
                   declare dependencies via ref()/model name and re-run"
                .to_string(),
            many => format!(
                "contained conservatively: cannot prove this model is independent of the \
                 failed or withheld model(s) {}; declare dependencies via ref()/model name and re-run",
                many.join(", ")
            ),
        };
    }
    match blocked_by {
        [] => "re-run once the upstream failure is resolved".to_string(),
        [one] => format!("resolve upstream '{one}', then re-run"),
        many => format!("resolve upstream(s) {}, then re-run", many.join(", ")),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The plain-run gate (#2824): only DuckDB reads a two-part `x.table` as
    /// `catalog.table` too.
    #[test]
    fn only_duckdb_reads_a_two_part_read_as_catalog_table() {
        assert!(TwoPartReading::for_dialect("duckdb", None).reads_catalog_table());
        for dialect in ["databricks", "snowflake", "bigquery", "postgres", "trino"] {
            assert!(
                !TwoPartReading::for_dialect(dialect, Some("db".to_string())).reads_catalog_table(),
                "{dialect} reads `x.table` as `schema.table` only"
            );
        }
    }

    /// Build a ledger from `(name, ref_deps, sql_reads, reads_complete)` tuples
    /// plus producer `(name, catalog, schema, table)` tuples, driving the same
    /// path `execute_models` uses.
    fn duckdb(default_catalog: Option<&str>) -> TwoPartReading {
        TwoPartReading::for_dialect("duckdb", default_catalog.map(String::from))
    }

    fn ledger(
        models: &[(&str, &[&str], &[&str], bool)],
        producers: &[(&str, &str, &str, &str)],
    ) -> ContainmentLedger {
        // DuckDB, so the tests below see both readings of a 2-part read.
        let index = ProducerIndex::build(producers.iter().copied(), &duckdb(None));
        let mut led = ContainmentLedger::new();
        for (name, deps, reads, complete) in models {
            let deps: Vec<String> = deps.iter().copied().map(String::from).collect();
            let reads: Vec<String> = reads.iter().map(|s| s.to_lowercase()).collect();
            led.add_model(name, &deps, &reads, *complete, &index);
        }
        led
    }

    /// (a) Disjoint subtrees still run; the ref-declared downstream of a failure
    /// is contained.
    #[test]
    fn disjoint_subtree_builds_ref_downstream_contained() {
        let mut led = ledger(
            &[
                ("A", &[], &[], true),
                ("B", &["A"], &["a"], true),
                ("C", &[], &[], true),
                ("D", &["C"], &["c"], true),
            ],
            &[],
        );
        led.poison("A");
        assert!(led.evaluate("B").is_some(), "B depends on failed A");
        assert!(led.evaluate("C").is_none(), "C is disjoint");
        assert!(led.evaluate("D").is_none(), "D is disjoint");
    }

    /// FIX: a case-differing bare read of a model (`FROM ORDERS` for model
    /// `orders`) is a real data dependency — unquoted identifiers are
    /// case-insensitive in every supported warehouse — but ref-edge
    /// derivation is case-sensitive on the as-written identifier, so no
    /// `ref()` edge exists. The old "bare model-name read is already a ref
    /// edge" skip compared against the (lowercased) model-name set and
    /// dropped the dependency entirely: `rollup` built on failed `orders`'
    /// stale output. The skip now requires exact `ref_deps` membership, so
    /// the read falls through to producer resolution and yields the edge.
    #[test]
    fn case_differing_bare_read_of_failed_producer_is_contained() {
        // As collected by the run loop: reads arrive lowercased, so
        // `FROM ORDERS` in rollup's SQL is the read "orders"; model `orders`
        // produces `c.main.orders`. No ref edge (case-sensitive derivation
        // classified `ORDERS` as a raw ref).
        let mut led = ledger(
            &[
                ("orders", &[], &[], true),
                ("rollup", &[], &["orders"], true),
            ],
            &[("orders", "c", "main", "orders")],
        );
        led.poison("orders");
        assert!(
            led.evaluate("rollup").is_some(),
            "a case-differing bare read of a failed producer must be contained"
        );

        // The exact-match skip still dedups a true ref-edge bare read: with
        // the ref edge present the read is already covered, and the verdict
        // is identical (edge via ref_deps).
        let mut led2 = ledger(
            &[
                ("orders", &[], &[], true),
                ("rollup", &["orders"], &["orders"], true),
            ],
            &[("orders", "c", "main", "orders")],
        );
        led2.poison("orders");
        assert!(led2.evaluate("rollup").is_some());
    }

    /// (b) Physical-table read of a failed producer's TARGET is contained even
    /// with no `ref()` edge — the Finding-1 unit-level guard.
    #[test]
    fn physical_target_read_is_contained() {
        // `stage` produces `marts.orders_current`; `rollup` reads it by physical
        // name (2-part) with no ref edge to `stage`.
        let mut led = ledger(
            &[
                ("stage", &[], &["main.raw"], true),
                (
                    "rollup",
                    &["anchor"],
                    &["anchor", "marts.orders_current"],
                    true,
                ),
                ("anchor", &[], &[], true),
            ],
            &[
                ("stage", "", "marts", "orders_current"),
                ("rollup", "", "marts", "rollup"),
                ("anchor", "", "main", "anchor"),
            ],
        );
        led.poison("stage");
        let dec = led.evaluate("rollup").expect("rollup must be contained");
        assert!(
            !dec.fail_closed,
            "contained by a proven physical edge, not the belt"
        );
        assert!(
            dec.blocked_by.contains(&"stage".to_string()),
            "the physical edge must name the producer: {:?}",
            dec.blocked_by
        );
    }

    /// A physical read that matches NO produced target is external — never
    /// contained (a run failure can't make an external table stale).
    #[test]
    fn external_physical_read_is_not_contained() {
        let mut led = ledger(
            &[("m", &[], &["raw_db.orders"], true)],
            &[("other", "", "marts", "orders_current")],
        );
        led.poison("other");
        assert!(led.evaluate("m").is_none(), "external read must build");
    }

    /// A bare (1-part) read of a producer's target table (default-schema
    /// resolution) is contained when that producer is poisoned — via `by_table`,
    /// even though the producer's model name differs from its table name.
    #[test]
    fn bare_read_of_producer_table_is_contained() {
        let mut led = ledger(
            &[
                ("stage", &[], &[], true),
                ("rollup", &["anchor"], &["orders_current"], true),
                ("anchor", &[], &[], true),
            ],
            &[("stage", "", "main", "orders_current")],
        );
        led.poison("stage");
        let dec = led
            .evaluate("rollup")
            .expect("bare read of a failed producer's table ⇒ contained");
        assert!(
            !dec.fail_closed,
            "resolved via a producer edge, not the belt"
        );
        assert!(dec.blocked_by.contains(&"stage".to_string()));
    }

    /// A bare read of a genuine external table (no producer has that table name)
    /// builds — even when an unrelated failure has occurred. The bare-read
    /// resolution must not over-contain every bare read whenever a run fails.
    #[test]
    fn bare_read_of_external_table_builds() {
        let mut led = ledger(
            &[
                ("bad", &[], &[], true),
                ("reader", &["anchor"], &["some_external"], true),
                ("anchor", &[], &[], true),
            ],
            &[("stage", "", "main", "orders_current")], // no producer targets `some_external`
        );
        led.poison("bad");
        assert!(
            led.evaluate("reader").is_none(),
            "a bare external read must build even under an unrelated failure"
        );
    }

    /// Quoted physical reads (double-quote, backtick, and mixed) resolve to the
    /// producer just like the unquoted form and are contained.
    #[test]
    fn quoted_physical_reads_are_contained() {
        for read in [
            "\"marts\".\"orders_current\"",         // double-quoted
            "`marts`.`orders_current`",             // backtick-quoted
            "marts.\"orders_current\"",             // mixed
            "\"cat\".\"marts\".\"orders_current\"", // 3-part quoted
        ] {
            let mut led = ledger(
                &[
                    ("stage", &[], &[], true),
                    ("rollup", &["anchor"], &[read], true),
                    ("anchor", &[], &[], true),
                ],
                &[("stage", "cat", "marts", "orders_current")],
            );
            led.poison("stage");
            let dec = led
                .evaluate("rollup")
                .unwrap_or_else(|| panic!("quoted read {read:?} must be contained"));
            assert!(
                dec.blocked_by.contains(&"stage".to_string()),
                "quoted read {read:?} must name the producer: {:?}",
                dec.blocked_by
            );
        }
    }

    /// A quoted read of a genuinely EXTERNAL table (no producer) is external —
    /// it builds (not over-contained).
    #[test]
    fn quoted_external_read_builds() {
        let mut led = ledger(
            &[("m", &[], &["\"raw\".\"external\""], true)],
            &[("other", "", "marts", "orders_current")],
        );
        led.poison("other");
        assert!(
            led.evaluate("m").is_none(),
            "quoted external read must build"
        );
    }

    /// An un-canonicalizable read (unbalanced quote, or a quoted segment with an
    /// embedded dot) fails closed once a failure has occurred.
    #[test]
    fn uncanonicalizable_read_fails_closed() {
        for read in ["\"main\".\"orders", "\"weird.name\""] {
            let mut led = ledger(
                &[
                    ("bad", &[], &[], true),
                    ("reader", &["anchor"], &[read], true),
                    ("anchor", &[], &[], true),
                ],
                &[("p", "", "marts", "orders")],
            );
            led.poison("bad");
            let dec = led
                .evaluate("reader")
                .unwrap_or_else(|| panic!("un-canonicalizable read {read:?} must fail closed"));
            assert!(
                dec.fail_closed,
                "read {read:?} must trip the fail-closed belt"
            );
        }
    }

    /// Canonicalization unit cases: quote styles, mixed, escapes, and the
    /// fail-closed (`None`) cases.
    #[test]
    fn identifier_parts_cases() {
        let parts = |v: &[&str]| Some(v.iter().copied().map(String::from).collect::<Vec<_>>());
        assert_eq!(identifier_parts("main.orders"), parts(&["main", "orders"]));
        assert_eq!(
            identifier_parts("\"MAIN\".\"Orders\""),
            parts(&["MAIN", "Orders"]),
            "quotes stripped, case kept"
        );
        assert_eq!(
            identifier_parts("`cat`.`marts`.`t`"),
            parts(&["cat", "marts", "t"])
        );
        assert_eq!(
            identifier_parts("main.\"orders\""),
            parts(&["main", "orders"]),
            "mixed quoting"
        );
        // Doubled quote = escaped literal quote within the segment.
        assert_eq!(identifier_parts("\"a\"\"b\""), parts(&["a\"b"]));
        // Fail-closed cases.
        assert_eq!(identifier_parts("\"main\".\"orders"), None, "unbalanced");
        assert_eq!(identifier_parts("\"we.ird\""), None, "embedded dot");
        assert_eq!(identifier_parts("a..b"), None, "empty segment");
        assert_eq!(identifier_parts(".orders"), None, "leading dot");
    }

    /// (c) Fail-closed belt: an unenumerable read set (not provably complete) is
    /// contained once any failure has occurred, never built — Finding-2 /
    /// invariant-1 guard.
    #[test]
    fn unprovable_reads_fail_closed() {
        let mut led = ledger(
            &[
                ("bad", &[], &[], true),
                ("mystery", &["anchor"], &[], false), // reads NOT provably complete
                ("anchor", &[], &[], true),
            ],
            &[],
        );
        // No failure yet ⇒ even an uncertain model may build.
        assert!(led.evaluate("mystery").is_none(), "no failure ⇒ build");
        led.poison("bad");
        let dec = led
            .evaluate("mystery")
            .expect("uncertain ⇒ fail closed after a failure");
        assert!(dec.fail_closed, "contained by the fail-closed belt");
    }

    /// An ambiguous physical read (matches producers in two catalogs) fails
    /// closed once a failure has occurred.
    #[test]
    fn ambiguous_physical_read_fails_closed() {
        let mut led = ledger(
            &[
                ("bad", &[], &[], true),
                ("reader", &["anchor"], &["marts.orders"], true),
                ("anchor", &[], &[], true),
            ],
            &[
                ("p1", "cat_a", "marts", "orders"),
                ("p2", "cat_b", "marts", "orders"),
            ],
        );
        led.poison("bad");
        let dec = led
            .evaluate("reader")
            .expect("ambiguous read ⇒ fail closed");
        assert!(dec.fail_closed);
    }

    /// #2824: a 2-part read that only matches as `catalog.table` is an edge:
    /// contained by the producer itself, and ordered after it.
    #[test]
    fn catalog_table_read_of_failed_producer_is_contained() {
        let mut led = ledger(
            &[
                ("bad", &[], &[], true),
                ("reader", &[], &["c2.bad"], true),
                ("other", &[], &[], true),
            ],
            &[("bad", "c2", "main", "bad")],
        );
        let plan = led.augmented_layers();
        assert!(layer_of(&plan, "reader") > layer_of(&plan, "bad"));
        led.poison("other");
        assert!(
            led.evaluate("reader").is_none(),
            "one candidate is not ambiguous"
        );
        led.poison("bad");
        let dec = led.evaluate("reader").expect("reads failed `bad`");
        assert!(!dec.fail_closed);
        assert_eq!(dec.blocked_by, vec!["bad".to_string()]);
    }

    /// #2824: a read that matches one producer as `schema.table` and another
    /// as `catalog.table` fails closed, and keeps both edges and their order.
    #[test]
    fn schema_and_catalog_match_fails_closed_and_keeps_both_edges() {
        let build = || {
            ledger(
                &[
                    ("by_catalog", &[], &[], true),
                    ("by_schema", &[], &[], true),
                    ("reader", &[], &["a.t"], true),
                    ("unrelated", &[], &[], true),
                ],
                &[
                    ("by_catalog", "a", "main", "t"),
                    ("by_schema", "z", "a", "t"),
                ],
            )
        };
        let plan = build().augmented_layers();
        for producer in ["by_catalog", "by_schema"] {
            assert!(layer_of(&plan, "reader") > layer_of(&plan, producer));
            let mut led = build();
            led.poison(producer);
            let dec = led.evaluate("reader").expect("a candidate failed");
            assert_eq!(dec.blocked_by, vec![producer.to_string()]);
        }
        let mut led = build();
        led.poison("unrelated");
        assert!(led.evaluate("reader").expect("ambiguous").fail_closed);
        assert_eq!(
            led.uncertain_reads("reader"),
            "its read(s) a.t cannot be matched to one model"
        );
    }

    /// #2824: the catalog's default schema is not modelled, so two schemas of
    /// one catalog are two candidates.
    #[test]
    fn two_schemas_of_one_catalog_fail_closed() {
        let mut led = ledger(
            &[
                ("p1", &[], &[], true),
                ("p2", &[], &[], true),
                ("reader", &[], &["c2.t"], true),
            ],
            &[("p1", "c2", "main", "t"), ("p2", "c2", "other", "t")],
        );
        let plan = led.augmented_layers();
        assert!(layer_of(&plan, "reader") > layer_of(&plan, "p1"));
        assert!(layer_of(&plan, "reader") > layer_of(&plan, "p2"));
        led.poison("something");
        assert!(led.evaluate("reader").expect("ambiguous").fail_closed);
    }

    /// A producer that matches both readings (`main.main.t`) is one candidate.
    #[test]
    fn one_producer_matching_both_readings_is_not_ambiguous() {
        let mut led = ledger(
            &[("p", &[], &[], true), ("reader", &[], &["main.t"], true)],
            &[("p", "main", "main", "t")],
        );
        led.poison("unrelated");
        assert!(led.evaluate("reader").is_none());
    }

    /// #2824: a target with no catalog lives in the run's default catalog.
    #[test]
    fn default_catalog_table_matches_a_catalogless_target() {
        let producers = [("bad", "", "main", "bad")];
        let with = ProducerIndex::build(producers, &duckdb(Some("Warehouse")));
        assert_eq!(
            with.resolve("reader", "warehouse.bad").candidates(),
            ["bad"]
        );
        let without = ProducerIndex::build(producers, &duckdb(None));
        assert!(matches!(
            without.resolve("reader", "warehouse.bad"),
            ReadResolution::External
        ));
    }

    /// #3230: on a warehouse that matches names by exact spelling, a read
    /// reaches only the producer it spells, and two targets that differ by
    /// case are not two candidates. Any other reader ignores case.
    #[test]
    fn an_exact_reader_resolves_only_the_target_it_spells() {
        let producers = [
            ("lower", "db", "main", "orders"),
            ("upper", "db", "main", "Orders"),
        ];
        let mut index = ProducerIndex::build(producers, &TwoPartReading::SchemaTable);
        index.exact_readers = HashSet::from(["exact".to_string()]);
        for (read, want) in [
            ("orders", "lower"),
            ("Orders", "upper"),
            ("main.orders", "lower"),
            ("main.`Orders`", "upper"),
            ("db.main.Orders", "upper"),
        ] {
            let resolution = index.resolve("exact", read);
            assert!(
                matches!(&resolution, ReadResolution::Edges(m) if m == &[want]),
                "{read}: {resolution:?}"
            );
            assert_eq!(
                index.resolve("folded", read).is_ambiguous(),
                read.contains('.'),
                "{read}"
            );
        }
        for read in ["ORDERS", "Main.orders", "main.ORDERS", "DB.main.orders"] {
            let resolution = index.resolve("exact", read);
            assert!(
                matches!(resolution, ReadResolution::External),
                "{read}: {resolution:?}"
            );
        }
    }

    /// #2824: only DuckDB binds `x.table` as `catalog.table`. Elsewhere a read
    /// with one `schema.table` match stays a plain edge, also when another
    /// model writes the same table name in a catalog called `x`.
    #[test]
    fn other_warehouses_read_two_parts_as_schema_table_only() {
        let producers = [
            ("stg_orders", "analytics", "staging", "orders"),
            ("orders", "analytics", "analytics", "orders"),
            ("catalogless", "", "staging", "orders"),
        ];
        for dialect in [
            "bigquery",
            "clickhouse",
            "databricks",
            "postgres",
            "redshift",
            "snowflake",
            "spark",
            "sqlserver",
            "trino",
        ] {
            let reading = TwoPartReading::for_dialect(dialect, Some("analytics".to_string()));
            let index = ProducerIndex::build(producers, &reading);
            let resolution = index.resolve("reader", "analytics.orders");
            assert!(
                matches!(&resolution, ReadResolution::Edges(m) if m == &["orders"]),
                "{dialect}: {resolution:?}"
            );
        }
        let index = ProducerIndex::build(producers, &duckdb(Some("analytics")));
        assert!(index.resolve("reader", "analytics.orders").is_ambiguous());
    }

    /// #2824: the `catalog.table` reading never turns a runnable project into
    /// a `<cycle>`: an edge that would close one is left out of the order.
    #[test]
    fn catalog_table_edge_closing_a_cycle_is_skipped() {
        let mut led = ledger(
            &[("A", &["B"], &[], true), ("B", &[], &["c2.a"], true)],
            &[("A", "c2", "main", "a")],
        );
        let plan = led.augmented_layers();
        assert!(plan.cyclic.is_empty(), "{:?}", plan.cyclic);
        assert_eq!(
            plan.skipped_bare_edges,
            vec![("B".to_string(), "A".to_string())]
        );
        led.seed_failed(["A".to_string()]);
        assert!(led.evaluate("B").is_some(), "the closure keeps the edge");
    }

    /// The fail-closed message names why: the ambiguous reads, or a read set
    /// that cannot be fully listed, or a model the ledger does not know.
    #[test]
    fn uncertain_reads_names_the_cause() {
        let led = ledger(
            &[
                ("reader", &[], &["marts.orders"], true),
                ("cte", &[], &[], false),
            ],
            &[
                ("p1", "cat_a", "marts", "orders"),
                ("p2", "cat_b", "marts", "orders"),
            ],
        );
        assert_eq!(
            led.uncertain_reads("reader"),
            "its read(s) marts.orders cannot be matched to one model"
        );
        assert_eq!(
            led.uncertain_reads("cte"),
            "its reads cannot be fully listed"
        );
        assert_eq!(led.uncertain_reads("ghost"), "Rocky has no read set for it");
    }

    /// A model unknown to the ledger fails closed once a failure has occurred —
    /// the coverage guarantee (Finding 2: never trust the map as total).
    #[test]
    fn unknown_model_fails_closed() {
        let mut led = ledger(&[("known", &[], &[], true)], &[]);
        // No poison ⇒ an unknown model is not spuriously contained.
        assert!(led.evaluate("ghost").is_none());
        led.poison("something");
        let dec = led
            .evaluate("ghost")
            .expect("unknown model ⇒ fail closed after a failure");
        assert!(
            dec.fail_closed,
            "a model absent from the edge map must fail closed"
        );
    }

    /// The full downstream closure of a failure is contained transitively when
    /// evaluated in topological order (poisoning as we go).
    #[test]
    fn full_closure_contained_in_topo_order() {
        let mut led = ledger(
            &[
                ("A", &[], &[], true),
                ("B", &["A"], &["a"], true),
                ("C", &["B"], &["b"], true),
            ],
            &[],
        );
        led.poison("A");
        assert!(led.evaluate("B").is_some());
        led.poison("B"); // withheld B poisons its own downstream
        assert!(led.evaluate("C").is_some());
    }

    /// A compile-failed model seeded up front contains its downstream.
    #[test]
    fn seeded_failure_contains_downstream() {
        let mut led = ledger(
            &[("bad", &[], &[], true), ("dep", &["bad"], &["bad"], true)],
            &[],
        );
        led.seed_failed(["bad".to_string()]);
        assert!(led.evaluate("dep").is_some());
    }

    #[test]
    fn unblock_hint_wording() {
        assert!(unblock_hint(&["a".to_string()], false).contains("resolve upstream 'a'"));
        assert!(unblock_hint(&["a".to_string(), "b".to_string()], true).contains("cannot prove"));
        assert!(!unblock_hint(&[], true).is_empty());
    }

    fn layer_of(plan: &LayerPlan, model: &str) -> Option<usize> {
        plan.layers
            .iter()
            .position(|l| l.iter().any(|m| m == model))
    }

    /// Augmented layering orders a physical/bare reader strictly after its
    /// producer, even with NO `ref()` edge between them — the ordering fix for
    /// the same-layer `--parallel` race.
    #[test]
    fn augmented_layers_order_physical_reader_after_producer() {
        // `rollup` has no ref dep on `stage`; it only physically reads its
        // target `main.orders_current`. Ref-only layering would co-schedule
        // them; augmented layering must not.
        let led = ledger(
            &[
                ("stage", &[], &[], true),
                ("rollup", &[], &["main.orders_current"], true),
            ],
            &[
                ("stage", "", "main", "orders_current"),
                ("rollup", "", "main", "rollup"),
            ],
        );
        let plan = led.augmented_layers();
        assert!(plan.cyclic.is_empty());
        let (ls, lr) = (
            layer_of(&plan, "stage").unwrap(),
            layer_of(&plan, "rollup").unwrap(),
        );
        assert!(
            lr > ls,
            "reader (layer {lr}) must be strictly after producer (layer {ls})"
        );
    }

    /// Invariant: no two models in the same augmented layer share a containment
    /// edge (longest-path layering guarantees this; the executor relies on it so
    /// prior-layer poison is fully known before a layer dispatches).
    #[test]
    fn augmented_layers_no_same_layer_shared_edge() {
        let led = ledger(
            &[
                ("a", &[], &[], true),
                ("b", &["a"], &["a"], true),               // ref edge a→b
                ("c", &[], &["main.a_out"], true),         // physical edge a→c
                ("d", &["b"], &["b", "main.c_out"], true), // ref b→d, physical c→d
            ],
            &[("a", "", "main", "a_out"), ("c", "", "main", "c_out")],
        );
        let plan = led.augmented_layers();
        assert!(plan.cyclic.is_empty());
        // For every layer, no pair shares an edge (neither is the other's
        // upstream over the augmented graph).
        for layer in &plan.layers {
            for i in 0..layer.len() {
                for j in (i + 1)..layer.len() {
                    let (x, y) = (&layer[i], &layer[j]);
                    let x_ups = led.upstreams.get(x).cloned().unwrap_or_default();
                    let y_ups = led.upstreams.get(y).cloned().unwrap_or_default();
                    assert!(
                        !x_ups.contains(y) && !y_ups.contains(x),
                        "same-layer pair {x:?},{y:?} shares a containment edge"
                    );
                }
            }
        }
    }

    /// A qualified physical edge that forms a cycle the ref-graph lacked →
    /// fail closed: the stuck set is surfaced in `cyclic` (for the caller to
    /// contain), not silently dropped or mis-ordered.
    #[test]
    fn augmented_layers_cycle_is_contained() {
        // A refs B (edge B→A); B physically reads A's target `main.a` (edge
        // A→B) ⇒ cycle A↔B.
        let led = ledger(
            &[("A", &["B"], &["b"], true), ("B", &[], &["main.a"], true)],
            &[("A", "", "main", "a"), ("B", "", "main", "b")],
        );
        let plan = led.augmented_layers();
        assert_eq!(plan.cyclic, vec!["A".to_string(), "B".to_string()]);
        assert!(plan.skipped_bare_edges.is_empty());
        assert!(plan.mutual_bare_pairs.is_empty());
        assert!(
            plan.layers
                .iter()
                .all(|l| l.is_empty() || !l.contains(&"A".to_string()))
        );
    }

    /// A BARE read that would close a cycle with a declared edge is dropped
    /// from the ordering, not contained: no `cyclic`, one skipped pair, the
    /// declared order stands. The closure keeps the edge, so a producer that
    /// is already failed still withholds the bare reader.
    #[test]
    fn augmented_layers_bare_cycle_closer_is_skipped() {
        // A depends on B (declared); B bare-reads `a`, A's table ⇒ the bare
        // edge B→A would close the cycle.
        let mut led = ledger(
            &[("A", &["B"], &["b"], true), ("B", &[], &["a"], true)],
            &[("A", "", "main", "a"), ("B", "", "main", "b")],
        );
        let plan = led.augmented_layers();
        assert!(plan.cyclic.is_empty(), "{:?}", plan.cyclic);
        assert_eq!(
            plan.skipped_bare_edges,
            vec![("B".to_string(), "A".to_string())]
        );
        assert!(plan.mutual_bare_pairs.is_empty());
        assert!(
            layer_of(&plan, "B").unwrap() < layer_of(&plan, "A").unwrap(),
            "the declared order (B before A) stands"
        );
        led.seed_failed(["A".to_string()]);
        let dec = led
            .evaluate("B")
            .expect("a failed producer still withholds its bare reader");
        assert_eq!(dec.blocked_by, vec!["A".to_string()]);
    }

    /// Two models that bare-read each other's tables: both directions are
    /// dropped from the ordering, and both edges stay in the closure.
    #[test]
    fn augmented_layers_mutual_bare_pair_drops_both_directions() {
        let mut led = ledger(
            &[("A", &[], &["b"], true), ("B", &[], &["a"], true)],
            &[("A", "", "main", "a"), ("B", "", "main", "b")],
        );
        let plan = led.augmented_layers();
        assert!(plan.cyclic.is_empty(), "{:?}", plan.cyclic);
        assert!(plan.skipped_bare_edges.is_empty());
        assert_eq!(
            plan.mutual_bare_pairs,
            vec![("A".to_string(), "B".to_string())]
        );
        assert_eq!(layer_of(&plan, "A"), Some(0));
        assert_eq!(layer_of(&plan, "B"), Some(0));
        led.seed_failed(["B".to_string()]);
        assert!(led.evaluate("A").is_some(), "A still reads failed B");
    }

    /// #3038: an unsure read orders below a bare one, so A-after-B survives
    /// when B's unsure read may be A's table. Both reads still withhold.
    #[test]
    fn an_unsure_read_never_cancels_a_bare_read() {
        // The producers are listed so the unsure reader sorts first.
        let producers = [("A", "", "main", "a"), ("B", "", "main", "b")];
        let index = ProducerIndex::build(producers.iter().copied(), &duckdb(None));
        for (bare_reader, unsure_reader) in [("A", "B"), ("B", "A")] {
            let mut led = ledger(
                &[
                    (bare_reader, &[], &[&unsure_reader.to_lowercase()], true),
                    (unsure_reader, &[], &[], true),
                ],
                &producers,
            );
            led.add_unsure_reads(unsure_reader, &[bare_reader.to_lowercase()], &index);
            let plan = led.augmented_layers();
            assert_eq!(layer_of(&plan, unsure_reader), Some(0));
            assert_eq!(layer_of(&plan, bare_reader), Some(1));
            assert!(plan.mutual_bare_pairs.is_empty(), "{plan:?}");
            assert!(plan.mutual_unsure_pairs.is_empty());
            assert_eq!(
                plan.skipped_bare_edges,
                vec![(unsure_reader.to_string(), bare_reader.to_string())]
            );
            led.seed_failed([bare_reader.to_string()]);
            assert!(led.evaluate(unsure_reader).is_some(), "still withheld");
        }
    }

    /// Two unsure reads that contradict order neither model. One alone does.
    #[test]
    fn mutual_unsure_reads_drop_both_directions() {
        let producers = [("A", "", "main", "a"), ("B", "", "main", "b")];
        let index = ProducerIndex::build(producers.iter().copied(), &duckdb(None));
        let mut led = ledger(&[("A", &[], &[], true), ("B", &[], &[], true)], &producers);
        led.add_unsure_reads("A", &["b".to_string()], &index);
        assert_eq!(layer_of(&led.augmented_layers(), "A"), Some(1));
        led.add_unsure_reads("B", &["a".to_string()], &index);
        let plan = led.augmented_layers();
        assert_eq!(
            plan.mutual_unsure_pairs,
            vec![("A".to_string(), "B".to_string())]
        );
        assert_eq!(layer_of(&plan, "A"), Some(0));
        assert_eq!(layer_of(&plan, "B"), Some(0));
        led.seed_failed(["B".to_string()]);
        assert!(led.evaluate("A").is_some(), "A may read failed B");
    }

    /// A bare read that is ALSO a declared dependency is not a bare edge: a
    /// cycle through it is still contained.
    #[test]
    fn bare_read_covered_by_a_declared_dep_still_reports_cycle() {
        // A declares B; B declares A and also bare-reads `a`.
        let led = ledger(
            &[("A", &["B"], &[], true), ("B", &["A"], &["a"], true)],
            &[("A", "", "main", "a"), ("B", "", "main", "b")],
        );
        let plan = led.augmented_layers();
        assert_eq!(plan.cyclic, vec!["A".to_string(), "B".to_string()]);
        assert!(plan.skipped_bare_edges.is_empty());
    }

    /// A bare edge that closes a cycle is skipped deterministically, and the
    /// rest of a longer bare chain still orders: A→B→C bare, C bare-reads A.
    #[test]
    fn augmented_layers_bare_chain_skips_only_the_closer() {
        let led = ledger(
            &[
                ("A", &[], &["c"], true),
                ("B", &[], &["a"], true),
                ("C", &[], &["b"], true),
            ],
            &[
                ("A", "", "main", "a"),
                ("B", "", "main", "b"),
                ("C", "", "main", "c"),
            ],
        );
        let plan = led.augmented_layers();
        assert!(plan.cyclic.is_empty());
        // Sorted order places (A, C) and (B, A) first; (C, B) closes the cycle.
        assert_eq!(
            plan.skipped_bare_edges,
            vec![("C".to_string(), "B".to_string())]
        );
        let (la, lb, lc) = (
            layer_of(&plan, "A").unwrap(),
            layer_of(&plan, "B").unwrap(),
            layer_of(&plan, "C").unwrap(),
        );
        assert!(lc < la && la < lb, "C={lc} A={la} B={lb}");
    }
}
