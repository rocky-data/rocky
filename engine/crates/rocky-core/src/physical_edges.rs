//! Target-aware physical-read edge derivation (#1275).
//!
//! A model that reads another model's target by its physical
//! `schema.table` / `catalog.schema.table` name gets no compile-time DAG
//! edge (`classify_table_ref` treats multi-part names as external), so the
//! two can be co-scheduled and race under concurrency. This module derives
//! the missing ordering edges at RUN time, from each model's rendered
//! target components matched against each model's SQL read set — leaving
//! the compile-time graph, the `E001` join-key surface, and the `rocky dag`
//! export untouched.
//!
//! One derivation, two consumers: the plain-run layer computation
//! (`compile_result.project.dag_nodes` → `execution_layers`) and the
//! `run --dag` [`crate::unified_dag::UnifiedDag`] (whose executor computes
//! its own phases). Both schedulers must see the same edges or the race
//! survives one flag away — the two-scheduler split is exactly how the
//! first fix attempt failed review.
//!
//! Comparison is componentwise and case-folded on BOTH sides (never fold
//! one side only). On a case-sensitive store two distinct tables differing
//! by case can therefore match and yield a spurious edge — that is the safe
//! error direction: an unnecessary ordering constraint, never a missed one.
//!
//! Cycle policy: a derived edge that would close a cycle (mutual physical
//! reads) is SKIPPED deterministically and reported, so projects that run
//! today keep running — serialized where possible, never refused. The
//! schedulers' own cycle detection stays the backstop for declared edges.
//!
//! Precedence (#1629): candidate edges are decided in passes, strongest
//! evidence first — every model's exact reads, then the catalog fallback,
//! then bare-name guesses, then reads that may be a `WITH` name (`Evidence`).
//! The cycle guard can therefore only
//! ever skip a LATER, weaker edge: a guess never displaces an exact edge, and
//! that does not depend on the order model names sort in.

use rocky_sql::dialect::ParseDialect;
use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};

/// One model's identity for the derivation: its name, its rendered target
/// components, and its compiled SQL.
#[derive(Debug, Clone)]
pub struct PhysicalEdgeModel<'a> {
    pub name: &'a str,
    /// The configured adapter name for this model. Runtime scheduling treats
    /// distinct names as routing hints, not proof of distinct tables.
    pub adapter: Option<&'a str>,
    /// The adapter's warehouse type (`duckdb`, `databricks`, `snowflake`, …).
    /// Two models whose adapters are of different types write through
    /// different engines, so they never write one table (#2202). Two adapters
    /// of one type may still be aliases of one warehouse or metastore, so a
    /// shared type proves nothing.
    pub adapter_type: Option<&'a str>,
    pub catalog: &'a str,
    pub schema: &'a str,
    pub table: &'a str,
    pub sql: &'a str,
    /// How this model's warehouse reads comments and strings (#2693).
    pub parse_dialect: ParseDialect,
    /// Whether this model actually writes its configured target. An
    /// ephemeral model (inlined into its consumers, no table created) must never be
    /// indexed as a PRODUCER: its configured target does not exist, so a
    /// physical read of that name is a read of something else — deriving an
    /// edge to the phantom would order the reader after a producer that
    /// produces nothing, and could suppress the reader's true edges via the
    /// cycle guard.
    pub materializes: bool,
    /// The catalog the warehouse resolves this model's target in when its
    /// `[target]` names none (`catalog = ""` renders `schema.table`, which
    /// the connection resolves against its current catalog).
    ///
    /// `None` means the caller could not establish it — which is the honest
    /// answer for every adapter except DuckDB, and never means "no catalog".
    /// It is ignored for a model whose `[target]` names a catalog. It is the
    /// only thing that lets a `catalog.schema.table` read bind to a
    /// catalogless producer: without it the read might name a different
    /// catalog's table of the same `schema.table`, and guessing across
    /// catalogs can order a real dependency backwards (#1629).
    pub effective_catalog: Option<&'a str>,
    /// Whether this model's SQL runs on a warehouse that also binds a
    /// two-part read `x.table` as `catalog.table` (DuckDB, #2824). When set, a
    /// two-part read of this model also matches every producer whose catalog
    /// (declared, else [`Self::effective_catalog`]) is `x` and whose table
    /// matches. Off by default: every other warehouse reads `x.table` as
    /// `schema.table` only.
    ///
    /// The match ignores the producer's schema on purpose. DuckDB binds
    /// `x.table` to the catalog's default schema, which is `main` for the
    /// DuckDB file and DuckLake, but Rocky cannot see it for an attached
    /// Iceberg catalog. Matching any schema can add an extra guessed edge;
    /// matching `main` only could miss a real one. An extra edge that closes
    /// a cycle is skipped with a warning. When two such guesses contradict
    /// each other, both edges are withdrawn. Reading `x.main.table` avoids
    /// both cases. A producer on an adapter of another known warehouse type
    /// never matches: DuckDB cannot read that table as `catalog.table`.
    pub two_part_reads_catalog_table: bool,
    /// Whether this model's warehouse matches names by exact spelling
    /// (ClickHouse). When set, a read of this model derives an edge only to a
    /// producer whose target is spelled as the read (#3230).
    pub exact_names: bool,
}

impl<'a> PhysicalEdgeModel<'a> {
    /// Both consumers build inputs from the same loaded-model shape; one
    /// constructor keeps them from drifting.
    ///
    /// The effective catalog starts unknown; callers that can establish it
    /// add it with [`Self::with_effective_catalog`].
    #[must_use]
    pub fn from_model(m: &'a crate::models::Model) -> Self {
        Self {
            name: &m.config.name,
            adapter: None,
            adapter_type: None,
            catalog: &m.config.target.catalog,
            schema: &m.config.target.schema,
            table: &m.config.target.table,
            sql: &m.sql,
            parse_dialect: ParseDialect::UNTARGETED,
            materializes: !matches!(m.config.strategy, crate::models::StrategyConfig::Ephemeral),
            effective_catalog: None,
            two_part_reads_catalog_table: false,
            exact_names: false,
        }
    }

    /// Read this model's SQL as its warehouse does. Untargeted by default.
    #[must_use]
    pub fn with_parse_dialect(mut self, dialect: ParseDialect) -> Self {
        self.parse_dialect = dialect;
        self
    }

    /// Record that this model's SQL runs on a warehouse that also reads
    /// `x.table` as `catalog.table`. See [`Self::two_part_reads_catalog_table`].
    #[must_use]
    pub fn with_two_part_reads_catalog_table(mut self, enabled: bool) -> Self {
        self.two_part_reads_catalog_table = enabled;
        self
    }

    /// Record that this model's warehouse matches names by exact spelling.
    /// See [`Self::exact_names`].
    #[must_use]
    pub fn with_exact_names(mut self, exact: bool) -> Self {
        self.exact_names = exact;
        self
    }

    /// Record the catalog this model's catalogless target resolves in. Pass
    /// `None` when it is not established; an empty name counts as `None`.
    #[must_use]
    pub fn with_effective_catalog(mut self, catalog: Option<&'a str>) -> Self {
        self.effective_catalog = catalog.filter(|c| !fold_identifier(c).is_empty());
        self
    }

    #[must_use]
    pub fn with_adapter(mut self, adapter: &'a str) -> Self {
        self.adapter = Some(adapter);
        self
    }

    /// Record the adapter's warehouse type. See [`Self::adapter_type`].
    #[must_use]
    pub fn with_adapter_type(mut self, adapter_type: &'a str) -> Self {
        self.adapter_type = Some(adapter_type).filter(|t| !t.trim().is_empty());
        self
    }
}

/// How strongly a candidate edge is evidenced. The derivation decides
/// candidates in this order, one full pass per variant, so a weaker
/// candidate can never occupy the graph before a stronger one and cause the
/// cycle guard to discard it (#1629).
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
enum Evidence {
    /// A three-part read that matches a producer's declared
    /// `catalog.schema.table` exactly.
    Exact3,
    /// A two-part read that matches a producer's `(schema, table)`.
    Exact2,
    /// A three-part read whose exact lookup missed, bound to the only
    /// producer of that `schema.table` — when it declares no catalog and is
    /// established to live in the catalog the read names.
    Fallback,
    /// A bare read that matches a producer's table component alone — a
    /// search-path guess.
    Bare,
    /// A bare read that is a `WITH` name on some of the warehouses the model
    /// can meet and a table on the others (#2696), matched like [`Self::Bare`].
    /// Weaker than a bare read: the query may not read the table at all.
    ///
    /// The compile-time resolver derives no edge for such a read, so this
    /// tier alone orders the reader after the table's producer.
    Unsure,
}

impl Evidence {
    /// The order the passes run in: strongest first.
    const STRONGEST_FIRST: [Self; 5] = [
        Self::Exact3,
        Self::Exact2,
        Self::Fallback,
        Self::Bare,
        Self::Unsure,
    ];
}

/// The derivation result. `edges` are `(consumer, producer)` pairs —
/// consumer depends on producer — already deduplicated against `existing`
/// and guaranteed not to close a cycle over `existing ∪ edges`.
#[derive(Debug, Default)]
pub struct DerivedPhysicalEdges {
    pub edges: Vec<(String, String)>,
    /// Candidate edges skipped because adding them would close a dependency
    /// cycle (mutual physical reads). The pair still gets ordered by the
    /// accepted direction; the skipped closer is surfaced as a warning.
    pub skipped_cycle_edges: Vec<(String, String)>,
    /// Models whose SQL could not be parsed for table references — their
    /// read set is unknown, so no edges could be derived for them. Surfaced
    /// as a warning under concurrency: co-scheduling them is unproven.
    pub unparsed: Vec<String>,
    /// Pairs of models whose canonical targets collide. Ordering between
    /// them is ill-defined; surfaced as a warning (writer refusal for the
    /// same-pipeline case is upstream's job).
    pub target_collisions: Vec<(String, String)>,
    /// Mutual candidates where BOTH directions come from the loosest (bare
    /// table-component) tier. Bare matches are guesses — accepting one
    /// direction by name order could deterministically REVERSE a real
    /// producer edge, which is worse than today's undefined order. Neither
    /// edge is derived; the pair is surfaced for an explicit `depends_on`.
    pub ambiguous_bare_pairs: Vec<(String, String)>,
    /// The same contradiction between two catalog-fallback edges (#1629):
    /// each model reads the other's catalogless table by a catalog-qualified
    /// name. Both are inferences, so neither direction is derived.
    pub ambiguous_fallback_pairs: Vec<(String, String)>,
    /// The same contradiction between two reads that may each be a `WITH`
    /// name ([`Evidence::Unsure`], #2696). Neither direction is derived.
    pub ambiguous_unsure_pairs: Vec<(String, String)>,
    /// Three-part reads whose exact lookup missed and that Rocky could not
    /// bind to one catalogless producer, so no edge was derived for them —
    /// the ordering is exactly what it was before the fallback existed.
    pub unbound_reads: Vec<UnboundRead>,
}

/// A catalog-qualified read that matched no producer exactly and could not
/// safely be bound to a catalogless one (#1629).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct UnboundRead {
    /// The model that issues the read.
    pub consumer: String,
    /// The read as compared: `catalog.schema.table`, folded.
    pub read: String,
    /// Models that write `schema.table` with no catalog and might be the
    /// read's table. Sorted.
    pub candidates: Vec<String>,
    pub reason: UnboundReason,
}

/// Why a catalog-qualified read was not bound to a catalogless producer.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum UnboundReason {
    /// More than one catalogless producer could be the read's table.
    SeveralProducers,
    /// One or more catalogless producers share the read's `schema.table`,
    /// but which catalog they live in was not established, so the read
    /// might name a different catalog's table.
    CatalogNotEstablished,
}

/// `referenced_tables` already lowercases and unquotes what the parser
/// returns, so folding the READ side here is defense-in-depth; the fold is
/// load-bearing for the TARGET side (configured `[target]` components come
/// through verbatim).
///
/// Public because the compile-time resolver asks the same question about the
/// same two strings (#1354) and a second spelling of this fold is a second
/// matcher that can disagree with this one.
///
/// Every letter is lower-cased, not only ASCII ones, as the read side does
/// (#3183).
#[must_use]
pub fn fold_identifier(s: &str) -> String {
    unquote_identifier(s).to_lowercase()
}

/// One part of a name without its quotes, in the case it is written in.
#[must_use]
pub fn unquote_identifier(s: &str) -> String {
    let s = s.trim();
    // One quoted name: `[orders]`, or `"a""b"` with its own quote doubled.
    let quoted = ['"', '`', '['].into_iter().find_map(|open| {
        let close = if open == '[' { ']' } else { open };
        let inner = s.strip_prefix(open)?.strip_suffix(close)?;
        Some(inner.replace(&format!("{close}{close}"), &close.to_string()))
    });
    match quoted {
        Some(name) => name,
        // A part split out of a longer quoted name (BigQuery's
        // `` `proj.ds.table` ``) keeps only one of its quotes.
        None => s.trim_matches('"').trim_matches('`').to_string(),
    }
}

/// Whether two parts of a name are one name: by exact spelling when `exact`
/// (a warehouse where `Orders` and `orders` are two tables, #3230), else
/// ignoring case. Quotes are not part of the name either way.
#[must_use]
pub fn same_identifier(a: &str, b: &str, exact: bool) -> bool {
    if exact {
        unquote_identifier(a) == unquote_identifier(b)
    } else {
        fold_identifier(a) == fold_identifier(b)
    }
}

/// Whether a bare reference spelled with `model_name` names the table this
/// model actually writes.
///
/// A bare `FROM x` carries no catalog and no schema, so the warehouse
/// resolves it through connection state (search path / current schema) to a
/// PHYSICAL table called `x`. That table can only be this model's output when
/// the model's target table component is itself `x`. A model named
/// `customers` whose configured target is `prod.customers_v2` therefore does
/// not answer to a bare `FROM customers`: the name matches, the object does
/// not (#1354).
///
/// `rocky test` / `rocky ci` (`rocky_engine::executor::execute_locally`)
/// materialize every model at its configured target too, so the answer is the
/// same on both paths (#1354).
///
/// The comparison folds both sides through [`fold_identifier`], so a project
/// that spells its targets in upper case (`[target] table = "CUSTOMERS"` for
/// model `customers` — the common Snowflake shape) still binds.
///
/// The content-reuse read resolver in `rocky-cli` asks it (and refuses to
/// bind such a read, failing closed to a build). `rocky_compiler::resolve`
/// binds every bare read by target table with the same fold, so for it this
/// read derives no edge and is reported as D012.
#[must_use]
pub fn bare_name_binds(model_name: &str, target_table: &str) -> bool {
    fold_identifier(model_name) == fold_identifier(target_table)
}

/// What a catalog-qualified read that missed the exact index can be bound to.
enum Binding<'a> {
    /// No producer of that `schema.table` could be the read's table.
    Nothing,
    /// The sole possible producer of that `schema.table`, which declares no
    /// catalog and is established to live in the catalog the read names.
    Producer(&'a str),
    /// A producer could be the read's table, but it cannot be bound to it.
    Unbound {
        candidates: Vec<String>,
        reason: UnboundReason,
    },
}

/// Bind a `read_catalog.schema.table` read whose exact `(catalog, schema,
/// table)` lookup missed to a producer of that `schema.table` — but only to
/// the sole possible producer of it, when it declares no catalog and is established to
/// live in `read_catalog` (#1629).
///
/// `at_schema_table` is every producer of that `(schema, table)`, whatever
/// catalog it declares, without the reader itself. A producer with a
/// different declared or established catalog cannot be the read's table.
/// Adapter names alone do not establish that two tables differ. Count only
/// the remaining candidates. Bind the sole candidate only when its catalog is
/// established; otherwise report the unbound read.
fn bind_catalogless<'a>(
    read_catalog: &str,
    at_schema_table: &[&PhysicalEdgeModel<'a>],
) -> Binding<'a> {
    let possible: Vec<&PhysicalEdgeModel<'_>> = at_schema_table
        .iter()
        .copied()
        .filter(|p| {
            fold_identifier(p.catalog).is_empty()
                && p.effective_catalog
                    .is_none_or(|effective| fold_identifier(effective) == read_catalog)
        })
        .collect();
    match possible.as_slice() {
        [] => Binding::Nothing,
        [only] => match only.effective_catalog {
            Some(_) => Binding::Producer(only.name),
            None => Binding::Unbound {
                candidates: vec![only.name.to_string()],
                reason: UnboundReason::CatalogNotEstablished,
            },
        },
        several => {
            let mut candidates: Vec<String> = several.iter().map(|p| p.name.to_string()).collect();
            candidates.sort_unstable();
            candidates.dedup();
            Binding::Unbound {
                candidates,
                reason: UnboundReason::SeveralProducers,
            }
        }
    }
}

/// Whether the read written as `parts` (table last) spells `producer`'s
/// target. Always true unless `exact`: the caller's folded lookup has already
/// matched. An empty declared catalog is the established one.
fn spelled_as(producer: &PhysicalEdgeModel<'_>, parts: &[&str], exact: bool) -> bool {
    if !exact {
        return true;
    }
    let catalog = if producer.catalog.is_empty() {
        producer.effective_catalog.unwrap_or_default()
    } else {
        producer.catalog
    };
    parts
        .iter()
        .rev()
        .zip([producer.table, producer.schema, catalog])
        .all(|(read, target)| same_identifier(read, target, true))
}

/// Derive physical-read ordering edges for `models`.
///
/// `existing` is the name-level dependency relation already present in the
/// consumer's graph (`(consumer, producer)` pairs — declared `depends_on`
/// plus compile-derived edges). Derived edges only ever connect two models
/// from `models`, so a name-level cycle guard over `existing ∪ accepted`
/// is sound: no derived cycle can pass through a non-model node.
///
/// # Precedence
///
/// Candidates are decided in `Evidence` order, one full pass per kind:
/// every model's exact three-part reads, then exact two-part reads, then the
/// catalog fallback, then bare-name guesses. A candidate that would close a
/// cycle is skipped, so only a LATER, weaker edge is ever skipped.
///
/// # The catalog fallback
///
/// A model whose `[target]` names no catalog (`catalog = ""`) is indexed
/// under an empty catalog, so a `cat.schema.table` read of it misses the
/// exact index. That read is bound to it only when ALL of these hold: the
/// exact lookup missed, exactly one producer could write the read table after
/// catalog exclusions, that producer's `[target]` names no catalog,
/// and the caller established which
/// catalog it lives in ([`PhysicalEdgeModel::effective_catalog`]) and that is
/// the catalog the read names. Anything else derives no edge. When a
/// catalogless producer might be the read's table but the read cannot be bound
/// to it, the read is reported in [`DerivedPhysicalEdges::unbound_reads`],
/// naming the candidates, rather than guessed at.
#[must_use]
pub fn derive_physical_edges(
    models: &[PhysicalEdgeModel<'_>],
    existing: &[(String, String)],
) -> DerivedPhysicalEdges {
    let mut out = DerivedPhysicalEdges::default();

    // Producer index: canonical (catalog, schema, table) and (schema, table)
    // → model names. Multi-maps — a collision must not silently drop a
    // producer (the label-heuristic HashMap overwrite bug class).
    let mut by_three: BTreeMap<(String, String, String), Vec<&PhysicalEdgeModel<'_>>> =
        BTreeMap::new();
    let mut by_two: BTreeMap<(String, String), Vec<&PhysicalEdgeModel<'_>>> = BTreeMap::new();
    let mut by_table: BTreeMap<String, Vec<&PhysicalEdgeModel<'_>>> = BTreeMap::new();
    // `(catalog, table)` → producers, for a two-part read that a DuckDB reader
    // binds as `catalog.table` (#2824). A catalogless target counts in its
    // established catalog; one with no established catalog is not indexed.
    let mut by_catalog_table: BTreeMap<(String, String), Vec<&PhysicalEdgeModel<'_>>> =
        BTreeMap::new();
    // Every producer of a `(schema, table)`, whatever catalog it declares: the
    // catalog fallback needs the whole set to know whether it is the only one.
    let mut models_by_two: BTreeMap<(String, String), Vec<&PhysicalEdgeModel<'_>>> =
        BTreeMap::new();
    for m in models {
        if !m.materializes {
            continue;
        }
        let key3 = (
            fold_identifier(m.catalog),
            fold_identifier(m.schema),
            fold_identifier(m.table),
        );
        let key2 = (key3.1.clone(), key3.2.clone());
        by_table.entry(key3.2.clone()).or_default().push(m);
        let read_catalog = if key3.0.is_empty() {
            m.effective_catalog.map(fold_identifier).unwrap_or_default()
        } else {
            key3.0.clone()
        };
        if !read_catalog.is_empty() {
            by_catalog_table
                .entry((read_catalog, key3.2.clone()))
                .or_default()
                .push(m);
        }
        models_by_two.entry(key2.clone()).or_default().push(m);
        by_three.entry(key3).or_default().push(m);
        by_two.entry(key2).or_default().push(m);
    }
    for same_target in by_three.values() {
        for (index, first) in same_target.iter().enumerate() {
            for second in same_target.iter().skip(index + 1) {
                // Adapters of different warehouse types write through
                // different engines: the same spelled target is two tables
                // (#2202). Compared folded, as the config spells the type.
                if matches!(
                    (first.adapter_type, second.adapter_type),
                    (Some(a), Some(b)) if fold_identifier(a) != fold_identifier(b)
                ) {
                    continue;
                }
                // Different adapter names of ONE type can still address one
                // metastore. Skip a collision only when both catalogs are
                // known to differ.
                let first_catalog = first
                    .effective_catalog
                    .filter(|_| fold_identifier(first.catalog).is_empty())
                    .unwrap_or(first.catalog);
                let second_catalog = second
                    .effective_catalog
                    .filter(|_| fold_identifier(second.catalog).is_empty())
                    .unwrap_or(second.catalog);
                if matches!((first.adapter, second.adapter), (Some(a), Some(b)) if a != b)
                    && !first_catalog.is_empty()
                    && !second_catalog.is_empty()
                    && fold_identifier(first_catalog) != fold_identifier(second_catalog)
                {
                    continue;
                }
                out.target_collisions
                    .push((first.name.to_string(), second.name.to_string()));
            }
        }
    }

    // `consumer` transitively depends on `target`?
    fn reaches(depends_on: &HashMap<String, HashSet<String>>, from: &str, to: &str) -> bool {
        let mut seen: HashSet<&str> = HashSet::new();
        let mut stack: Vec<&str> = vec![from];
        while let Some(cur) = stack.pop() {
            if cur == to {
                return true;
            }
            if !seen.insert(cur) {
                continue;
            }
            if let Some(deps) = depends_on.get(cur) {
                stack.extend(deps.iter().map(String::as_str));
            }
        }
        false
    }

    // Candidate edges, each tagged with the evidence behind it. Within one
    // kind of evidence, name order keeps mutual pairs deterministic.
    let mut candidates: BTreeSet<(Evidence, String, String)> = BTreeSet::new();
    // `(consumer, read)` pairs already reported as unbound, so a read the
    // parser lists twice is reported once.
    let mut reported_unbound: HashSet<(String, String)> = HashSet::new();
    for m in models {
        let reads = match rocky_sql::lineage::table_reads_with(m.sql, m.parse_dialect) {
            Ok(reads) => reads,
            Err(_) => {
                out.unparsed.push(m.name.to_string());
                continue;
            }
        };
        // A read that may be a `WITH` name is one name, never split: a dot
        // inside its quotes is part of it. It may read the table a producer
        // writes, so it orders like a bare read, one tier below (#2696).
        for read in &reads.unsure {
            for p in by_table.get(&fold_identifier(read)).into_iter().flatten() {
                if p.name != m.name && spelled_as(p, &[read.as_str()], m.exact_names) {
                    let p = p.name;
                    candidates.insert((Evidence::Unsure, m.name.to_string(), p.to_string()));
                }
            }
        }
        for r in reads.tables {
            let written: Vec<&str> = r.split('.').collect();
            // Every lookup below is keyed folded; a reader whose warehouse
            // matches names exactly then drops the producers it cannot name.
            let spelled = |p: &&PhysicalEdgeModel<'_>| spelled_as(p, &written, m.exact_names);
            let parts: Vec<String> = r.split('.').map(fold_identifier).collect();
            let (evidence, producers): (Evidence, Vec<&str>) = match parts.as_slice() {
                [catalog, schema, table] => {
                    let all_exact = by_three.get(&(catalog.clone(), schema.clone(), table.clone()));
                    let exact: Vec<&str> = all_exact
                        .into_iter()
                        .flatten()
                        .filter(|p| spelled(p))
                        .filter(|p| p.adapter == m.adapter)
                        .map(|p| p.name)
                        .collect();
                    if !exact.is_empty() {
                        (Evidence::Exact3, exact)
                    } else {
                        // No producer on the reader's adapter declares this
                        // target. Try a catalogless producer first. If none
                        // could match, retain an exact hit on another adapter:
                        // its name alone does not disprove shared storage.
                        // Only an established catalog tells the two apart
                        // (#1629); a model never binds to its own read.
                        let at_schema_table: Vec<&PhysicalEdgeModel<'_>> = models_by_two
                            .get(&(schema.clone(), table.clone()))
                            .map(|found| {
                                found
                                    .iter()
                                    .copied()
                                    .filter(|p| p.name != m.name && spelled(p))
                                    .collect()
                            })
                            .unwrap_or_default();
                        match bind_catalogless(catalog, &at_schema_table) {
                            Binding::Nothing => {
                                let found: Vec<&str> = all_exact
                                    .into_iter()
                                    .flatten()
                                    .filter(|p| spelled(p))
                                    .map(|p| p.name)
                                    .collect();
                                if found.is_empty() {
                                    continue;
                                }
                                (Evidence::Exact3, found)
                            }
                            Binding::Producer(producer) => (Evidence::Fallback, vec![producer]),
                            Binding::Unbound { candidates, reason } => {
                                let read = parts.join(".");
                                if reported_unbound.insert((m.name.to_string(), read.clone())) {
                                    out.unbound_reads.push(UnboundRead {
                                        consumer: m.name.to_string(),
                                        read,
                                        candidates,
                                        reason,
                                    });
                                }
                                continue;
                            }
                        }
                    }
                }
                [schema, table] => {
                    let key = (schema.clone(), table.clone());
                    let by_schema: Option<Vec<&str>> = by_two.get(&key).and_then(|found| {
                        let found: Vec<&str> = found
                            .iter()
                            .copied()
                            .filter(spelled)
                            .map(|p| p.name)
                            .collect();
                        (!found.is_empty()).then_some(found)
                    });
                    // DuckDB also binds `x.table` as `catalog.table` (#2824).
                    // That reading is a guess about which one the SQL means,
                    // so it orders like a bare read: the loosest tier, where
                    // two contradicting guesses derive neither edge. A model
                    // that matches both readings keeps its exact edge. A
                    // producer on an adapter of another known warehouse type
                    // writes through another engine, so the reader cannot
                    // bind it this way (#2913).
                    if m.two_part_reads_catalog_table {
                        for p in by_catalog_table.get(&key).into_iter().flatten() {
                            if matches!(
                                (m.adapter_type, p.adapter_type),
                                (Some(a), Some(b)) if fold_identifier(a) != fold_identifier(b)
                            ) {
                                continue;
                            }
                            if p.name != m.name
                                && !by_schema.as_ref().is_some_and(|s| s.contains(&p.name))
                            {
                                candidates.insert((
                                    Evidence::Bare,
                                    m.name.to_string(),
                                    p.name.to_string(),
                                ));
                            }
                        }
                    }
                    match by_schema {
                        Some(found) => (Evidence::Exact2, found),
                        None => continue,
                    }
                }
                // A bare read resolves through connection state (search path /
                // current schema) Rocky cannot observe. A bare MODEL-name
                // read already has its compile-time edge; a bare read that
                // matches an in-run model's TABLE component may be that very
                // table — match on the table alone, in the loosest tier.
                [table] => match by_table.get(table) {
                    Some(found) => (
                        Evidence::Bare,
                        found
                            .iter()
                            .copied()
                            .filter(spelled)
                            .map(|p| p.name)
                            .collect(),
                    ),
                    None => continue,
                },
                _ => continue,
            };
            for p in producers {
                if p != m.name {
                    candidates.insert((evidence, m.name.to_string(), p.to_string()));
                }
            }
        }
    }

    // Decision loop, run to a FIXPOINT. A contradiction between two
    // inferences of the same strength (bare↔bare, fallback↔fallback)
    // WITHDRAWS an already-accepted edge, which can invalidate every skip
    // decided while that edge was in the graph (a three-way bare chain skips a
    // safe edge through the soon-withdrawn one). Each withdrawal moves one
    // pair into the ambiguous set — monotone, so restarting the pass
    // terminates in at most one restart per contradicting pair.
    // Restart-from-scratch keeps every decision derived from a consistent
    // graph.
    let mut ambiguous: HashSet<(String, String)> = HashSet::new();
    'fixpoint: loop {
        out.edges.clear();
        out.skipped_cycle_edges.clear();
        let mut edge_set: HashSet<(String, String)> = existing.iter().cloned().collect();
        let mut depends_on: HashMap<String, HashSet<String>> = HashMap::new();
        for (c, p) in existing {
            depends_on.entry(c.clone()).or_default().insert(p.clone());
        }
        let mut seen_pairs: HashSet<(String, String)> = HashSet::new();
        let mut accepted_evidence: HashMap<(String, String), Evidence> = HashMap::new();
        // One full pass per kind of evidence, strongest first. This — not the
        // sort order of the candidate set — is what guarantees a guess never
        // occupies the graph before an exact edge: the cycle guard below can
        // only ever skip a candidate decided AFTER the edge that blocks it.
        for evidence in Evidence::STRONGEST_FIRST {
            for (_, consumer, producer) in candidates.iter().filter(|(e, _, _)| *e == evidence) {
                let (consumer, producer) = (consumer.clone(), producer.clone());
                if ambiguous.contains(&(consumer.clone(), producer.clone()))
                    || ambiguous.contains(&(producer.clone(), consumer.clone()))
                {
                    continue;
                }
                if !seen_pairs.insert((consumer.clone(), producer.clone())) {
                    continue;
                }
                if edge_set.contains(&(consumer.clone(), producer.clone())) {
                    continue;
                }
                // Adding consumer→producer closes a cycle iff producer already
                // (transitively) depends on consumer.
                if reaches(&depends_on, &producer, &consumer) {
                    // An inference blocked by an ACCEPTED opposite of the
                    // SAME strength is not a cycle to serialize — it is two
                    // guesses contradicting each other. Name order must not
                    // pick the winner: a wrong pick deterministically
                    // reverses the real producer edge, WORSE than the
                    // undefined order it replaces. Mark the pair ambiguous
                    // and restart so no decision keeps depending on the
                    // withdrawn guess. An opposite of STRONGER evidence is
                    // not a contradiction: that edge stands and this one is
                    // the skipped closer.
                    let contradicts = accepted_evidence.get(&(producer.clone(), consumer.clone()))
                        == Some(&evidence);
                    match evidence {
                        Evidence::Bare if contradicts => {
                            ambiguous.insert((consumer.clone(), producer.clone()));
                            out.ambiguous_bare_pairs.push((consumer, producer));
                            continue 'fixpoint;
                        }
                        Evidence::Fallback if contradicts => {
                            ambiguous.insert((consumer.clone(), producer.clone()));
                            out.ambiguous_fallback_pairs.push((consumer, producer));
                            continue 'fixpoint;
                        }
                        Evidence::Unsure if contradicts => {
                            ambiguous.insert((consumer.clone(), producer.clone()));
                            out.ambiguous_unsure_pairs.push((consumer, producer));
                            continue 'fixpoint;
                        }
                        Evidence::Exact3
                        | Evidence::Exact2
                        | Evidence::Fallback
                        | Evidence::Bare
                        | Evidence::Unsure => {}
                    }
                    out.skipped_cycle_edges.push((consumer, producer));
                    continue;
                }
                edge_set.insert((consumer.clone(), producer.clone()));
                depends_on
                    .entry(consumer.clone())
                    .or_default()
                    .insert(producer.clone());
                accepted_evidence.insert((consumer.clone(), producer.clone()), evidence);
                out.edges.push((consumer, producer));
            }
        }
        break;
    }

    out
}

/// Render the standard warnings for a derivation, shared by both consumers
/// so the operator-visible text stays identical across `run` and
/// `run --dag`.
#[must_use]
pub fn derivation_warnings(derived: &DerivedPhysicalEdges) -> Vec<String> {
    let mut w = Vec::new();
    for (a, b) in &derived.skipped_cycle_edges {
        w.push(format!(
            "physical-read ordering: the derived edge '{a}' -> '{b}' would close a dependency \
             cycle and was skipped; the pair executes in the already-established order. \
             Declare depends_on to choose the order explicitly"
        ));
    }
    for m in &derived.unparsed {
        w.push(format!(
            "model '{m}': SQL could not be parsed for table references — physical-read \
             ordering could not be derived for it; concurrent execution against its upstreams \
             is unproven"
        ));
    }
    for (a, b) in &derived.ambiguous_bare_pairs {
        w.push(format!(
            "models '{a}' and '{b}' each read a name that matches the other's table only by a \
             guess (a bare read resolved through the search path, or on DuckDB a two-part read \
             taken as catalog.table) — the guesses contradict, so neither ordering was derived; \
             declare depends_on to state the real direction"
        ));
    }
    for (a, b) in &derived.ambiguous_fallback_pairs {
        w.push(format!(
            "models '{a}' and '{b}' each read the other's catalogless table by a \
             catalog-qualified name — both matches are inferences and contradict, so neither \
             ordering was derived; declare depends_on to state the real direction"
        ));
    }
    for (a, b) in &derived.ambiguous_unsure_pairs {
        w.push(format!(
            "models '{a}' and '{b}' each read a name that is the other's table on some \
             warehouses or settings and a WITH name of their own on others — the reads \
             contradict, so neither ordering was derived; declare depends_on to state the \
             real direction, or rename the WITH name"
        ));
    }
    for read in &derived.unbound_reads {
        let candidates = read
            .candidates
            .iter()
            .map(|c| format!("'{c}'"))
            .collect::<Vec<_>>()
            .join(", ");
        let UnboundRead {
            consumer,
            read: name,
            ..
        } = read;
        w.push(match read.reason {
            UnboundReason::SeveralProducers => format!(
                "model '{consumer}' reads '{name}', which matches no declared target exactly, \
                 and several models write that schema.table with no catalog ({candidates}) — no \
                 ordering was derived for the read; declare depends_on, or name a catalog in \
                 each model's [target]"
            ),
            UnboundReason::CatalogNotEstablished => {
                let (subject, verb) = if read.candidates.len() == 1 {
                    ("model", "writes")
                } else {
                    ("models", "write")
                };
                format!(
                    "model '{consumer}' reads '{name}', which matches no declared target \
                     exactly; {subject} {candidates} {verb} that schema.table with no catalog, \
                     and Rocky cannot tell which catalog the warehouse resolves it in — no \
                     ordering was derived for the read; declare depends_on, or name the catalog \
                     in the [target]"
                )
            }
        });
    }
    for (a, b) in &derived.target_collisions {
        w.push(format!(
            "models '{a}' and '{b}' render the same physical target — ordering between them \
             is ill-defined"
        ));
    }
    w
}

#[cfg(test)]
mod tests {
    use super::*;

    fn m<'a>(
        name: &'a str,
        catalog: &'a str,
        schema: &'a str,
        table: &'a str,
        sql: &'a str,
    ) -> PhysicalEdgeModel<'a> {
        PhysicalEdgeModel {
            name,
            adapter: None,
            adapter_type: None,
            catalog,
            schema,
            table,
            sql,
            parse_dialect: ParseDialect::UNTARGETED,
            materializes: true,
            effective_catalog: None,
            two_part_reads_catalog_table: false,
            exact_names: false,
        }
    }

    /// A model whose `[target]` names no catalog and that is established to
    /// live in `effective` (what a DuckDB adapter's own catalog name is).
    fn catalogless<'a>(
        name: &'a str,
        effective: Option<&'a str>,
        schema: &'a str,
        table: &'a str,
        sql: &'a str,
    ) -> PhysicalEdgeModel<'a> {
        m(name, "", schema, table, sql).with_effective_catalog(effective)
    }

    /// #3038: a quoted name is unwrapped whole, its doubled quote included.
    #[test]
    fn fold_identifier_unwraps_every_quote_style() {
        for (written, folded) in [
            ("Orders", "orders"),
            ("\"Orders\"", "orders"),
            ("`Orders`", "orders"),
            ("[Orders]", "orders"),
            ("\"a\"\"b\"", "a\"b"),
            ("`a``b`", "a`b"),
            ("[a]]b]", "a]b"),
            // The parts of one quoted name that was split at its dots.
            ("`proj", "proj"),
            ("table`", "table"),
        ] {
            assert_eq!(super::fold_identifier(written), folded, "{written}");
        }
    }

    /// The bare-name rule shared by the compile-time resolver (which reports
    /// it) and the content-reuse read resolver (which refuses to bind on it) —
    /// #1354. A bare read can only be a model's output when the model's
    /// configured target table is spelled that way; case and quoting fold on
    /// both sides so an upper-cased target is the SAME name, not a rename.
    #[test]
    fn bare_name_binds_only_when_the_model_writes_that_name() {
        assert!(bare_name_binds("customers", "customers"));
        assert!(bare_name_binds("customers", "CUSTOMERS"));
        assert!(bare_name_binds("Customers", "customers"));
        assert!(bare_name_binds("customers", "\"customers\""));
        assert!(!bare_name_binds("customers", "customers_v2"));
        // The shared fold trims, exactly as the physical producer index does
        // — one fold, one answer.
        assert!(bare_name_binds("customers", " customers "));
        assert!(!bare_name_binds("stg_customers", "customers"));
    }

    /// #3230: a reader on a warehouse that matches names exactly derives an
    /// edge only to a target spelled as its read, in every read form.
    #[test]
    fn exact_names_derive_no_edge_from_a_read_in_another_case() {
        for read in [
            "Orders",
            "main.Orders",
            "Main.orders",
            "db.main.Orders",
            "Db.main.orders",
        ] {
            let sql = format!("SELECT id FROM {read}");
            let producer = m("orders", "db", "main", "orders", "SELECT 1 AS id");
            let reader = m("reader", "db", "main", "reader", &sql);
            let folded = [producer.clone(), reader.clone()];
            assert_eq!(derive_physical_edges(&folded, &[]).edges.len(), 1, "{read}");
            let exact = [producer, reader.with_exact_names(true)];
            assert!(
                derive_physical_edges(&exact, &[]).edges.is_empty(),
                "{read}"
            );
        }
        for read in ["orders", "main.orders", "db.main.orders", "main.\"orders\""] {
            let sql = format!("SELECT id FROM {read}");
            let models = [
                m("orders", "db", "main", "orders", "SELECT 1 AS id"),
                m("reader", "db", "main", "reader", &sql).with_exact_names(true),
            ];
            assert_eq!(derive_physical_edges(&models, &[]).edges.len(), 1, "{read}");
        }
    }

    /// #2824: DuckDB binds `c2.bad` as `catalog.table`, so a reader of it must
    /// be ordered after the model that writes `c2.main.bad`.
    #[test]
    fn a_two_part_read_derives_the_catalog_table_edge_on_duckdb() {
        let sql = "SELECT id FROM c2.bad";
        let on = |enabled: bool| {
            let models = [
                m("bad", "c2", "main", "bad", "SELECT 1 AS id"),
                m("reader", "c2", "main", "reader", sql).with_two_part_reads_catalog_table(enabled),
            ];
            derive_physical_edges(&models, &[]).edges
        };
        assert_eq!(on(true), vec![("reader".to_string(), "bad".to_string())]);
        // Any other warehouse reads `c2.bad` as `schema.table` only.
        assert!(on(false).is_empty());
    }

    /// #2824: the `catalog.table` match ignores the producer's schema, since
    /// an attached catalog's default schema is not always `main` (see
    /// [`PhysicalEdgeModel::two_part_reads_catalog_table`]).
    #[test]
    fn a_catalog_table_read_matches_a_producer_in_any_schema() {
        let models = [
            m("bad", "c2", "silver", "bad", "SELECT 1 AS id"),
            m("reader", "c2", "main", "reader", "SELECT id FROM c2.bad")
                .with_two_part_reads_catalog_table(true),
        ];
        assert_eq!(
            derive_physical_edges(&models, &[]).edges,
            vec![("reader".to_string(), "bad".to_string())]
        );
    }

    /// #2824: a catalogless target counts in its established catalog.
    #[test]
    fn a_catalog_table_read_matches_a_catalogless_target_in_its_established_catalog() {
        let models = [
            catalogless("bad", Some("wh"), "main", "bad", "SELECT 1 AS id"),
            m("reader", "", "main", "reader", "SELECT id FROM wh.bad")
                .with_two_part_reads_catalog_table(true),
        ];
        assert_eq!(
            derive_physical_edges(&models, &[]).edges,
            vec![("reader".to_string(), "bad".to_string())]
        );
        // A different catalog's table of that name is not the read's table.
        let models = [
            catalogless("bad", Some("other"), "main", "bad", "SELECT 1 AS id"),
            m("reader", "", "main", "reader", "SELECT id FROM wh.bad")
                .with_two_part_reads_catalog_table(true),
        ];
        assert!(derive_physical_edges(&models, &[]).edges.is_empty());
    }

    /// #2913: a producer on an adapter of another warehouse type is never the
    /// table a DuckDB reader binds as `catalog.table`. A producer whose type
    /// is unknown, or of the reader's type, still matches.
    #[test]
    fn a_catalog_table_read_skips_a_producer_of_another_adapter_type() {
        let derive = |producer_type: Option<&'static str>| {
            let producer = m("bad", "c2", "main", "bad", "SELECT 1 AS id");
            let producer = match producer_type {
                Some(t) => producer.with_adapter_type(t),
                None => producer,
            };
            let models = [
                producer,
                m("reader", "c2", "main", "reader", "SELECT id FROM c2.bad")
                    .with_adapter_type("duckdb")
                    .with_two_part_reads_catalog_table(true),
            ];
            derive_physical_edges(&models, &[]).edges
        };
        let edge = vec![("reader".to_string(), "bad".to_string())];
        assert!(derive(Some("databricks")).is_empty());
        assert_eq!(derive(Some("DuckDB")), edge);
        assert_eq!(derive(None), edge);
    }

    /// #2824: a read that matches several producers is ordered after every one
    /// (fail closed), whichever reading matches.
    #[test]
    fn a_two_part_read_matching_both_readings_orders_after_every_producer() {
        let models = [
            m("as_catalog", "c2", "main", "bad", "SELECT 1 AS id"),
            m("as_schema", "db", "c2", "bad", "SELECT 1 AS id"),
            m("reader", "db", "main", "reader", "SELECT id FROM c2.bad")
                .with_two_part_reads_catalog_table(true),
        ];
        let mut edges = derive_physical_edges(&models, &[]).edges;
        edges.sort();
        assert_eq!(
            edges,
            vec![
                ("reader".to_string(), "as_catalog".to_string()),
                ("reader".to_string(), "as_schema".to_string()),
            ]
        );
    }

    /// The issue's repro: a 2-part physical read derives the edge that
    /// compile-time resolution cannot.
    #[test]
    fn a_two_part_physical_read_derives_the_edge() {
        let models = [
            m("orders", "db", "main", "orders", "SELECT 1 AS id"),
            m(
                "mart_qualified",
                "db",
                "main",
                "mart_qualified",
                "SELECT id FROM main.orders",
            ),
        ];
        let d = derive_physical_edges(&models, &[]);
        assert_eq!(
            d.edges,
            vec![("mart_qualified".to_string(), "orders".to_string())]
        );
        assert!(d.skipped_cycle_edges.is_empty() && d.unparsed.is_empty());
    }

    /// #1629 P1: a model whose `[target]` names no catalog (`catalog = ""`,
    /// the DuckDB single-catalog shape) is indexed under an empty catalog, so
    /// a three-part read of it misses the exact index. Once the caller has
    /// established which catalog it lives in, the read that names that
    /// catalog binds to it.
    #[test]
    fn a_three_part_read_binds_to_a_catalogless_producer_in_the_catalog_it_names() {
        let models = [
            catalogless("orders", Some("db"), "main", "orders", "SELECT 1 AS id"),
            m(
                "mart",
                "db",
                "main",
                "mart",
                "SELECT id FROM db.main.orders",
            ),
        ];
        let d = derive_physical_edges(&models, &[]);
        assert_eq!(
            d.edges,
            vec![("mart".to_string(), "orders".to_string())],
            "{d:?}"
        );
        assert!(d.unbound_reads.is_empty(), "{d:?}");
    }

    /// Never guess across catalogs: a producer established to live in
    /// `db` is not the table a read of `other.main.orders` names, so that
    /// read derives no edge — and, being provably a different table, is not
    /// even reported.
    #[test]
    fn a_read_naming_another_catalog_gets_no_fallback_edge() {
        let models = [
            catalogless("orders", Some("db"), "main", "orders", "SELECT 1 AS id"),
            m(
                "mart",
                "db",
                "main",
                "mart",
                "SELECT id FROM other.main.orders",
            ),
        ];
        let d = derive_physical_edges(&models, &[]);
        assert!(d.edges.is_empty(), "{d:?}");
        assert!(d.unbound_reads.is_empty(), "{d:?}");
        assert!(derivation_warnings(&d).is_empty(), "{d:?}");
    }

    /// When the caller could not establish the producer's catalog the read
    /// might name a different catalog's table, so no edge is derived — the
    /// ordering is exactly what it was before the fallback existed — and the
    /// read is surfaced by name instead of being dropped silently.
    #[test]
    fn a_read_of_a_catalogless_producer_whose_catalog_is_unknown_is_reported_not_guessed() {
        let models = [
            catalogless("orders", None, "main", "orders", "SELECT 1 AS id"),
            m(
                "mart",
                "db",
                "main",
                "mart",
                "SELECT id FROM db.main.orders",
            ),
        ];
        let d = derive_physical_edges(&models, &[]);
        assert!(d.edges.is_empty(), "{d:?}");
        assert_eq!(
            d.unbound_reads,
            vec![UnboundRead {
                consumer: "mart".to_string(),
                read: "db.main.orders".to_string(),
                candidates: vec!["orders".to_string()],
                reason: UnboundReason::CatalogNotEstablished,
            }]
        );
        let warnings = derivation_warnings(&d);
        assert_eq!(warnings.len(), 1, "{warnings:?}");
        assert!(
            warnings[0].contains("'mart'")
                && warnings[0].contains("db.main.orders")
                && warnings[0].contains("'orders'"),
            "the warning must name the read and the candidate: {warnings:?}"
        );
    }

    /// Several catalogless producers could be the read's table: no edge, and
    /// the warning names every candidate.
    #[test]
    fn several_catalogless_candidates_add_no_edge_and_are_named() {
        let models = [
            catalogless("first", Some("db"), "main", "shared", "SELECT 1 AS x"),
            catalogless("second", Some("db"), "main", "shared", "SELECT 2 AS x"),
            m(
                "reader",
                "db",
                "main",
                "reader",
                "SELECT x FROM db.main.shared",
            ),
        ];
        let d = derive_physical_edges(&models, &[]);
        assert!(d.edges.is_empty(), "{d:?}");
        assert_eq!(d.unbound_reads.len(), 1, "{d:?}");
        assert_eq!(d.unbound_reads[0].reason, UnboundReason::SeveralProducers);
        assert_eq!(
            d.unbound_reads[0].candidates,
            vec!["first".to_string(), "second".to_string()]
        );
        let warnings = derivation_warnings(&d);
        assert!(
            warnings
                .iter()
                .any(|w| w.contains("'first'") && w.contains("'second'")),
            "{warnings:?}"
        );
    }

    /// A producer that declares another catalog cannot make a proven
    /// catalogless match ambiguous.
    #[test]
    fn a_catalogless_producer_ignores_a_different_declared_catalog() {
        let models = [
            catalogless("local", Some("db"), "main", "shared", "SELECT 1 AS x"),
            m("remote", "prod", "main", "shared", "SELECT 2 AS x"),
            m(
                "reader",
                "db",
                "main",
                "reader",
                "SELECT x FROM db.main.shared",
            ),
        ];
        let d = derive_physical_edges(&models, &[]);
        assert_eq!(d.edges, vec![("reader".into(), "local".into())], "{d:?}");
        assert!(d.unbound_reads.is_empty(), "{d:?}");
        assert!(d.target_collisions.is_empty(), "{d:?}");
    }

    /// Equal catalog names on different adapters do not prove different
    /// tables, even when the configured DuckDB files are separate.
    #[test]
    fn a_catalogless_producer_on_another_adapter_remains_possible() {
        let models = [
            catalogless("local", Some("db"), "main", "shared", "SELECT 1 AS x")
                .with_adapter("local"),
            catalogless("remote", Some("db"), "main", "shared", "SELECT 2 AS x")
                .with_adapter("remote"),
            m(
                "reader",
                "db",
                "main",
                "reader",
                "SELECT x FROM db.main.shared",
            )
            .with_adapter("local"),
        ];
        let d = derive_physical_edges(&models, &[]);
        assert!(d.edges.is_empty(), "{d:?}");
        assert_eq!(d.unbound_reads[0].reason, UnboundReason::SeveralProducers);
        assert_eq!(d.unbound_reads[0].candidates, vec!["local", "remote"]);
        assert_eq!(d.target_collisions, vec![("local".into(), "remote".into())]);
    }

    /// #2202: two adapters of different warehouse types never write one
    /// table, whatever the target is spelled. Two adapters of ONE type still
    /// collide when their catalogs are not known to differ: they may be
    /// aliases of one metastore.
    #[test]
    fn adapters_of_different_types_never_collide() {
        let models = [
            m("on_duck", "c", "s", "orders", "SELECT 1 AS x")
                .with_adapter("local")
                .with_adapter_type("duckdb"),
            m("on_snow", "c", "s", "orders", "SELECT 2 AS x")
                .with_adapter("warehouse")
                .with_adapter_type("snowflake"),
        ];
        let d = derive_physical_edges(&models, &[]);
        assert!(d.target_collisions.is_empty(), "{d:?}");

        let models = [
            m("east", "c", "s", "orders", "SELECT 1 AS x")
                .with_adapter("east")
                .with_adapter_type("databricks"),
            m("west", "c", "s", "orders", "SELECT 2 AS x")
                .with_adapter("west")
                .with_adapter_type("Databricks"),
        ];
        let d = derive_physical_edges(&models, &[]);
        assert_eq!(d.target_collisions, vec![("east".into(), "west".into())]);
    }

    /// Producers that ALL declare a catalog can never be the table a read of
    /// another catalog names, so nothing is bound and nothing is reported —
    /// a warning here would be noise, and under `strict_scheduling` a refusal.
    #[test]
    fn producers_that_all_declare_a_catalog_are_never_reported() {
        let models = [
            m("prod_copy", "prod", "main", "shared", "SELECT 1 AS x"),
            m("dev_copy", "dev", "main", "shared", "SELECT 2 AS x"),
            m(
                "reader",
                "db",
                "main",
                "reader",
                "SELECT x FROM external.main.shared",
            ),
        ];
        let d = derive_physical_edges(&models, &[]);
        assert!(d.edges.is_empty(), "{d:?}");
        assert!(d.unbound_reads.is_empty(), "{d:?}");
        assert!(derivation_warnings(&d).is_empty(), "{d:?}");
    }

    /// The review's P1 construction. `alpha` reads ANOTHER catalog's
    /// `beta_table`; `beta` (which declares catalog `prod`) reads alpha's
    /// table by a two-part name. The exact lookup of alpha's read misses —
    /// legitimately — and it must NOT be answered by guessing on
    /// `(schema, table)`: that fabricates `alpha -> beta`, which the cycle
    /// guard then prefers over the real `beta -> alpha`.
    #[test]
    fn a_read_of_another_catalogs_table_never_reverses_a_real_edge() {
        let models = [
            m(
                "alpha",
                "prod",
                "main",
                "alpha_table",
                "SELECT x FROM external.main.beta_table",
            ),
            m(
                "beta",
                "prod",
                "main",
                "beta_table",
                "SELECT y FROM main.alpha_table",
            ),
        ];
        let d = derive_physical_edges(&models, &[]);
        assert_eq!(
            d.edges,
            vec![("beta".to_string(), "alpha".to_string())],
            "{d:?}"
        );
        assert!(d.skipped_cycle_edges.is_empty(), "{d:?}");
        assert!(d.unbound_reads.is_empty(), "{d:?}");
    }

    /// The passes are ordered by evidence, not by name. `a_reader`'s
    /// fallback edge and `z_writer`'s exact edge contradict; `a_reader`
    /// sorts first, so a name-ordered single pass would accept the guess and
    /// discard the exact edge. The exact edge must stand.
    #[test]
    fn an_exact_edge_outranks_a_fallback_edge_whatever_the_names_sort_like() {
        let models = [
            // Bound by fallback to `z_writer` (catalogless, lives in `db`).
            m(
                "a_reader",
                "db",
                "main",
                "a_out",
                "SELECT x FROM db.main.z_out",
            ),
            // Reads a_out by an EXACT two-part name.
            catalogless(
                "z_writer",
                Some("db"),
                "main",
                "z_out",
                "SELECT x FROM main.a_out",
            ),
        ];
        let d = derive_physical_edges(&models, &[]);
        assert_eq!(
            d.edges,
            vec![("z_writer".to_string(), "a_reader".to_string())],
            "{d:?}"
        );
        assert_eq!(
            d.skipped_cycle_edges,
            vec![("a_reader".to_string(), "z_writer".to_string())],
            "the weaker, later edge is the one that is skipped: {d:?}"
        );
        assert!(d.ambiguous_fallback_pairs.is_empty(), "{d:?}");
    }

    /// Two fallback edges that contradict are two inferences of the same
    /// strength: name order must not pick one. Neither is derived.
    #[test]
    fn reciprocal_fallback_reads_derive_nothing_and_are_surfaced() {
        let models = [
            catalogless(
                "alpha",
                Some("db"),
                "main",
                "t_alpha",
                "SELECT x FROM db.main.t_beta",
            ),
            catalogless(
                "beta",
                Some("db"),
                "main",
                "t_beta",
                "SELECT y FROM db.main.t_alpha",
            ),
        ];
        let d = derive_physical_edges(&models, &[]);
        assert!(d.edges.is_empty(), "{d:?}");
        assert!(d.skipped_cycle_edges.is_empty(), "{d:?}");
        assert_eq!(d.ambiguous_fallback_pairs.len(), 1, "{d:?}");
        assert!(d.ambiguous_bare_pairs.is_empty(), "{d:?}");
        assert!(
            derivation_warnings(&d)
                .iter()
                .any(|w| w.contains("catalog-qualified")),
            "{d:?}"
        );
    }

    /// A renamed target (model name ≠ table name) still matches — the case
    /// the label heuristic misses.
    #[test]
    fn a_renamed_target_still_matches_by_components() {
        let models = [
            m("orders_model", "db", "main", "orders_v2", "SELECT 1 AS id"),
            m(
                "mart",
                "db",
                "main",
                "mart",
                "SELECT id FROM db.main.orders_v2",
            ),
        ];
        let d = derive_physical_edges(&models, &[]);
        assert_eq!(
            d.edges,
            vec![("mart".to_string(), "orders_model".to_string())]
        );
    }

    /// Case and quoting fold on BOTH sides.
    #[test]
    fn comparison_folds_case_and_quotes_uniformly() {
        let models = [
            m("orders", "DB", "Main", "Orders", "SELECT 1 AS id"),
            m(
                "mart",
                "db",
                "main",
                "mart",
                "SELECT id FROM \"MAIN\".\"ORDERS\"",
            ),
        ];
        let d = derive_physical_edges(&models, &[]);
        assert_eq!(d.edges, vec![("mart".to_string(), "orders".to_string())]);
    }

    /// Mutual physical reads: one deterministic direction is accepted, the
    /// closer is skipped and reported — never a cycle, never a refusal.
    #[test]
    fn mutual_reads_serialize_deterministically_instead_of_cycling() {
        let models = [
            m("a", "db", "main", "a", "SELECT x FROM main.b"),
            m("b", "db", "main", "b", "SELECT y FROM main.a"),
        ];
        let d = derive_physical_edges(&models, &[]);
        // BTreeSet order: ("a","b") accepted first, ("b","a") closes → skipped.
        assert_eq!(d.edges, vec![("a".to_string(), "b".to_string())]);
        assert_eq!(
            d.skipped_cycle_edges,
            vec![("b".to_string(), "a".to_string())]
        );
    }

    /// A candidate that would close a cycle THROUGH an existing declared
    /// edge is skipped too.
    #[test]
    fn existing_declared_edges_participate_in_the_cycle_guard() {
        let models = [
            m("up", "db", "main", "up", "SELECT x FROM main.down"),
            m("down", "db", "main", "down", "SELECT 1 AS x"),
        ];
        // Declared: down depends on up.
        let existing = vec![("down".to_string(), "up".to_string())];
        let d = derive_physical_edges(&models, &existing);
        // Candidate up→down would close the cycle → skipped.
        assert!(d.edges.is_empty());
        assert_eq!(
            d.skipped_cycle_edges,
            vec![("up".to_string(), "down".to_string())]
        );
    }

    /// Unparseable SQL is reported, never silently skipped.
    #[test]
    fn unparseable_sql_is_reported_not_silent() {
        let models = [
            m("ok", "db", "main", "ok", "SELECT 1 AS x"),
            m("broken", "db", "main", "broken", "SELEC x FRM ("),
        ];
        let d = derive_physical_edges(&models, &[]);
        assert_eq!(d.unparsed, vec!["broken".to_string()]);
    }

    /// Target collisions surface both names instead of one overwriting the
    /// other in the producer index.
    #[test]
    fn target_collisions_are_reported_and_both_producers_match() {
        let models = [
            m("first", "db", "main", "shared", "SELECT 1 AS x"),
            m("second", "db", "main", "shared", "SELECT 2 AS x"),
            m(
                "reader",
                "db",
                "main",
                "reader",
                "SELECT x FROM main.shared",
            ),
        ];
        let d = derive_physical_edges(&models, &[]);
        assert_eq!(d.target_collisions.len(), 1);
        // The reader is ordered after BOTH claimants.
        let mut producers: Vec<&str> = d
            .edges
            .iter()
            .filter(|(c, _)| c == "reader")
            .map(|(_, p)| p.as_str())
            .collect();
        producers.sort_unstable();
        assert_eq!(producers, vec!["first", "second"]);
    }

    /// A bare read matching an in-run model's TABLE component derives the
    /// edge: bare names resolve through connection search-path state Rocky
    /// cannot observe, and `FROM orders_v2` may be exactly the producer's
    /// table. (A bare read matching a MODEL name dedups against the
    /// compile-time edge.)
    #[test]
    fn a_bare_read_of_a_renamed_target_table_derives_the_edge() {
        let models = [
            m("orders_model", "db", "main", "orders_v2", "SELECT 1 AS id"),
            m("mart", "db", "main", "mart", "SELECT id FROM orders_v2"),
        ];
        let d = derive_physical_edges(&models, &[]);
        assert_eq!(
            d.edges,
            vec![("mart".to_string(), "orders_model".to_string())]
        );
    }

    /// A bare read matching a model NAME whose compile-time edge already
    /// exists adds nothing (dedup against `existing`).
    #[test]
    fn bare_model_name_reads_dedup_against_compile_edges() {
        let models = [
            m("orders", "db", "main", "orders", "SELECT 1 AS id"),
            m("mart", "db", "main", "mart", "SELECT id FROM orders"),
        ];
        let existing = vec![("mart".to_string(), "orders".to_string())];
        let d = derive_physical_edges(&models, &existing);
        assert!(d.edges.is_empty(), "{:?}", d.edges);
    }

    /// An ephemeral model produces no table: it must never be indexed as a
    /// producer, or a read of an EXTERNAL table sharing its configured name
    /// would derive an edge to a phantom — and could suppress a true edge
    /// through the cycle guard.
    #[test]
    fn ephemeral_models_are_not_physical_producers() {
        let mut phantom = m("phantom", "db", "main", "phantom_out", "SELECT 1 AS x");
        phantom.materializes = false;
        let models = [
            phantom,
            m(
                "reader",
                "db",
                "main",
                "reader",
                "SELECT x FROM main.phantom_out",
            ),
        ];
        let d = derive_physical_edges(&models, &[]);
        assert!(d.edges.is_empty(), "{:?}", d.edges);
    }

    /// The reviewer's three-way chain: a bare candidate skipped BECAUSE OF
    /// an edge that a later bare-bare withdrawal removes must be
    /// re-evaluated — the fixpoint restart derives it after the ambiguous
    /// pair is excluded.
    #[test]
    fn a_withdrawal_reopens_decisions_that_depended_on_the_withdrawn_edge() {
        // Candidate order (name-sorted within the bare tier):
        //   ("a","b")   accepted first (a depends on b),
        //   ("ab","d")  skipped through d→a→b→ab (uses the accepted edge),
        //   ("b","a")   contradicts → withdrawal → restart.
        // After the restart with (a,b)/(b,a) ambiguous, ("ab","d") is safe.
        let models = [
            m("a", "db", "main", "t_a", "SELECT x FROM t_b"),
            m("b", "db", "main", "t_b", "SELECT y FROM t_a"),
            m("ab", "db", "main", "t_ab", "SELECT z FROM t_d"),
            m("d", "db", "main", "t_d", "SELECT 1 AS q"),
        ];
        let existing = vec![
            ("d".to_string(), "a".to_string()),
            ("b".to_string(), "ab".to_string()),
        ];
        let d = derive_physical_edges(&models, &existing);
        assert_eq!(d.ambiguous_bare_pairs.len(), 1, "{d:?}");
        assert!(
            d.edges.contains(&("ab".to_string(), "d".to_string())),
            "the stale skip must be re-evaluated after the withdrawal: {d:?}"
        );
        assert!(
            d.skipped_cycle_edges.is_empty(),
            "nothing blocks ab→d once the guess is gone: {d:?}"
        );
    }

    /// Reciprocal BARE reads are two contradicting guesses: name order must
    /// not pick a winner (a wrong pick deterministically reverses the real
    /// producer edge). Neither direction derives; the pair is surfaced.
    #[test]
    fn reciprocal_bare_reads_derive_nothing_and_are_surfaced() {
        let models = [
            m("alpha", "db", "main", "t_alpha", "SELECT x FROM t_beta"),
            m("beta", "db", "main", "t_beta", "SELECT y FROM t_alpha"),
        ];
        let d = derive_physical_edges(&models, &[]);
        assert!(d.edges.is_empty(), "{:?}", d.edges);
        assert!(
            d.skipped_cycle_edges.is_empty(),
            "{:?}",
            d.skipped_cycle_edges
        );
        assert_eq!(d.ambiguous_bare_pairs.len(), 1);
    }

    /// A bare guess contradicted by an EXACT read is not ambiguous — the
    /// exact edge stands (specificity), the bare closer is skipped.
    #[test]
    fn an_exact_edge_survives_a_contradicting_bare_guess() {
        let models = [
            m("alpha", "db", "main", "t_alpha", "SELECT x FROM t_beta"),
            m(
                "beta",
                "db",
                "main",
                "t_beta",
                "SELECT y FROM db.main.t_alpha",
            ),
        ];
        let d = derive_physical_edges(&models, &[]);
        assert_eq!(d.edges, vec![("beta".to_string(), "alpha".to_string())]);
        assert!(d.ambiguous_bare_pairs.is_empty());
        assert_eq!(d.skipped_cycle_edges.len(), 1);
    }

    /// Specificity ordering: when a loose bare-name candidate and an exact
    /// three-part candidate form a mutual pair, the EXACT edge is accepted
    /// and the loose one is the skipped closer — never the reverse.
    #[test]
    fn exact_matches_win_over_loose_ones_in_cycle_resolution() {
        // z bare-reads "a_out" (loose match to model a's table) while a
        // exactly reads z's full target — mutual candidates at different
        // tiers. Sorted purely by name, ("a","z") would be accepted and the
        // loose ("z","a") skipped — which happens to agree; so construct the
        // adversarial order: name order favors the LOOSE edge.
        let models = [
            m("a_reader", "db", "main", "a_out", "SELECT 1 AS x"),
            m(
                "z_exact",
                "db",
                "main",
                "z_out",
                "SELECT x FROM db.main.a_out",
            ),
        ];
        // Manufacture mutuality: a_reader bare-reads z_out.
        let models = [
            m("a_reader", "db", "main", "a_out", "SELECT x FROM z_out"),
            models[1].clone(),
        ];
        let d = derive_physical_edges(&models, &[]);
        // Exact tier processed first: z_exact→a_reader accepted; the loose
        // bare closer a_reader→z_exact is skipped.
        assert_eq!(
            d.edges,
            vec![("z_exact".to_string(), "a_reader".to_string())]
        );
        assert_eq!(
            d.skipped_cycle_edges,
            vec![("a_reader".to_string(), "z_exact".to_string())]
        );
    }

    /// #2696: a read that is a `WITH` name on some warehouses and a table on
    /// the others.
    mod unsure_reads {
        use super::*;
        use rocky_sql::with_names::{NameRule, NameRules};

        const SNOWFLAKE: ParseDialect = ParseDialect {
            with_names: NameRules::IGNORE_CASE.with(NameRule::UnquotedUpper),
            ..ParseDialect::UNTARGETED
        };

        fn on_snowflake<'a>(name: &'a str, table: &'a str, sql: &'a str) -> PhysicalEdgeModel<'a> {
            m(name, "db", "main", table, sql).with_parse_dialect(SNOWFLAKE)
        }

        fn pair(a: &str, b: &str) -> (String, String) {
            (a.to_string(), b.to_string())
        }

        /// Before #2696 the quoted read never matched the `WITH` name, so it
        /// ordered the reader after `orders`. It may still read that table:
        /// the edge stays.
        #[test]
        fn an_unsure_read_orders_the_reader_after_the_producer() {
            let models = [
                on_snowflake("orders", "orders", "SELECT 1 AS id"),
                on_snowflake(
                    "mart",
                    "mart",
                    "WITH orders AS (SELECT 1 AS id) SELECT id FROM \"orders\"",
                ),
            ];
            let d = derive_physical_edges(&models, &[]);
            assert_eq!(d.edges, vec![pair("mart", "orders")]);
            assert!(derivation_warnings(&d).is_empty(), "{d:?}");
        }

        /// On DuckDB the same read is the CTE: no edge.
        #[test]
        fn a_sure_cte_read_derives_no_edge() {
            let models = [
                m("orders", "db", "main", "orders", "SELECT 1 AS id"),
                m(
                    "mart",
                    "db",
                    "main",
                    "mart",
                    "WITH orders AS (SELECT 1 AS id) SELECT id FROM \"orders\"",
                ),
            ];
            let d = derive_physical_edges(&models, &[]);
            assert!(d.edges.is_empty(), "{d:?}");
        }

        /// Several models write the table: the reader follows each.
        #[test]
        fn an_unsure_read_follows_every_producer_of_the_table() {
            let mut other = on_snowflake("orders_b", "orders", "SELECT 1 AS id");
            other.schema = "other";
            let models = [
                on_snowflake("orders_a", "orders", "SELECT 1 AS id"),
                other,
                on_snowflake(
                    "mart",
                    "mart",
                    "WITH \"Orders\" AS (SELECT 1 AS id) SELECT id FROM orders",
                ),
            ];
            let d = derive_physical_edges(&models, &[]);
            assert_eq!(
                d.edges,
                vec![pair("mart", "orders_a"), pair("mart", "orders_b")]
            );
        }

        /// Two unsure reads of each other: neither edge, and a warning of
        /// its own.
        #[test]
        fn mutual_unsure_reads_derive_nothing_and_are_surfaced() {
            let models = [
                on_snowflake(
                    "alpha",
                    "t_alpha",
                    "WITH t_beta AS (SELECT 1 AS x) SELECT x FROM \"t_beta\"",
                ),
                on_snowflake(
                    "beta",
                    "t_beta",
                    "WITH t_alpha AS (SELECT 1 AS y) SELECT y FROM \"t_alpha\"",
                ),
            ];
            let d = derive_physical_edges(&models, &[]);
            assert!(d.edges.is_empty(), "{d:?}");
            assert!(d.skipped_cycle_edges.is_empty(), "{d:?}");
            assert!(d.ambiguous_bare_pairs.is_empty(), "{d:?}");
            assert_eq!(d.ambiguous_unsure_pairs.len(), 1, "{d:?}");
            let warnings = derivation_warnings(&d);
            assert_eq!(warnings.len(), 1, "{warnings:?}");
            assert!(warnings[0].contains("WITH name"), "{warnings:?}");
        }

        /// A bare read outranks an unsure one: its edge stands and the unsure
        /// closer is skipped.
        #[test]
        fn a_bare_read_outranks_a_contradicting_unsure_read() {
            let models = [
                on_snowflake("alpha", "t_alpha", "SELECT x FROM t_beta"),
                on_snowflake(
                    "beta",
                    "t_beta",
                    "WITH t_alpha AS (SELECT 1 AS y) SELECT y FROM \"t_alpha\"",
                ),
            ];
            let d = derive_physical_edges(&models, &[]);
            assert_eq!(d.edges, vec![pair("alpha", "beta")]);
            assert_eq!(d.skipped_cycle_edges, vec![pair("beta", "alpha")]);
            assert!(d.ambiguous_unsure_pairs.is_empty(), "{d:?}");
        }

        /// A compile edge outranks it too, whatever the names sort like.
        #[test]
        fn an_existing_edge_outranks_an_unsure_read() {
            let models = [
                on_snowflake("alpha", "t_alpha", "SELECT 1 AS x"),
                on_snowflake(
                    "beta",
                    "t_beta",
                    "WITH t_alpha AS (SELECT 1 AS y) SELECT y FROM \"t_alpha\"",
                ),
            ];
            let d = derive_physical_edges(&models, &[pair("alpha", "beta")]);
            assert!(d.edges.is_empty(), "{d:?}");
            assert_eq!(d.skipped_cycle_edges, vec![pair("beta", "alpha")]);
        }

        /// A quoted name with a dot in it is one name: it is not split into
        /// `schema.table`.
        #[test]
        fn an_unsure_read_is_never_split_at_a_dot() {
            let models = [
                on_snowflake("dotted", "a.b", "SELECT 1 AS id"),
                on_snowflake("b", "b", "SELECT 1 AS id"),
                on_snowflake(
                    "mart",
                    "mart",
                    "WITH \"a.B\" AS (SELECT 1 AS id) SELECT id FROM \"a.b\"",
                ),
            ];
            let d = derive_physical_edges(&models, &[]);
            assert_eq!(d.edges, vec![pair("mart", "dotted")], "{d:?}");
        }
    }

    /// #3183: a target outside ASCII folds as the read side folds it.
    #[test]
    fn fold_identifier_lower_cases_every_letter() {
        assert_eq!(fold_identifier("ÉTÉ"), "été");
        assert_eq!(fold_identifier("\"ÉTÉ\""), "été");
    }
}
