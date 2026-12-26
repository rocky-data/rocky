use std::collections::{BTreeSet, HashMap, HashSet};
use std::fmt;
use std::sync::{Arc, Mutex, PoisonError};

use serde::{Deserialize, Serialize};
use std::ops::ControlFlow;

use sqlparser::ast::{
    CastKind, Distinct, Expr, FunctionArg, FunctionArgExpr, FunctionArguments, GroupByExpr, Ident,
    JoinConstraint, JoinOperator, NamedWindowDefinition, NamedWindowExpr, OrderByKind, Query,
    Select, SelectItem, SetExpr, SetQuantifier, Statement, TableAlias, TableAliasColumnDef,
    TableFactor, TableWithJoins, Value, Visit, VisitMut, Visitor, WildcardAdditionalOptions,
    WindowSpec, WindowType, visit_expressions, visit_expressions_mut,
};

use crate::dialect::ParseDialect;
use crate::with_names::{NameRule, NameRules, WithNames, WithRead, same_name as same_ident};

/// How a column value is transformed from source to target.
#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum TransformKind {
    /// Direct column reference (no transformation).
    Direct,
    /// Plain type cast (`CAST(...)` or `expr :: type`). The edge itself does
    /// not know the source or target types, so it carries the input's
    /// nullability; the compiler widens it when the cast can fail (#2299).
    Cast,
    /// Fallible type cast (`TRY_CAST(...)` / `SAFE_CAST(...)`) that returns
    /// `NULL` when the conversion fails. The output is nullable regardless of
    /// the input's nullability.
    TryCast,
    /// Aggregate function (SUM, COUNT, etc.).
    Aggregation(String),
    /// Complex expression (arithmetic, CASE, etc.).
    Expression,
}

impl TransformKind {
    /// Whether this edge is a type cast — either the infallible [`Cast`] form or
    /// the fallible [`TryCast`] form. The two differ only in output nullability;
    /// both let the compiler recover the cast's target type from the SQL.
    ///
    /// [`Cast`]: TransformKind::Cast
    /// [`TryCast`]: TransformKind::TryCast
    #[must_use]
    pub fn is_cast(&self) -> bool {
        matches!(self, TransformKind::Cast | TransformKind::TryCast)
    }
}

impl fmt::Display for TransformKind {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            TransformKind::Direct => write!(f, "direct"),
            TransformKind::Cast => write!(f, "cast"),
            TransformKind::TryCast => write!(f, "try_cast"),
            TransformKind::Aggregation(func) => write!(f, "aggregation: {}", func.to_lowercase()),
            TransformKind::Expression => write!(f, "expression"),
        }
    }
}

/// A column lineage edge: source_table.column → target alias.
#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct ColumnLineage {
    /// Source table (or alias) the column comes from.
    pub source_table: Option<String>,
    /// Source column name.
    pub source_column: String,
    /// Target column name (alias or original).
    pub target_column: String,
    /// How the column is transformed.
    pub transform: TransformKind,
    /// `source_table` is a physical table name that CTE resolution already
    /// produced, not a name or alias of the enclosing query's `FROM` clause.
    /// A consumer must not resolve it through that query's alias map: an
    /// outer alias spelled like the table would capture it (#2307).
    #[serde(default, skip_serializing_if = "is_false")]
    pub physical: bool,
    /// Another source of the output the previous entry already names, not a
    /// new output column. An output built from several columns (`a.x * b.y`)
    /// has one entry per source column; the first has this `false`, the rest
    /// `true` (#2318).
    #[serde(default, skip_serializing_if = "is_false")]
    pub extra_source: bool,
}

fn is_false(value: &bool) -> bool {
    !*value
}

/// Why a column influences which rows (or groups) a model produces.
///
/// This is the second lineage edge kind. A [`ColumnLineage`] entry is a
/// **value derivation**: the source column feeds an output value. A
/// [`RowSelectionLineage`] entry is a **row selection**: the source column
/// decides which rows or groups exist, without feeding any output value
/// directly. Changing or dropping either kind of column changes the model's
/// output, which is why impact analysis needs both.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum RowSelectionKind {
    /// A key in a `JOIN ... ON` / `USING` / ASOF match condition.
    JoinKey,
    /// A `WHERE` (or `PREWHERE`) predicate.
    Filter,
    /// A `GROUP BY` key.
    GroupBy,
    /// A `HAVING` predicate.
    Having,
    /// A `QUALIFY` predicate.
    Qualify,
    /// A window function's `PARTITION BY` key.
    WindowPartition,
    /// A window function's `ORDER BY` key.
    WindowOrder,
    /// A `DISTINCT ON (...)` key, which picks one row per key value, or an
    /// `ORDER BY` key of a `DISTINCT ON` query, which picks which row that is.
    DistinctOn,
    /// An `ORDER BY` key of a query that also has `LIMIT`, `OFFSET`, `FETCH` or `TOP`:
    /// the order decides which rows survive the cut.
    OrderLimit,
}

impl fmt::Display for RowSelectionKind {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let label = match self {
            RowSelectionKind::JoinKey => "join_key",
            RowSelectionKind::Filter => "filter",
            RowSelectionKind::GroupBy => "group_by",
            RowSelectionKind::Having => "having",
            RowSelectionKind::Qualify => "qualify",
            RowSelectionKind::WindowPartition => "window_partition",
            RowSelectionKind::WindowOrder => "window_order",
            RowSelectionKind::DistinctOn => "distinct_on",
            RowSelectionKind::OrderLimit => "order_limit",
        };
        f.write_str(label)
    }
}

/// A construct whose lineage Rocky does not record, so a model that uses it
/// has known-incomplete lineage (#2377).
///
/// Impact analysis (`rocky lineage --downstream`, the blast radius) can then
/// under-report: an edge the construct implies is missing. The list is what
/// the extractor knows it skips. It is not a proof that everything else is
/// traced.
#[derive(
    Debug,
    Clone,
    Copy,
    PartialEq,
    Eq,
    Hash,
    PartialOrd,
    Ord,
    Serialize,
    Deserialize,
    schemars::JsonSchema,
)]
#[serde(rename_all = "snake_case")]
pub enum LineageGap {
    /// A `NATURAL` join. Its key columns are known only to the warehouse
    /// catalog, so no `join_key` edge is recorded.
    NaturalJoin,
    /// `GROUP BY ALL`. Its group keys are not resolved, so no `group_by`
    /// edge is recorded.
    GroupByAll,
    /// A `UNION`, `INTERSECT` or `EXCEPT`. Value edges come from the first
    /// branch only; the other branches' columns are not mapped.
    SetOperation,
    /// A filter, join, group, window or limit key inside a `WITH` body. Only
    /// the top-level query's row selection is recorded.
    CteBodyRowSelection,
    /// A filter, join, group, window or limit key inside a derived table
    /// (`FROM (SELECT …)`).
    DerivedTableRowSelection,
    /// A subquery expression (`IN (SELECT …)`, `EXISTS`, a scalar subquery).
    /// Its columns and predicates, and any correlated reference, record no
    /// edge.
    SubqueryExpression,
    /// A window named after another named window. Its keys are not resolved.
    NestedNamedWindow,
    /// A relation the extractor does not read: `PIVOT`, `UNNEST`, a table
    /// function, `APPLY`, `ARRAY JOIN`, `LATERAL VIEW`, `CONNECT BY`, or a
    /// `VALUES` body.
    UnmodelledRelation,
    /// A column whose table cannot be determined statically (an unqualified
    /// column in a multi-table query). Its edge is dropped.
    UnattributedColumn,
    /// A projection item whose output column lineage could not name
    /// (`SELECT (x)`, `SELECT 1`).
    UnresolvedProjection,
    /// A `SELECT *` over a relation whose columns Rocky does not know, so the
    /// expanded columns have no edges.
    UnresolvedStar,
}

impl fmt::Display for LineageGap {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let label = match self {
            LineageGap::NaturalJoin => "NATURAL join (no join key recorded)",
            LineageGap::GroupByAll => "GROUP BY ALL (no group key recorded)",
            LineageGap::SetOperation => "set operation (only the first branch is mapped)",
            LineageGap::CteBodyRowSelection => "filter or key inside a WITH body",
            LineageGap::DerivedTableRowSelection => "filter or key inside a derived table",
            LineageGap::SubqueryExpression => "subquery expression (IN, EXISTS, scalar)",
            LineageGap::NestedNamedWindow => "window named after another window",
            LineageGap::UnmodelledRelation => "relation Rocky does not read (PIVOT, UNNEST, ...)",
            LineageGap::UnattributedColumn => "column whose table is ambiguous",
            LineageGap::UnresolvedProjection => "projection item with no traced column",
            LineageGap::UnresolvedStar => "SELECT * over a relation with unknown columns",
        };
        f.write_str(label)
    }
}

/// A row-selection edge: `source_table.source_column` decides which rows or
/// groups the query produces. See [`RowSelectionKind`].
///
/// Extracted from the top-level `SELECT` only. Not covered (no edge is
/// recorded): predicates inside a derived table, a `WITH` body or a subquery
/// expression (`IN (SELECT …)`, `EXISTS`), correlated references, `GROUP BY
/// ALL`, `NATURAL` joins (the shared columns are known only to the warehouse
/// catalog) and set operations. An unqualified column in a multi-table query keeps
/// `source_table = None` because its table cannot be determined statically.
#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct RowSelectionLineage {
    /// Source table (resolved through aliases when the alias is known).
    pub source_table: Option<String>,
    /// Source column name.
    pub source_column: String,
    /// Which clause the column appears in.
    pub kind: RowSelectionKind,
    /// The single output column this edge affects, for window keys. `None`
    /// means the edge affects every output row of the query.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub target_column: Option<String>,
    /// See [`ColumnLineage::physical`].
    #[serde(default, skip_serializing_if = "is_false")]
    pub physical: bool,
}

/// What the `*` items of one projection change about the columns they expand
/// to: `* EXCEPT (…)`, `* EXCLUDE (…)` and `* REPLACE (… AS name)` (#2618).
///
/// A consumer that expands a star from the columns of the relations it reads
/// must apply these, or it claims a column the query drops, or the source
/// column's type for a column the query recomputes. Names compare ignoring
/// ASCII case, as the rest of the extractor does, unless every target compares
/// them as spelled ([`Self::as_spelled`]).
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct StarModifiers {
    /// Names a star removes (`EXCEPT` / `EXCLUDE`), as spelled.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub excluded: Vec<String>,
    /// Names a star keeps in place but recomputes (`REPLACE`), as spelled.
    /// The column is no longer the source column: it has no `Direct` origin.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub replaced: Vec<String>,
    /// The stars change their columns in a way one merged expansion cannot
    /// represent: more than one star item where any carries a modifier, or a
    /// modifier the extractor does not read (`ILIKE`, `RENAME`, a star alias,
    /// a qualified `EXCLUDE` name). A consumer must not expand the star from
    /// source columns; its columns are unknown.
    #[serde(default, skip_serializing_if = "is_false")]
    pub unmodelled: bool,
    /// Modifiers that apply to one relation only: the projection has several
    /// stars, each qualified by a different relation (`t.* EXCEPT (a), u.*`).
    /// [`Self::excluded`] and [`Self::replaced`] then apply to every relation,
    /// these to theirs. Read them with [`Self::for_relation`].
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub by_relation: Vec<RelationStarModifiers>,
    /// Every target compares column names as spelled (ClickHouse, #3271).
    #[serde(skip)]
    pub as_spelled: bool,
}

/// The modifiers of one relation's star, see [`StarModifiers::by_relation`].
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct RelationStarModifiers {
    /// The relation, lower-cased: the star's qualifier (an alias or a table
    /// name) in the query that has the star, or the physical table name
    /// once carried out of a `WITH` body or a derived table.
    pub relation: String,
    /// Names the star removes.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub excluded: Vec<String>,
    /// Names the star recomputes.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub replaced: Vec<String>,
}

/// What a star does to one column of a relation it expands, see
/// [`StarModifiers::column`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum StarColumn {
    /// The column passes through unchanged.
    Kept,
    /// `EXCEPT` / `EXCLUDE` removes it.
    Excluded,
    /// `REPLACE` recomputes it: same name and position, unknown origin.
    Replaced,
}

impl StarModifiers {
    /// Whether no star of the projection changes any column.
    pub fn is_empty(&self) -> bool {
        self.excluded.is_empty()
            && self.replaced.is_empty()
            && !self.unmodelled
            && self.by_relation.is_empty()
    }

    /// The modifiers for one relation, known by any of `names` (its alias,
    /// its table name, the last part of that name): the shared ones plus the
    /// relation's own. The result has no [`Self::by_relation`].
    pub fn for_relation(&self, names: &[&str]) -> StarModifiers {
        let mut flat = StarModifiers {
            excluded: self.excluded.clone(),
            replaced: self.replaced.clone(),
            unmodelled: self.unmodelled,
            by_relation: Vec::new(),
            as_spelled: self.as_spelled,
        };
        for own in &self.by_relation {
            if names.iter().any(|n| n.eq_ignore_ascii_case(&own.relation)) {
                flat.excluded.extend(own.excluded.iter().cloned());
                flat.replaced.extend(own.replaced.iter().cloned());
            }
        }
        flat
    }

    /// What the stars do to a column called `name`. Reads the shared
    /// modifiers only: with [`Self::by_relation`] set, call
    /// [`Self::for_relation`] first. Meaningless when [`Self::unmodelled`] is
    /// set; the caller checks that first.
    pub fn column(&self, name: &str) -> StarColumn {
        let same = |other: &String| {
            if self.as_spelled {
                other == name
            } else {
                other.eq_ignore_ascii_case(name)
            }
        };
        if self.excluded.iter().any(same) {
            StarColumn::Excluded
        } else if self.replaced.iter().any(same) {
            StarColumn::Replaced
        } else {
            StarColumn::Kept
        }
    }

    /// The combined effect of `self` applied over `inner`: a star over a
    /// relation whose own star already changed some columns.
    pub fn over(&self, inner: &StarModifiers) -> StarModifiers {
        let mut combined = inner.clone();
        combined.excluded.extend(self.excluded.iter().cloned());
        combined.replaced.extend(self.replaced.iter().cloned());
        combined.unmodelled |= self.unmodelled;
        combined.as_spelled |= self.as_spelled;
        if !self.by_relation.is_empty() {
            if combined.by_relation.is_empty() {
                combined.by_relation = self.by_relation.clone();
            } else {
                // Two layers of per-relation modifiers keyed by different
                // names: not combined.
                combined.unmodelled = true;
            }
        }
        combined
    }

    /// These modifiers re-keyed onto the physical tables a star over
    /// `sources` passes on, for a consumer that sees only those table names.
    /// `None` when they cannot be: per-relation modifiers over a relation
    /// that is not a physical table.
    fn keyed_by_source(&self, sources: &[TableReference]) -> Option<StarModifiers> {
        if self.by_relation.is_empty() {
            return Some(self.clone());
        }
        let mut keyed = StarModifiers {
            excluded: self.excluded.clone(),
            replaced: self.replaced.clone(),
            unmodelled: self.unmodelled,
            by_relation: Vec::new(),
            as_spelled: self.as_spelled,
        };
        for t in sources {
            let own = self.for_relation(&relation_names(t));
            let changes = own.excluded.len() > self.excluded.len()
                || own.replaced.len() > self.replaced.len();
            if !changes {
                continue;
            }
            if t.binding != TableBinding::Physical || t.name == "(subquery)" {
                return None;
            }
            keyed.by_relation.push(RelationStarModifiers {
                relation: t.name.to_lowercase(),
                excluded: own.excluded[self.excluded.len()..].to_vec(),
                replaced: own.replaced[self.replaced.len()..].to_vec(),
            });
        }
        Some(keyed)
    }

    /// The modifiers of a projection's star items.
    fn of_projection(projection: &[SelectItem]) -> Self {
        let mut modifiers = StarModifiers::default();
        // One entry per star: its qualifier, if a plain one, and what it does.
        let mut per_star: Vec<(Option<String>, StarModifiers)> = Vec::new();
        for item in projection {
            let (qualifier, options) = match item {
                SelectItem::Wildcard(options) => (None, options),
                SelectItem::QualifiedWildcard(kind, options) => {
                    let qualifier = match kind {
                        sqlparser::ast::SelectItemQualifiedWildcardKind::ObjectName(name) => name
                            .0
                            .last()
                            .and_then(|part| part.as_ident())
                            .map(|ident| ident.value.to_lowercase()),
                        sqlparser::ast::SelectItemQualifiedWildcardKind::Expr(_) => None,
                    };
                    // `None` for a qualified star marks it unkeyable below.
                    (Some(qualifier), options)
                }
                SelectItem::UnnamedExpr(_)
                | SelectItem::ExprWithAlias { .. }
                | SelectItem::ExprWithAliases { .. } => continue,
            };
            let mut modifiers = StarModifiers::default();
            // Destructured so a new sqlparser option fails to compile here
            // rather than being ignored.
            let WildcardAdditionalOptions {
                wildcard_token: _,
                opt_ilike,
                opt_exclude,
                opt_except,
                opt_replace,
                opt_rename,
                opt_alias,
            } = options;
            if opt_ilike.is_some() || opt_rename.is_some() || opt_alias.is_some() {
                modifiers.unmodelled = true;
            }
            if let Some(exclude) = opt_exclude {
                let names = match exclude {
                    sqlparser::ast::ExcludeSelectItem::Single(name) => std::slice::from_ref(name),
                    sqlparser::ast::ExcludeSelectItem::Multiple(names) => names.as_slice(),
                };
                for name in names {
                    match name.0.as_slice() {
                        [part] => match part.as_ident() {
                            Some(ident) => modifiers.excluded.push(ident.value.clone()),
                            None => modifiers.unmodelled = true,
                        },
                        _ => modifiers.unmodelled = true,
                    }
                }
            }
            if let Some(except) = opt_except {
                modifiers.excluded.push(except.first_element.value.clone());
                modifiers.excluded.extend(
                    except
                        .additional_elements
                        .iter()
                        .map(|ident| ident.value.clone()),
                );
            }
            if let Some(replace) = opt_replace {
                modifiers.replaced.extend(
                    replace
                        .items
                        .iter()
                        .map(|element| element.column_name.value.clone()),
                );
            }
            per_star.push((qualifier.flatten(), modifiers));
        }
        match per_star.as_slice() {
            [] => {}
            [(_, only)] => modifiers = only.clone(),
            _ if per_star.iter().all(|(_, m)| m.is_empty()) => {}
            _ => {
                // Several stars: each must name its own relation for its
                // modifiers to be told apart (#2618 red team).
                let mut seen: Vec<&str> = Vec::new();
                for (qualifier, star) in &per_star {
                    match qualifier.as_deref() {
                        Some(q) if !seen.contains(&q) && !star.unmodelled => {
                            seen.push(q);
                            if !star.is_empty() {
                                modifiers.by_relation.push(RelationStarModifiers {
                                    relation: q.to_string(),
                                    excluded: star.excluded.clone(),
                                    replaced: star.replaced.clone(),
                                });
                            }
                        }
                        _ => {
                            modifiers = StarModifiers {
                                unmodelled: true,
                                ..StarModifiers::default()
                            };
                            break;
                        }
                    }
                }
            }
        }
        modifiers
    }
}

/// The names a star qualifier can use for `t`: its alias, its full name, and
/// the last part of that name.
pub fn relation_names(t: &TableReference) -> Vec<&str> {
    let mut names: Vec<&str> = Vec::with_capacity(3);
    if let Some(alias) = &t.alias {
        names.push(alias);
    }
    names.push(&t.name);
    if let Some(last) = t.name.rsplit('.').next() {
        names.push(last);
    }
    names
}

/// Whether a star of `result` expands a relation Rocky cannot name (#2696):
/// a table or a `WITH` name, or one of several `WITH` names (#3038). Its
/// columns are then unknown, never those of one candidate.
fn reads_unsure_relation(result: &LineageResult) -> bool {
    result
        .source_tables
        .iter()
        .any(|t| t.binding == TableBinding::Unsure || t.some_cte)
}

/// Full lineage result for a SQL statement.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct LineageResult {
    /// Tables referenced in FROM/JOIN clauses.
    pub source_tables: Vec<TableReference>,
    /// Column-level lineage edges.
    pub columns: Vec<ColumnLineage>,
    /// Whether SELECT * was used (lineage is partial).
    pub has_star: bool,
    /// What the projection's stars change about the columns they expand to
    /// (#2618). Empty without a star.
    #[serde(default, skip_serializing_if = "StarModifiers::is_empty")]
    pub star_modifiers: StarModifiers,
    /// How many projection items did **not** yield a column entry whose
    /// `target_column` is the item's true output name.
    ///
    /// [`Self::columns`] is best-effort: it is a lineage graph first and an
    /// output-schema enumeration second. Two kinds of projection item leave it
    /// short of the real schema:
    ///
    /// - an unnamed expression the extractor cannot trace at all
    ///   (`SELECT (order_id)` — a parenthesised expression, `SELECT 1`), which
    ///   contributes no entry;
    /// - an unnamed expression it *can* trace to an upstream column
    ///   (`SELECT UPPER(name)`, `SELECT CAST(x AS INT)`), which contributes an
    ///   entry named after the traced *source* column. That name is the lineage
    ///   answer, not the output-schema answer: the warehouse names such a
    ///   column by its own rules, which Rocky does not model.
    ///
    /// Both are counted here. A consumer that needs the model's *complete*
    /// output column set — rather than whatever lineage could recover — must
    /// treat `columns` as authoritative only when this is `0` (and
    /// [`Self::has_star`] is `false`). Aliased items (`expr AS name`) always
    /// yield a correctly named entry and are never counted, which is why the
    /// overwhelmingly common explicit-projection model stays fully checkable.
    ///
    /// `#[serde(default)]` so a `LineageResult` cached by an older build
    /// deserializes as "fully understood" rather than failing to load. That is
    /// the pre-existing behaviour for such caches, not a new risk.
    #[serde(default)]
    pub unresolved_projections: usize,
    /// Table names read INSIDE a derived table or a `WITH` body, lower-cased,
    /// with `WITH`-bound names already removed (#1867).
    ///
    /// [`Self::source_tables`] holds only the top-level `FROM`/`JOIN`
    /// relations, so a read of a model from inside `(SELECT … FROM m)` or
    /// `WITH x AS (SELECT … FROM m)` was invisible to every consumer and no
    /// scheduler ordered the reader after `m`. This carries those reads.
    ///
    /// Deliberately a separate field rather than more `source_tables` entries:
    /// those feed alias resolution and `SELECT *` expansion, which are about
    /// what the query's own `FROM` clause names. A nested read is a dependency,
    /// not a relation the outer query can select from.
    ///
    /// **Best-effort, not complete.** It covers derived tables, `WITH`
    /// bodies, and expression sub-queries (a scalar sub-query, `IN (SELECT …)`,
    /// `EXISTS (…)`) in the projection, `WHERE`, `HAVING`, `QUALIFY`,
    /// `GROUP BY`, a join condition, a function argument or `ORDER BY`. It does
    /// not cover a sub-query in a table function's arguments, `PIVOT` or other
    /// table factors the extractor does not read. `crate::lineage_complete` is the
    /// only correct answer to "is this set exhaustive", and it stays exactly as
    /// strict — do not read a non-empty value here as completeness.
    ///
    /// Each name is kept as the query spells it: compare them case-folded.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub nested_sources: Vec<String>,
    /// Names read at any depth that are a table on some of the warehouses the
    /// query can meet and a `WITH` name on the others
    /// ([`TableBinding::Unsure`]), lower-cased (#2696).
    ///
    /// Not in [`Self::nested_sources`]: such a read is weaker evidence of a
    /// dependency. It must not close a cycle or raise an error.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub unsure_sources: Vec<String>,
    /// Row-selection edges: columns used as join keys, filters, group keys or
    /// window keys. Additive to [`Self::columns`], which stays value-only.
    /// See [`RowSelectionLineage`] for coverage.
    ///
    /// `#[serde(default)]` keeps a cache written by an older build loadable.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub row_selection: Vec<RowSelectionLineage>,
    /// Constructs in the statement whose lineage is not recorded, sorted and
    /// deduplicated (#2377). `Some(vec![])` means none was found.
    ///
    /// `None` means **unknown**, never "complete": a result serialized by a
    /// build that did not compute this field deserializes to `None`, and a
    /// consumer must treat it as possibly incomplete. Only
    /// [`extract_lineage`] fills it; the per-body results it builds on the
    /// way leave it `None`.
    #[serde(default)]
    pub lineage_gaps: Option<Vec<LineageGap>>,
    /// Where each entry of [`Self::columns`] really comes from, by position:
    /// a physical table and column, or `None` when unknown. Built during
    /// extraction to resolve reads through a CTE (#2307); not serialized.
    #[serde(skip)]
    column_origins: Vec<Option<ColumnOrigin>>,
    /// A read here, or in a `WITH` body under it, names a column that only a
    /// column list gave, so it traces to no source ([`CteRead::Listed`],
    /// #3197). Built during extraction for [`Self::lineage_gaps`]; not
    /// serialized.
    #[serde(skip)]
    reads_listed_name: bool,
}

impl LineageResult {
    /// The lineage of a query Rocky cannot parse (#2618): no source tables,
    /// no columns, and one star that cannot be expanded. A consumer that
    /// reads the query's output then sees its columns as unknown, not as
    /// absent.
    #[must_use]
    pub fn unparseable() -> Self {
        Self {
            source_tables: Vec::new(),
            columns: Vec::new(),
            has_star: true,
            star_modifiers: StarModifiers {
                unmodelled: true,
                ..StarModifiers::default()
            },
            unresolved_projections: 0,
            nested_sources: Vec::new(),
            unsure_sources: Vec::new(),
            row_selection: Vec::new(),
            lineage_gaps: None,
            column_origins: Vec::new(),
            reads_listed_name: false,
        }
    }
}

/// What a name in a `FROM`/`JOIN` position actually refers to.
///
/// A `WITH` clause binds names that look exactly like table reads, so the name
/// alone cannot tell the two apart. A consumer deriving dependencies must not
/// treat a CTE as a read: a CTE named after a model would invent an edge to
/// it, and two models with mutual local CTE names would close a cycle that
/// does not exist (#1892).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Default, Serialize, Deserialize)]
pub enum TableBinding {
    /// A real read of a table, view or other physical relation.
    #[default]
    Physical,
    /// A reference to a name bound by an enclosing `WITH` clause. Local to the
    /// query — it names no object outside it.
    Cte,
    /// A `WITH` name on some of the warehouses (or under some of the settings)
    /// the query can meet, and a table on the others (#2696). Its columns are
    /// not known. [`LineageResult::unsure_sources`] lists the name.
    Unsure,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TableReference {
    /// Full table name (e.g., "catalog.schema.table").
    pub name: String,
    /// Alias if any.
    pub alias: Option<String>,
    /// Whether [`Self::alias`] was written in quotes (#3183). Read during
    /// extraction only; not serialized.
    #[serde(skip)]
    alias_quoted: bool,
    /// Whether this name is a real relation or a `WITH`-bound CTE (#1892).
    ///
    /// `#[serde(default)]` so a `LineageResult` cached by an older build
    /// deserializes as [`TableBinding::Physical`] — the value every reference
    /// carried before CTE scopes were tracked, so an old cache keeps its old
    /// meaning rather than failing to load.
    #[serde(default)]
    pub binding: TableBinding,
    /// Output column names of a derived table (subquery in the `FROM` clause)
    /// that the SQL itself names. Behind an inner `SELECT *` they can be only
    /// a part: the items next to the star, the columns of a `WITH` name it
    /// reads (#3208), and the names a column list gives. `None` for plain
    /// table references and when no name is known.
    ///
    /// This lets `SELECT * FROM (<subquery>) AS alias` resolve to the inner
    /// query's projected columns instead of an empty schema.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub derived_columns: Option<Vec<String>>,
    /// Source table names referenced inside a derived table (subquery in the
    /// `FROM` clause) whose own projection is an unresolved `SELECT *`.
    ///
    /// This carries `<up>` of an inner `SELECT * FROM <up>` so a consumer
    /// that owns the model/source graph (e.g. the semantic-graph builder) can
    /// resolve the inner star transitively. It can be set together with
    /// [`Self::derived_columns`], which then holds the columns known without
    /// that graph. Empty for plain table references.
    ///
    /// For a [`TableBinding::Cte`] reference whose body is an unresolved
    /// `SELECT *`, this lists the physical tables the star passes through,
    /// resolved through any chain of CTEs (#2307).
    ///
    /// A `WITH` name is never listed. The tables its body passes through are,
    /// so a `WITH` name over a table of the same name (`WITH orders AS
    /// (SELECT … FROM orders)`) lists that table only through a star (#3208).
    ///
    /// Where that star, one it reads through, or the star that reads this
    /// relation may return only a part of what is read (a `SEMI` join, `i.*`
    /// over a join), only tables the inner query reads itself are listed, and
    /// [`Self::derived_columns`] is `None` behind a star.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub derived_sources: Vec<String>,
    /// For a [`TableBinding::Cte`] reference: the CTE body's output columns,
    /// each named by `target_column` and traced to the physical table and
    /// column it comes from (`source_table = None` when unknown). A CTE body
    /// that is an unresolved `SELECT *` lists its physical tables in
    /// [`Self::derived_sources`] instead (#2307).
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub cte_columns: Vec<ColumnLineage>,
    /// What the star inside a derived table or `WITH` body did to the
    /// columns of [`Self::derived_sources`]. A consumer that expands those
    /// sources must apply it (#2618). With
    /// [`StarModifiers::unmodelled`] set, `derived_sources` is empty.
    #[serde(default, skip_serializing_if = "StarModifiers::is_empty")]
    pub star_modifiers: StarModifiers,
    /// A [`TableBinding::Cte`] reference to one of several `WITH` names, not
    /// known which ([`WithRead::SomeCte`]). Read during extraction only; not
    /// serialized. [`Self::star_modifiers`] is then unmodelled.
    #[serde(skip)]
    some_cte: bool,
    /// The star inside a derived table reads a `WITH` name. Its known columns
    /// are listed, but it can have more (#3187, #3208), so a read of a column
    /// that is not listed is not traced to a listed table. Also set when a
    /// relation that star reads is left out (see [`Self::derived_sources`]).
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub star_reads_with_name: bool,
    /// The `WITH` body this relation reads, its columns renamed by a table
    /// alias list (`FROM i AS k(z)`, #3187). Read during extraction only.
    #[serde(skip)]
    body: Option<Arc<CteBody>>,
    /// [`CteBody::over_lists`] of the body this relation reads. Read during
    /// extraction only.
    #[serde(skip)]
    over_lists: bool,
    /// This relation for a star that may not return it, when that differs
    /// (see [`CteBody::narrowed`]). Read during extraction only.
    #[serde(skip)]
    narrowed: Option<Box<TableReference>>,
    /// A derived table whose columns are those of one table, by position
    /// ([`CteBody::in_order`]). Read during extraction only.
    #[serde(skip)]
    derived_in_order: bool,
    /// The column list of a table alias, `FROM u AS k(z)`, on a table read
    /// (#3197). It renames the first columns of the table by position. The
    /// lineage pass does not know that order, so a listed name traces to no
    /// source; a consumer that knows the columns renames them by position.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub column_list: Vec<String>,
    /// A column list over the star that reads [`Self::derived_sources`]:
    /// `(SELECT * FROM u) AS d(z)` or `WITH i AS (SELECT * FROM u AS k(z))`
    /// (#3197). It renames the columns those sources give by position,
    /// after [`Self::star_modifiers`].
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub derived_column_list: Vec<String>,
    /// A column list was applied where the positions are not known (a join, a
    /// `*` next to other items, a multi-column function), so which names it
    /// replaced is unknown (#3197). A consumer keeps every listed and known
    /// name and traces none through the star.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub derived_list_unplaced: bool,
    /// Names a `WITH` name has if a table of [`Self::derived_sources`] has
    /// them (#3197): `id` in `WITH i(x) AS (SELECT upper(s) AS id, * FROM t)`.
    /// A consumer that does not know that table's columns lists them, with no
    /// source.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub derived_star_names: Vec<String>,
}

impl TableReference {
    /// Whether `qualifier`, without its quotes, may name this relation: its
    /// alias, or its own name when it has none. It ignores case, so two
    /// relations of one `FROM` can both say yes.
    pub fn answers_to(&self, qualifier: &str) -> bool {
        match &self.alias {
            Some(alias) => alias.eq_ignore_ascii_case(qualifier),
            None => self.may_be_named(qualifier),
        }
    }

    /// The name a column qualifies this relation by: its alias, else the
    /// last part of its name, with whether it was quoted.
    fn binding_name(&self) -> Option<Ident> {
        let (value, quoted) = match &self.alias {
            Some(alias) => (alias.clone(), self.alias_quoted),
            None => {
                let last = self.name.rsplit('.').next()?;
                let value = crate::with_names::unquoted(last)?;
                let quoted = value != last;
                (value, quoted)
            }
        };
        Some(if quoted {
            Ident::with_quote('"', value)
        } else {
            Ident::new(value)
        })
    }

    /// Whether the qualifier `name` of a star is certain to be this relation.
    fn is_qualified_by(&self, name: &str) -> bool {
        let same = |own: &str| {
            own.eq_ignore_ascii_case(name)
                || match (
                    crate::with_names::unquoted(own),
                    crate::with_names::unquoted(name),
                ) {
                    (Some(own), Some(name)) => own.eq_ignore_ascii_case(&name),
                    _ => false,
                }
        };
        match &self.alias {
            Some(alias) => same(alias),
            None => same(&self.name) || self.name.rsplit('.').next().is_some_and(same),
        }
    }

    /// Whether this is a read of a `WITH` name (or may be one) that a column
    /// can qualify with `name`, its spelling without the quotes.
    fn is_local_named(&self, name: &str) -> bool {
        self.binding != TableBinding::Physical
            && self.alias.is_none()
            && crate::with_names::unquoted(&self.name)
                .is_some_and(|own| own.eq_ignore_ascii_case(name))
    }

    /// Whether a column qualifier `qualifier`, which has lost its quotes, may
    /// name this relation by its name: the whole name, a `WITH` name without
    /// its quotes, or the last part of a table's name (`main.orders` is
    /// `orders`). It ignores case, so it can say yes to two relations; the
    /// caller treats that as unknown.
    fn may_be_named(&self, qualifier: &str) -> bool {
        self.name.eq_ignore_ascii_case(qualifier)
            || self.is_local_named(qualifier)
            || (self.binding == TableBinding::Physical
                && self.name.rsplit('.').next().is_some_and(|last| {
                    crate::with_names::unquoted(last)
                        .is_some_and(|last| last.eq_ignore_ascii_case(qualifier))
                }))
    }
}

/// Extracts the names of tables referenced in FROM/JOIN clauses.
///
/// Returns unique, lowercased table names. Useful for auto-deriving
/// `depends_on` from SQL model bodies: the returned names can be
/// intersected with known model names to produce implicit dependencies
/// without requiring explicit `depends_on` declarations in sidecar TOMLs.
///
/// The `(subquery)` marker never appears: a derived table contributes the
/// names read INSIDE it (`LineageResult::nested_sources`, #1867) rather than a
/// placeholder the caller has to filter.
///
/// Names bound by a `WITH` clause are dropped: a CTE is local to the query and
/// names no object a consumer could depend on or schedule against (#1892).
pub fn referenced_tables(sql: &str) -> Result<Vec<String>, String> {
    referenced_tables_with(sql, ParseDialect::UNTARGETED)
}

/// [`referenced_tables`], reading comments and strings as `dialect` does.
///
/// A read that may be a `WITH` name or a table, depending on the warehouse
/// ([`TableBinding::Unsure`], #2696), is not listed: see [`table_reads_with`].
pub fn referenced_tables_with(sql: &str, dialect: ParseDialect) -> Result<Vec<String>, String> {
    table_reads_with(sql, dialect).map(|reads| reads.tables)
}

/// The relations one query reads, as [`table_reads_with`] returns them.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct TableReads {
    /// What [`referenced_tables_with`] returns.
    pub tables: Vec<String>,
    /// [`LineageResult::unsure_sources`]: one-part names that are a table on
    /// some of the warehouses the query can meet and a `WITH` name on the
    /// others. Lower-cased, sorted and without repeats.
    pub unsure: Vec<String>,
}

/// [`referenced_tables_with`], and the reads it leaves out because they may
/// be a `WITH` name (#2696).
pub fn table_reads_with(sql: &str, dialect: ParseDialect) -> Result<TableReads, String> {
    let mut reads = table_reads_spelled(sql, dialect)?;
    for name in &mut reads.tables {
        *name = name.to_lowercase();
    }
    reads.tables.sort();
    reads.tables.dedup();
    Ok(reads)
}

/// [`table_reads_with`], keeping each table name as the SQL spells it.
///
/// For a caller that compares names on a warehouse where `Orders` and
/// `orders` are two tables (#3230). `unsure` stays lower-cased: a name is
/// only unsure where the warehouses disagree, and such a reader folds case.
pub fn table_reads_spelled(sql: &str, dialect: ParseDialect) -> Result<TableReads, String> {
    let result = extract_lineage_with(sql, dialect)?;
    let mut names: Vec<String> = result
        .source_tables
        .iter()
        .filter(|t| t.binding == TableBinding::Physical)
        .map(|t| t.name.clone())
        .filter(|n| !n.eq_ignore_ascii_case("(subquery)"))
        .chain(result.nested_sources.iter().cloned())
        .collect();
    names.sort();
    names.dedup();
    Ok(TableReads {
        tables: names,
        unsure: result.unsure_sources,
    })
}

/// Extracts column-level lineage from a SQL SELECT statement.
///
/// Parses the SQL and traces which columns from which tables
/// are selected or aliased in the output.
pub fn extract_lineage(sql: &str) -> Result<LineageResult, String> {
    extract_lineage_with(sql, ParseDialect::UNTARGETED)
}

/// [`extract_lineage`], reading comments and strings as `dialect` does.
pub fn extract_lineage_with(sql: &str, dialect: ParseDialect) -> Result<LineageResult, String> {
    let statements = dialect.parse(sql).map_err(|e| e.to_string())?;

    let stmt = statements.first().ok_or_else(|| "empty SQL".to_string())?;

    match stmt {
        Statement::Query(query) => {
            let mut result = extract_query_lineage(query, &CteScope::new(dialect.with_names))?;
            let mut gaps = BTreeSet::new();
            query_gaps(query, QueryRole::Root, &mut gaps);
            // A column with no source at all (`COUNT(*)`, a literal) is not a
            // gap: it reads nothing. One that names a column but no table is.
            let unattributed = result
                .columns
                .iter()
                .any(|c| c.source_table.is_none() && !c.source_column.is_empty())
                || result
                    .row_selection
                    .iter()
                    .any(|r| r.source_table.is_none())
                || result.reads_listed_name;
            if unattributed {
                gaps.insert(LineageGap::UnattributedColumn);
            }
            if result.unresolved_projections > 0 {
                gaps.insert(LineageGap::UnresolvedProjection);
            }
            result.lineage_gaps = Some(gaps.into_iter().collect());
            Ok(result)
        }
        _ => Err("lineage extraction only supports SELECT statements".to_string()),
    }
}

/// Where a query sits in the statement, for [`query_gaps`]. Only the
/// [`QueryRole::Root`] query's row selection is recorded.
#[derive(Clone, Copy, PartialEq, Eq)]
enum QueryRole {
    Root,
    CteBody,
    DerivedTable,
    Subquery,
}

/// Every [`LineageGap`] in `query` and the queries nested in it.
///
/// A separate walk from the extractor on purpose: it reads the AST for the
/// constructs the extractor skips, so a skip cannot also hide itself here.
fn query_gaps(query: &Query, role: QueryRole, gaps: &mut BTreeSet<LineageGap>) {
    if let Some(with) = &query.with {
        for cte in &with.cte_tables {
            query_gaps(&cte.query, QueryRole::CteBody, gaps);
        }
    }
    let cuts = query.limit_clause.is_some() || query.fetch.is_some();
    if cuts && query.order_by.is_some() {
        nested_row_selection(role, gaps);
    }
    if let Some(order_by) = &query.order_by {
        for inner in immediate_subqueries(order_by) {
            gaps.insert(LineageGap::SubqueryExpression);
            query_gaps(&inner, QueryRole::Subquery, gaps);
        }
    }
    set_expr_gaps(&query.body, role, gaps);
}

/// The row selection of a non-root query is not recorded: name the gap for
/// where the query sits.
fn nested_row_selection(role: QueryRole, gaps: &mut BTreeSet<LineageGap>) {
    match role {
        QueryRole::Root => {}
        QueryRole::CteBody => {
            gaps.insert(LineageGap::CteBodyRowSelection);
        }
        QueryRole::DerivedTable => {
            gaps.insert(LineageGap::DerivedTableRowSelection);
        }
        // The subquery itself is already a `SubqueryExpression` gap.
        QueryRole::Subquery => {}
    }
}

fn set_expr_gaps(body: &SetExpr, role: QueryRole, gaps: &mut BTreeSet<LineageGap>) {
    match body {
        SetExpr::Select(select) => select_gaps(select, role, gaps),
        SetExpr::Query(inner) => query_gaps(inner, role, gaps),
        SetExpr::SetOperation { left, right, .. } => {
            gaps.insert(LineageGap::SetOperation);
            set_expr_gaps(left, role, gaps);
            set_expr_gaps(right, role, gaps);
        }
        // `VALUES`, `TABLE t` and the DML forms: nothing is traced.
        _ => {
            gaps.insert(LineageGap::UnmodelledRelation);
        }
    }
}

fn select_gaps(select: &Select, role: QueryRole, gaps: &mut BTreeSet<LineageGap>) {
    // Row selection of this SELECT: recorded only at the root.
    let mut selects_rows = select.selection.is_some()
        || select.prewhere.is_some()
        || select.having.is_some()
        || select.qualify.is_some()
        || matches!(select.distinct, Some(Distinct::On(_)))
        || select.top.is_some()
        || select.from.iter().any(|t| !t.joins.is_empty());
    match &select.group_by {
        GroupByExpr::All(_) => {
            gaps.insert(LineageGap::GroupByAll);
            selects_rows = true;
        }
        GroupByExpr::Expressions(exprs, _) => selects_rows |= !exprs.is_empty(),
    }
    // Windows: a key is row selection, and a window named after another
    // named window is not resolved.
    for item in &select.projection {
        let mut collector = WindowCollector::default();
        let _ = item.visit(&mut collector);
        for window in &collector.windows {
            selects_rows = true;
            // `OVER w2` with `w2 AS (w1 ORDER BY ts)`, or `OVER (w1 ...)`:
            // the keys `w1` adds are not read.
            let unresolved = resolve_window(window, &select.named_window)
                .is_none_or(|spec| spec.window_name.is_some());
            if unresolved {
                gaps.insert(LineageGap::NestedNamedWindow);
            }
        }
    }
    if selects_rows {
        nested_row_selection(role, gaps);
    }

    for table in &select.from {
        table_with_joins_gaps(table, gaps);
    }
    // `LATERAL VIEW explode(...)` (Databricks, Hive) and `CONNECT BY`: the
    // extractor reads neither, so their columns and keys have no edge.
    if !select.lateral_views.is_empty() || !select.connect_by.is_empty() {
        gaps.insert(LineageGap::UnmodelledRelation);
    }

    // Subquery expressions anywhere in this SELECT except its FROM, which
    // `table_with_joins_gaps` reads.
    let mut inner_queries = immediate_subqueries(&select.projection);
    inner_queries.extend(immediate_subqueries(&select.selection));
    inner_queries.extend(immediate_subqueries(&select.prewhere));
    inner_queries.extend(immediate_subqueries(&select.having));
    inner_queries.extend(immediate_subqueries(&select.qualify));
    inner_queries.extend(immediate_subqueries(&select.group_by));
    for table in &select.from {
        join_condition_subqueries(table, &mut inner_queries);
    }
    for inner in &inner_queries {
        gaps.insert(LineageGap::SubqueryExpression);
        query_gaps(inner, QueryRole::Subquery, gaps);
    }
}

fn join_condition_subqueries(table: &TableWithJoins, out: &mut Vec<Query>) {
    if let TableFactor::NestedJoin {
        table_with_joins, ..
    } = &table.relation
    {
        join_condition_subqueries(table_with_joins, out);
    }
    for join in &table.joins {
        out.extend(immediate_subqueries(&join.join_operator));
        if let TableFactor::NestedJoin {
            table_with_joins, ..
        } = &join.relation
        {
            join_condition_subqueries(table_with_joins, out);
        }
    }
}

fn table_with_joins_gaps(table: &TableWithJoins, gaps: &mut BTreeSet<LineageGap>) {
    table_factor_gaps(&table.relation, gaps);
    for join in &table.joins {
        table_factor_gaps(&join.relation, gaps);
        match &join.join_operator {
            JoinOperator::CrossApply
            | JoinOperator::OuterApply
            | JoinOperator::ArrayJoin
            | JoinOperator::LeftArrayJoin
            | JoinOperator::InnerArrayJoin => {
                gaps.insert(LineageGap::UnmodelledRelation);
            }
            other => {
                if let (Some(JoinConstraint::Natural), _) = join_parts(other) {
                    gaps.insert(LineageGap::NaturalJoin);
                }
            }
        }
    }
}

fn table_factor_gaps(factor: &TableFactor, gaps: &mut BTreeSet<LineageGap>) {
    match factor {
        TableFactor::Table { args: None, .. } => {}
        TableFactor::Derived { subquery, .. } => {
            query_gaps(subquery, QueryRole::DerivedTable, gaps);
        }
        TableFactor::NestedJoin {
            table_with_joins, ..
        } => table_with_joins_gaps(table_with_joins, gaps),
        // A table function (`FROM t(1)`), `PIVOT`, `UNNEST`, JSON tables and
        // every other factor: the extractor reads none of them.
        _ => {
            gaps.insert(LineageGap::UnmodelledRelation);
        }
    }
}

/// The CTE names visible at a point in the walk, folded to lower case, each
/// with what its body resolves to.
///
/// SQL scoping nests inward: a name bound by an outer query's `WITH` is
/// visible inside that query's subqueries, so the map is passed down. It never
/// travels back up — a CTE bound inside a subquery is invisible outside it.
///
/// The value is `None` when the body cannot be read: a recursive CTE's
/// reference to itself, or a body the extractor refuses.
type CteScope = WithNames<Option<Arc<CteBody>>>;

/// Where one output column really comes from: a physical table, a column of
/// it, and how the value is transformed on the way.
type ColumnOrigin = (String, String, TransformKind);

/// What a `WITH` body produces, resolved down to physical tables (#2307).
///
/// A reference to a CTE takes its columns and their lineage from here, the
/// way a derived table takes them from its subquery. A body that reads an
/// earlier CTE was resolved when that body was walked, so a chain of CTEs
/// traces to the physical tables at its end.
#[derive(Debug, Clone, Default)]
struct CteBody {
    /// Output columns by name, with every origin that is known. A column built
    /// from several columns (`a.x * b.y`) has several; one with none known has
    /// an empty list.
    columns: Vec<(String, Vec<ColumnOrigin>)>,
    /// Physical tables an unresolved `SELECT *` in the body reads. Empty when
    /// the body has no star, or when its star cannot be represented
    /// ([`StarModifiers::unmodelled`]).
    star_sources: Vec<String>,
    /// What the body's star does to the columns of [`Self::star_sources`]
    /// (#2618).
    star_modifiers: StarModifiers,
    /// One item per output position, in output order, saying whether
    /// [`Self::columns`] has an entry for it. `None` when the positions are
    /// not known, so a column list cannot rename by position (#3187).
    slots: Option<Vec<bool>>,
    /// Some `WITH` body so far reads a table with the name this body is bound
    /// to, as in `WITH orders AS (SELECT … FROM orders)`.
    hides_table: bool,
    /// See [`TableReference::star_reads_with_name`].
    star_reads_with_name: bool,
    /// The body is a plain `*` (see [`is_plain_star_of_one`]) over one
    /// relation whose columns are a table's own, by position, so its output
    /// positions are that table's. It holds at every level under the `*`.
    in_order: bool,
    /// See [`TableReference::derived_column_list`].
    star_list: Vec<String>,
    /// See [`TableReference::derived_list_unplaced`].
    list_unplaced: bool,
    /// See [`TableReference::derived_star_names`].
    star_names: Vec<String>,
    /// The query, where a later column list can name its first items (see
    /// [`ListedQuery`]).
    query: Option<Arc<ListedQuery>>,
    /// See [`LineageResult::reads_listed_name`].
    reads_listed_name: bool,
    /// [`Self::columns`] and [`Self::star_sources`] can hold more than the
    /// query returns (#3208, #3242): the body's `*`, or one it reads through,
    /// may not return every relation (see [`star_returns_every_relation`]), an
    /// unnamed item is listed under its source's name (see
    /// [`lists_guessed_name`]), or a column list replaced names that are still
    /// listed.
    over_lists: bool,
    /// The body for a star that may not return it, such as `t.*` over a join
    /// with this body: without the columns known only through a derived
    /// table's `*` over a `WITH` name or another derived table, and without
    /// those only a column list names. A star that lists a relation it does
    /// not return would hide a missing column from a contract (#3208), so it
    /// lists no more than this. `None` when the two are the same.
    narrowed: Option<Arc<CteBody>>,
}

/// The query of a `WITH` body whose first items are followed by one that can
/// return several columns, such as a `*`. The position of those first items is
/// known, so a column list names them as an alias on each would (#3197).
#[derive(Debug)]
struct ListedQuery {
    query: Query,
    /// The `WITH` names the query sees.
    scope: CteScope,
    /// The column list on the `WITH` name.
    list: Vec<TableAliasColumnDef>,
    /// What [`CteBody::relisted`] gave for each list on a read. Without it, a
    /// chain of names that each read the one before twice takes time
    /// exponential in its length.
    relisted: Mutex<Vec<RelistedBody>>,
}

/// A column list on a read, and the body it gives.
type RelistedBody = (Vec<TableAliasColumnDef>, Option<CteBody>);

impl ListedQuery {
    /// `None` when no item comes first, or when every position is known.
    fn new(query: &Query, scope: &CteScope, list: &[TableAliasColumnDef]) -> Option<ListedQuery> {
        let items = leading_items(&mut query.clone())?.len();
        (items > 0).then(|| ListedQuery {
            query: query.clone(),
            scope: scope.clone(),
            list: list.to_vec(),
            relisted: Mutex::default(),
        })
    }

    /// The query's lineage and body with [`Self::list`] applied. `None` when
    /// there is no list, or when it replaces no name.
    fn body(self: &Arc<Self>) -> Option<(LineageResult, CteBody)> {
        if self.list.is_empty() {
            return None;
        }
        let mut query = self.query.clone();
        let mut old_items = Vec::new();
        for (item, column) in leading_items(&mut query)?.iter_mut().zip(&self.list) {
            let (SelectItem::ExprWithAlias { expr, .. } | SelectItem::UnnamedExpr(expr)) = item
            else {
                return None;
            };
            let aliased = SelectItem::ExprWithAlias {
                expr: expr.clone(),
                alias: column.name.clone(),
            };
            old_items.push(std::mem::replace(item, aliased));
        }
        let result = extract_query_lineage(&query, &self.scope).ok()?;
        let old_names: Vec<Option<OldName>> = old_items
            .iter()
            .map(|item| {
                let name = item_name(item, &result)?;
                let replaced = self.replaced_origins(&name);
                Some(OldName { name, replaced })
            })
            .collect();
        if old_names.iter().all(Option::is_none) {
            return None;
        }
        let rest = &self.list[old_items.len()..];
        let mut body = CteBody::of_query(&query, &result, rest, &old_names);
        body.query = Some(Arc::clone(self));
        Some((result, body))
    }

    /// The origins of the column `name` where the first star computes it, as
    /// `* REPLACE (CAST(name AS DATE) AS name)` does: those of that expression
    /// as an item of the query.
    fn replaced_origins(&self, name: &str) -> Option<Vec<ColumnOrigin>> {
        let mut query = self.query.clone();
        let (items, star) = first_items(&mut query)?;
        let (SelectItem::Wildcard(options) | SelectItem::QualifiedWildcard(_, options)) = star
        else {
            return None;
        };
        let replace = options.opt_replace.as_ref()?;
        let same = |ident: &Ident| ident.value.eq_ignore_ascii_case(name);
        let element = replace.items.iter().find(|e| same(&e.column_name))?;
        *items.first_mut()? = SelectItem::ExprWithAlias {
            expr: element.expr.clone(),
            alias: element.column_name.clone(),
        };
        let result = extract_query_lineage(&query, &self.scope).ok()?;
        let first = CteBody::from_result(&result).columns.into_iter().next();
        first.map(|(_, origins)| origins)
    }
}

/// The name an item had before a column list renamed it.
struct OldName {
    name: String,
    /// See [`ListedQuery::replaced_origins`].
    replaced: Option<Vec<ColumnOrigin>>,
}

/// Whether the first `SELECT` of `body` reads nothing but tables and `WITH`
/// names, so no derived table, `VALUES` or table function.
fn reads_only_names(body: &SetExpr) -> bool {
    match body {
        SetExpr::Select(select) => {
            let relations = select.from.iter().flat_map(|from| {
                std::iter::once(&from.relation).chain(from.joins.iter().map(|join| &join.relation))
            });
            select.lateral_views.is_empty()
                && relations
                    .into_iter()
                    .all(|relation| matches!(relation, TableFactor::Table { args: None, .. }))
        }
        SetExpr::Query(inner) => reads_only_names(&inner.body),
        SetExpr::SetOperation { left, .. } => reads_only_names(left),
        _ => false,
    }
}

/// The name `item` is listed under (see [`unnamed_entry`]), in a query whose
/// lineage is `result`.
fn item_name(item: &SelectItem, result: &LineageResult) -> Option<String> {
    match item {
        SelectItem::ExprWithAlias { alias, .. } => Some(alias.value.clone()),
        SelectItem::UnnamedExpr(expr) => {
            let alias_map = early_alias_map(&result.source_tables);
            let entry = unnamed_entry(expr, &alias_map, &result.source_tables)?;
            Some(entry.target_column)
        }
        _ => None,
    }
}

/// The items of `query` before the first that can return several columns, and
/// that one. `None` where no item can, or where the items do not name the
/// outputs by position (see [`positions`]).
fn first_items(query: &mut Query) -> Option<(&mut [SelectItem], &mut SelectItem)> {
    fn of_body(body: &mut SetExpr) -> Option<(&mut [SelectItem], &mut SelectItem)> {
        match body {
            SetExpr::Select(select)
                if select.value_table_mode.is_none() && select.exclude.is_none() =>
            {
                let items = select.projection.iter().position(|item| match item {
                    SelectItem::ExprWithAlias { expr, .. } | SelectItem::UnnamedExpr(expr) => {
                        calls_expanding_function(expr)
                    }
                    _ => true,
                })?;
                let (first, rest) = select.projection.split_at_mut(items);
                Some((first, rest.first_mut()?))
            }
            SetExpr::Query(inner) => first_items(inner),
            SetExpr::SetOperation {
                left,
                set_quantifier,
                ..
            } if !matches!(
                set_quantifier,
                SetQuantifier::ByName | SetQuantifier::AllByName | SetQuantifier::DistinctByName
            ) =>
            {
                of_body(left)
            }
            _ => None,
        }
    }
    if !query.pipe_operators.is_empty() {
        return None;
    }
    of_body(&mut query.body)
}

/// The first part of [`first_items`].
fn leading_items(query: &mut Query) -> Option<&mut [SelectItem]> {
    first_items(query).map(|(items, _)| items)
}

impl CteBody {
    /// What `query`, whose lineage is `result`, produces, with the column
    /// list `list` applied. `old_names` are the names its first items had
    /// before an earlier part of the list named them (see [`ListedQuery`]).
    fn of_query(
        query: &Query,
        result: &LineageResult,
        list: &[TableAliasColumnDef],
        old_names: &[Option<OldName>],
    ) -> CteBody {
        let build = |result: &LineageResult| {
            let mut body = CteBody::from_result(result);
            body.settle_star(query, result);
            body.keep_star_names(query, result, old_names);
            body.slots = positions(&query.body, result)
                .or_else(|| star_positions(&query.body, result, &body));
            body
        };
        let mut body = build(result);
        if result.source_tables.iter().any(|t| t.narrowed.is_some()) {
            let mut narrowed = result.clone();
            narrow_relations(&mut narrowed.source_tables);
            body.narrowed = Some(Arc::new(build(&narrowed)));
        }
        let narrowed = body.narrowed_under(list);
        body = body.renamed(list).unwrap_or(body);
        body.narrowed = narrowed.map(Arc::new);
        body
    }

    /// Keeps `old_names`, which the body's first items had before a column
    /// list renamed them, where the body's star may have a column of
    /// that name (#3197).
    fn keep_star_names(
        &mut self,
        query: &Query,
        result: &LineageResult,
        old_names: &[Option<OldName>],
    ) {
        if old_names.is_empty() {
            return;
        }
        // The names that are gone are not listed, but a derived table over
        // this body lists none of its columns, as for any list next to a `*`.
        self.over_lists = true;
        // The star reads `WITH` names only, and their columns are listed.
        let star_is_listed = result.has_star
            && reads_only_names(&query.body)
            && self.star_sources.is_empty()
            && !self.star_modifiers.unmodelled
            && !self.star_reads_with_name;
        let lead = leading_items(&mut query.clone()).map_or(0, |items| items.len());
        let mut seen = Vec::new();
        for (i, old) in old_names.iter().enumerate() {
            let Some(OldName {
                name: old,
                replaced,
            }) = old
            else {
                continue;
            };
            // Of two items with one name, a read gets the first.
            if seen
                .iter()
                .any(|name: &String| name.eq_ignore_ascii_case(old))
            {
                continue;
            }
            seen.push(old.clone());
            let listed = self
                .columns
                .iter()
                .position(|(name, _)| name.eq_ignore_ascii_case(old));
            // An item before the star has the name, so a read gets that one.
            if listed.is_some_and(|at| at < lead) {
                continue;
            }
            // The first star returns it, before any later item of that name.
            if let Some(origins) = replaced {
                match listed {
                    Some(at) => self.columns[at].1 = origins.clone(),
                    None => self.columns.push((old.clone(), origins.clone())),
                }
                continue;
            }
            let star: Vec<StarColumn> = self
                .star_sources
                .iter()
                .map(|table| {
                    let modifiers = self.star_modifiers.for_relation(&[table.as_str()]);
                    modifiers.column(old)
                })
                .collect();
            // `SELECT u.id, * FROM u JOIN v`: the item is a column the star
            // returns too, before any later item of that name.
            let same_name = self.columns[i].1.first().filter(|(table, column, _)| {
                star.iter().all(|column| *column == StarColumn::Kept)
                    && column.eq_ignore_ascii_case(old)
                    && self.columns[i]
                        .1
                        .iter()
                        .all(|(t, c, _)| t == table && c == column)
            });
            let same_name = same_name
                .map(|(table, column, _)| (table.clone(), column.clone(), TransformKind::Direct));
            match listed {
                Some(at) if same_name.is_some() => {
                    self.columns[at].1 = same_name.into_iter().collect();
                }
                Some(_) => {}
                None if star_is_listed => {}
                None if !star.is_empty()
                    && star.iter().all(|column| *column == StarColumn::Excluded) => {}
                None if same_name.is_some() => {
                    self.columns
                        .push((old.clone(), same_name.into_iter().collect()));
                }
                None => self.star_names.push(old.clone()),
            }
        }
    }

    /// [`Self::narrowed`] with the column list `list` applied, or `None` when
    /// that is this body with the list applied. A list over a body with no
    /// known column gives no name.
    fn narrowed_under(&self, list: &[TableAliasColumnDef]) -> Option<CteBody> {
        let own = self.narrowed();
        let known = !own.columns.is_empty() || !own.star_sources.is_empty();
        if self.narrowed.is_none() && (known || list.is_empty()) {
            return None;
        }
        let renamed = own.renamed(list).filter(|_| known);
        Some(renamed.unwrap_or_else(|| own.clone()))
    }

    /// The body with a column list `list` on a read of it, `FROM i AS k(z)`,
    /// where the list names the first items of its query. A shorter list
    /// leaves the later names of the list on the `WITH` name.
    fn relisted(&self, list: &[TableAliasColumnDef]) -> Option<CteBody> {
        let own = self.query.as_ref().filter(|_| !list.is_empty())?;
        let known = || own.relisted.lock().unwrap_or_else(PoisonError::into_inner);
        let found = known().iter().find(|(l, _)| l == list).cloned();
        let body = match found {
            Some((_, body)) => body,
            None => {
                let replaced = list.len().min(own.list.len());
                let listed = Arc::new(ListedQuery {
                    query: own.query.clone(),
                    scope: own.scope.clone(),
                    list: [list, &own.list[replaced..]].concat(),
                    relisted: Mutex::default(),
                });
                let body = listed.body().map(|(_, body)| body);
                known().push((list.to_vec(), body.clone()));
                body
            }
        };
        let mut body = body?;
        body.hides_table = self.hides_table;
        body.share_hides_table();
        Some(body)
    }

    /// Sets [`Self::hides_table`] on [`Self::narrowed`] too.
    fn share_hides_table(&mut self) {
        if let Some(narrowed) = self.narrowed.as_mut() {
            Arc::make_mut(narrowed).hides_table = self.hides_table;
        }
    }

    /// See [`Self::narrowed`].
    fn narrowed(&self) -> &CteBody {
        self.narrowed.as_deref().unwrap_or(self)
    }

    /// The body as a column list names it: `WITH i(z)`, `FROM i AS k(z)` or
    /// `(SELECT …) AS d(z)` (#3187). The list renames columns by position. A
    /// shorter list leaves the rest of the names as they are. A listed
    /// position with no entry, such as an unnamed `a + b`, gets the listed
    /// name and no origin.
    ///
    /// Where the positions are known (see [`positions`]), names past the
    /// output are no columns: DuckDB takes such a list on a `WITH` body, and
    /// other lists longer than the output are refused.
    ///
    /// Over a plain `*` of one table, the list is carried to the consumer
    /// that knows that table's columns (#3197). Where the positions are not
    /// known, the listed names are added and no name of [`Self::narrowed`] is
    /// dropped. A listed name the body already has keeps no origin, as the
    /// list may have put another column under it.
    ///
    /// A body with no known column gets the listed names, which the query
    /// returns whatever it reads (#3208). The names may be only a part of the
    /// output, so a schema built from them is never complete.
    ///
    /// `None` when there is no list.
    fn renamed(&self, list: &[TableAliasColumnDef]) -> Option<CteBody> {
        if list.is_empty() {
            return None;
        }
        let most = self.slots.as_ref().map_or(list.len(), Vec::len);
        let listed: Vec<String> = list
            .iter()
            .take(most)
            .map(|column| column.name.value.clone())
            .collect();
        if let Some(slots) = self.slots.as_ref() {
            return Some(self.renamed_by_position(slots, &listed));
        }
        if self.in_order
            && self.columns.is_empty()
            && self.star_sources.len() == 1
            && !self.star_modifiers.unmodelled
            && !self.list_unplaced
        {
            let mut star_list = listed;
            star_list.extend(self.star_list.iter().skip(list.len()).cloned());
            return Some(CteBody {
                slots: None,
                star_list,
                ..self.clone()
            });
        }
        // The list may have replaced a name that is kept here, so no name is
        // kept that only a derived table or an earlier list gave (#3208).
        let kept = self.narrowed();
        let mut body = CteBody {
            slots: None,
            list_unplaced: true,
            over_lists: !kept.columns.is_empty() || !kept.star_sources.is_empty(),
            hides_table: self.hides_table,
            ..kept.clone()
        };
        let add = !kept.columns.is_empty() || kept.star_sources.is_empty();
        for name in &listed {
            let mut present = false;
            for (column, origins) in &mut body.columns {
                if column.eq_ignore_ascii_case(name) {
                    origins.clear();
                    present = true;
                }
            }
            if add && !present {
                body.columns.push((name.clone(), Vec::new()));
            }
            if !body.star_list.contains(name) {
                body.star_list.push(name.clone());
            }
        }
        Some(body)
    }

    /// [`Self::renamed`] where every listed position is known.
    fn renamed_by_position(&self, slots: &[bool], listed: &[String]) -> CteBody {
        let mut names = listed.iter().cloned().fuse();
        let mut entries = self.columns.iter();
        let mut renamed = CteBody {
            columns: Vec::new(),
            slots: Some(Vec::new()),
            // A list that names every output leaves no other name.
            over_lists: self.over_lists && listed.len() < slots.len(),
            ..self.clone()
        };
        for &has_entry in slots {
            let entry = has_entry.then(|| entries.next()).flatten();
            let column = match names.next() {
                Some(name) => Some((name, entry.map_or_else(Vec::new, |(_, o)| o.clone()))),
                None => entry.cloned(),
            };
            renamed
                .slots
                .iter_mut()
                .for_each(|s| s.push(column.is_some()));
            renamed.columns.extend(column);
        }
        renamed
    }

    /// Marks the body of [`Self::from_result`] with its query's shape: a
    /// column list a relation carries keeps its positions only through a
    /// plain `*`, and a new one is placed only over a body that is in order.
    fn settle_star(&mut self, query: &Query, result: &LineageResult) {
        let plain = is_plain_star_of_one(query);
        self.list_unplaced |= !self.star_list.is_empty() && !plain;
        self.over_lists = lists_guessed_name(&query.body, result)
            || (result.has_star
                && (!star_returns_every_relation(&query.body, &result.source_tables)
                    || (self.list_unplaced && !plain)
                    || result.source_tables.iter().any(|t| t.over_lists)));
        self.in_order = plain
            && match result.source_tables.as_slice() {
                [only] => match only.binding {
                    // A derived table has this name and is never a table.
                    TableBinding::Physical if only.name == "(subquery)" => only.derived_in_order,
                    TableBinding::Physical => true,
                    TableBinding::Cte => only.body.as_ref().is_some_and(|body| body.in_order),
                    TableBinding::Unsure => false,
                },
                _ => false,
            };
    }

    /// Reads each relation as `result` resolved it, never by name again: the
    /// body may have a `WITH` clause of its own, which the scope around the
    /// body does not hold (#3038).
    fn from_result(result: &LineageResult) -> Self {
        let mut body = CteBody {
            reads_listed_name: result.reads_listed_name,
            ..CteBody::default()
        };
        for (i, col) in result.columns.iter().enumerate() {
            let origin = result.column_origins.get(i).cloned().flatten();
            // One entry per source column of an expression (#2318): the later
            // ones add origins to the column the first one named.
            if col.extra_source
                && let Some((_, origins)) = body.columns.last_mut()
            {
                origins.extend(origin);
            } else {
                body.columns
                    .push((col.target_column.clone(), origin.into_iter().collect()));
            }
        }
        let own = &result.star_modifiers;
        if result.has_star && reads_unsure_relation(result) {
            body.star_modifiers.unmodelled = true;
        } else if result.has_star && !own.unmodelled {
            // A column a listed relation passes through the star: dropped by
            // `EXCEPT`, kept with no known origin by `REPLACE` (#2618).
            let pass =
                |body: &mut CteBody, own: &StarModifiers, name: &str, origin: &[ColumnOrigin]| {
                    if body.has_column(name) {
                        return;
                    }
                    match own.column(name) {
                        StarColumn::Kept => body.columns.push((name.to_string(), origin.to_vec())),
                        StarColumn::Replaced => body.columns.push((name.to_string(), Vec::new())),
                        StarColumn::Excluded => {}
                    }
                };
            let mut carried: Vec<StarModifiers> = Vec::new();
            let mut lists: Vec<(&[String], bool, StarModifiers)> = Vec::new();
            for t in &result.source_tables {
                let list = if t.column_list.is_empty() {
                    &t.derived_column_list
                } else {
                    &t.column_list
                };
                let own_t = own.for_relation(&relation_names(t));
                if !list.is_empty() || t.derived_list_unplaced {
                    lists.push((list, t.derived_list_unplaced, own_t.clone()));
                }
                body.star_reads_with_name |= t.star_reads_with_name;
                for name in &t.derived_star_names {
                    let listed = body.has_column(name)
                        || body.star_names.iter().any(|n| n.eq_ignore_ascii_case(name));
                    if own_t.column(name) != StarColumn::Excluded && !listed {
                        body.star_names.push(name.clone());
                    }
                }
                match t.binding {
                    TableBinding::Cte => {
                        // One entry per origin of a column: the ones after
                        // the first have `extra_source` set.
                        for column in t.cte_columns.chunk_by(|_, next| next.extra_source) {
                            let origins: Vec<ColumnOrigin> = column
                                .iter()
                                .filter_map(|c| {
                                    let table = c.source_table.clone()?;
                                    Some((table, c.source_column.clone(), c.transform.clone()))
                                })
                                .collect();
                            pass(&mut body, &own_t, &column[0].target_column, &origins);
                        }
                        body.star_sources.extend(t.derived_sources.iter().cloned());
                        carried.push(t.star_modifiers.clone());
                    }
                    TableBinding::Physical if t.name == "(subquery)" => {
                        for name in t.derived_columns.iter().flatten() {
                            pass(&mut body, &own_t, name, &[]);
                        }
                        body.star_sources.extend(t.derived_sources.iter().cloned());
                        carried.push(t.star_modifiers.clone());
                    }
                    TableBinding::Physical => body.star_sources.push(t.name.clone()),
                    // Excluded above.
                    TableBinding::Unsure => {}
                }
            }
            carried.retain(|m| !m.is_empty());
            // One relation's list keeps its positions only when it is the
            // one relation and this star changes no column. Else which names
            // it replaced is unknown.
            match lists.as_slice() {
                [] => {}
                [(list, unplaced, _)] if result.source_tables.len() == 1 && own.is_empty() => {
                    body.star_list = list.to_vec();
                    body.list_unplaced = *unplaced;
                }
                _ => {
                    body.list_unplaced = true;
                    for (list, _, own_t) in &lists {
                        for name in *list {
                            // This star drops a name excluded for the relation.
                            if own_t.column(name) != StarColumn::Excluded
                                && !body.star_list.contains(name)
                            {
                                body.star_list.push(name.clone());
                            }
                        }
                    }
                }
            }
            let inherited = match carried.as_slice() {
                [] => StarModifiers::default(),
                [only] if result.source_tables.len() == 1 => only.clone(),
                // One relation's star changed its columns and another's did
                // not: one set of modifiers cannot say which is which.
                _ => StarModifiers {
                    unmodelled: true,
                    ..StarModifiers::default()
                },
            };
            body.star_modifiers = match own.keyed_by_source(&result.source_tables) {
                // Per-relation modifiers over a relation that is itself a
                // `WITH` name or a derived table are not carried further.
                Some(keyed) if keyed.by_relation.is_empty() || inherited.is_empty() => {
                    keyed.over(&inherited)
                }
                _ => StarModifiers {
                    unmodelled: true,
                    ..StarModifiers::default()
                },
            };
            if body.star_modifiers.unmodelled {
                body.star_sources.clear();
            }
            body.star_sources.dedup();
        } else if result.has_star {
            body.star_modifiers = own.clone();
        }
        body
    }

    fn has_column(&self, name: &str) -> bool {
        self.columns
            .iter()
            .any(|(n, _)| n.eq_ignore_ascii_case(name))
    }

    /// Whether a column list over the body's star gave the name `column`.
    fn lists(&self, column: &str) -> bool {
        self.star_list
            .iter()
            .any(|listed| listed.eq_ignore_ascii_case(column))
    }

    /// The origin of `column` read from this CTE. A column the body does not
    /// list passes through its `SELECT *` only when exactly one table feeds
    /// the star; with several, the owner is unknown.
    fn origins_of(&self, column: &str) -> Vec<ColumnOrigin> {
        if let Some((_, origins)) = self
            .columns
            .iter()
            .find(|(n, _)| n.eq_ignore_ascii_case(column))
        {
            return origins.clone();
        }
        match self.star_sources.as_slice() {
            // A name a column list gave: which table column it is stays
            // unknown here (#3197).
            _ if self.lists(column) => Vec::new(),
            // The column may come from the `WITH` name that is not listed.
            _ if self.star_reads_with_name => Vec::new(),
            [only] => {
                let modifiers = self.star_modifiers.for_relation(&[only.as_str()]);
                if modifiers.unmodelled || modifiers.column(column) != StarColumn::Kept {
                    return Vec::new();
                }
                vec![(only.clone(), column.to_string(), TransformKind::Direct)]
            }
            _ => Vec::new(),
        }
    }
}

/// The transform of an outer read over an inner one. A plain read keeps what
/// the inner column did; a fallible inner cast stays fallible under a cast.
fn compose_transform(outer: &TransformKind, inner: &TransformKind) -> TransformKind {
    match (outer, inner) {
        (TransformKind::Direct, inner) => inner.clone(),
        (TransformKind::Cast, TransformKind::TryCast) => TransformKind::TryCast,
        (outer, _) => outer.clone(),
    }
}

/// The transform of an outer read (`outer`) over one CTE column whose body
/// edge is `inner`. A bare read keeps what the body did. A cast chain stays a
/// cast, and a fallible inner cast stays fallible. Any other wrapper over a
/// computed column (`MAX(label)` over a cast, an aggregate, or an expression)
/// has no one column's type, so it is an `Expression`, as the inline form is.
fn compose_cte_read(outer: &TransformKind, inner: &TransformKind) -> TransformKind {
    match (outer, inner) {
        (TransformKind::Direct, _) | (_, TransformKind::Direct) => compose_transform(outer, inner),
        (TransformKind::Cast, TransformKind::Cast | TransformKind::TryCast) => {
            compose_transform(outer, inner)
        }
        _ => compose_multi_origin_transform(outer),
    }
}

/// The transform of an outer read over a CTE column built from several
/// columns. The inner value is an `Expression`, so a cast or a function over it
/// has no one column's type either; `COUNT` and a fallible cast keep their
/// own nullability rules.
fn compose_multi_origin_transform(outer: &TransformKind) -> TransformKind {
    match outer {
        TransformKind::Direct => TransformKind::Expression,
        TransformKind::TryCast => TransformKind::TryCast,
        TransformKind::Aggregation(f) if f == "COUNT" => outer.clone(),
        TransformKind::Cast | TransformKind::Aggregation(_) | TransformKind::Expression => {
            TransformKind::Expression
        }
    }
}

/// Starts the qualifier [`mark_qualifiers`] writes. A name in SQL cannot hold
/// it: PostgreSQL refuses a zero character even in quotes.
const MARK: char = '\0';

/// The relation a marked qualifier stands for.
fn marked_relation<'a>(
    qualifier: &str,
    source_tables: &'a [TableReference],
) -> Option<&'a TableReference> {
    source_tables.get(qualifier.strip_prefix(MARK)?.parse::<usize>().ok()?)
}

/// The positions of the relations that answer to `qualifier` ignoring case.
fn answering(qualifier: &str, source_tables: &[TableReference]) -> Vec<usize> {
    source_tables
        .iter()
        .enumerate()
        .filter(|(_, t)| t.answers_to(qualifier))
        .map(|(index, _)| index)
        .collect()
}

/// The one relation `qualifier` names by the warehouse's case and quote
/// rules, when several answer to it ignoring case (#3183): in
/// `t1 AS "O" JOIN t2 AS o`, PostgreSQL reads `o.id` from `t2`. `None` when
/// fewer than two answer, none of them by an alias (#3196), or the rules do
/// not single one out.
fn exact_relation(
    qualifier: &Ident,
    source_tables: &[TableReference],
    rules: NameRules,
) -> Option<usize> {
    let answering = answering(&qualifier.value, source_tables);
    if answering.len() < 2
        || answering
            .iter()
            .all(|&index| source_tables[index].alias.is_none())
    {
        return None;
    }
    let mut exact = answering.into_iter().filter(|&index| {
        source_tables[index]
            .binding_name()
            .is_some_and(|binding| same_ident(rules, &binding, qualifier) == Some(true))
    });
    match (exact.next(), exact.next()) {
        (Some(index), None) => Some(index),
        _ => None,
    }
}

/// Whether two relations of one `FROM` answer to one name ignoring case.
fn has_shared_name(source_tables: &[TableReference]) -> bool {
    let names: Vec<String> = source_tables
        .iter()
        .filter_map(TableReference::binding_name)
        .map(|name| name.value.to_ascii_lowercase())
        .collect();
    names.iter().collect::<HashSet<_>>().len() < names.len()
}

/// Rewrite each column qualifier of `node` that [`exact_relation`] settles.
/// The column is then read from that relation, not from the first one that
/// answers ignoring case. A nested query has its own `FROM`, and no reader of
/// the rewritten node looks inside one.
fn mark_qualifiers<V: VisitMut>(node: &mut V, source_tables: &[TableReference], rules: NameRules) {
    let _ = visit_expressions_mut(node, |expr| {
        if let Expr::CompoundIdentifier(parts) = expr
            && parts.len() >= 2
        {
            let at = parts.len() - 2;
            if let Some(index) = exact_relation(&parts[at], source_tables, rules) {
                parts[at] = Ident::new(format!("{MARK}{index}"));
            }
        }
        ControlFlow::<()>::Continue(())
    });
}

/// `projection` with the qualifiers of its value edges marked, item by item.
///
/// A value edge must name the relation type inference reads the column from.
/// Inference merges relations that share a name ignoring case, and the last
/// one wins (#3196). An edge to an earlier one would prove a nullable bit that
/// inference took from the last, and `E022` would refuse a valid model. So an
/// item is marked only when each shared name in it means the last relation.
/// When the last is a table Rocky has no schema for, inference reads an
/// earlier one, whose type is a guess for a sub-query or a `WITH` name: the
/// earlier ones must be tables. Any other item keeps the answer it had.
fn mark_projection(
    select: &Select,
    source_tables: &[TableReference],
    rules: NameRules,
) -> Vec<SelectItem> {
    // Inference also reads the relations of a parenthesised join and the
    // like, which `source_tables` does not list: the last one is not known.
    let all_listed = select.from.iter().all(|from| {
        std::iter::once(&from.relation)
            .chain(from.joins.iter().map(|join| &join.relation))
            .all(|f| matches!(f, TableFactor::Table { .. } | TableFactor::Derived { .. }))
    });
    let reads_the_last = |qualifier: &Ident| {
        let answering = answering(&qualifier.value, source_tables);
        let (last, earlier) = match answering.as_slice() {
            [] | [_] => return true,
            [earlier @ .., last] => (*last, earlier),
        };
        // Inference keeps the quotes of a table with no alias, so `"O"` does
        // not share a name with `o` there.
        exact_relation(qualifier, source_tables, rules) == Some(last)
            && earlier.iter().all(|&index| {
                let t = &source_tables[index];
                t.binding == TableBinding::Physical && t.name != "(subquery)"
            })
            && (source_tables[last].alias.is_some()
                || source_tables[last]
                    .binding_name()
                    .is_some_and(|name| name.quote_style.is_none()))
    };
    let mut projection = select.projection.clone();
    if all_listed {
        for item in &mut projection {
            let earlier = visit_expressions(item, |expr| match expr {
                Expr::CompoundIdentifier(parts)
                    if parts.len() >= 2 && !reads_the_last(&parts[parts.len() - 2]) =>
                {
                    ControlFlow::Break(())
                }
                _ => ControlFlow::Continue(()),
            });
            if earlier.is_continue() {
                mark_qualifiers(item, source_tables, rules);
            }
        }
    }
    projection
}

/// The relation a column reference names: by alias first, then by name.
fn find_relation<'a>(
    table: &str,
    source_tables: &'a [TableReference],
) -> Option<&'a TableReference> {
    if let Some(relation) = marked_relation(table, source_tables) {
        return Some(relation);
    }
    source_tables
        .iter()
        .find(|t| {
            t.alias
                .as_deref()
                .is_some_and(|a| a.eq_ignore_ascii_case(table))
        })
        .or_else(|| {
            source_tables
                .iter()
                .find(|t| t.name.eq_ignore_ascii_case(table))
        })
}

/// How a read of `table.column` resolves when `table` may be a CTE.
enum CteRead {
    /// `table` is not a CTE: the read stays as it is.
    NotCte,
    /// The read goes through a CTE to these physical origins: one for a
    /// column of the body, several for a column built from several columns.
    Origins(Vec<ColumnOrigin>),
    /// The read goes through a CTE whose column origin is unknown.
    Unknown,
    /// The read names a column that a column list gave. It is a column of the
    /// table under another name, and which one is not known here (#3197).
    Listed,
}

fn read_through_cte(table: &str, column: &str, source_tables: &[TableReference]) -> CteRead {
    // An aliased relation is named by its alias only: in `orders AS o`, the
    // qualifier `orders` cannot name it.
    let by_alias = marked_relation(table, source_tables).or_else(|| {
        source_tables.iter().find(|t| {
            t.alias
                .as_deref()
                .is_some_and(|a| a.eq_ignore_ascii_case(table))
        })
    });
    let relation = match by_alias {
        Some(relation) => relation,
        None => {
            let named: Vec<&TableReference> = source_tables
                .iter()
                .filter(|t| t.alias.is_none() && t.may_be_named(table))
                .collect();
            match named.as_slice() {
                [only] => only,
                // `FROM "Orders" JOIN orders`: the qualifier has lost its
                // quotes, so it cannot say which of the two it names.
                [_, _, ..] if named.iter().any(|t| t.binding != TableBinding::Physical) => {
                    return CteRead::Unknown;
                }
                [_, _, ..] => return CteRead::NotCte,
                // Not valid SQL: the only relation of that name has an
                // alias. Read it as before, so a CTE name never stays on
                // an entry.
                [] => match source_tables
                    .iter()
                    .find(|t| t.name.eq_ignore_ascii_case(table))
                {
                    Some(relation) => relation,
                    None => return CteRead::NotCte,
                },
            }
        }
    };
    match relation.binding {
        // `FROM u AS k(z)`.
        TableBinding::Physical
            if relation
                .column_list
                .iter()
                .any(|listed| listed.eq_ignore_ascii_case(column)) =>
        {
            CteRead::Listed
        }
        TableBinding::Physical => CteRead::NotCte,
        TableBinding::Unsure => CteRead::Unknown,
        TableBinding::Cte => {
            let Some(body) = relation.body.as_ref() else {
                return CteRead::Unknown;
            };
            match body.origins_of(column) {
                origins if !origins.is_empty() => CteRead::Origins(origins),
                _ if body.lists(column) => CteRead::Listed,
                _ => CteRead::Unknown,
            }
        }
    }
}

/// Rewrite a row-selection edge that reads through a CTE so it names the
/// CTE body's physical origin, or no table when that is unknown. A CTE column
/// built from several columns yields one edge per origin.
fn resolve_row_selection(
    rs: RowSelectionLineage,
    source_tables: &[TableReference],
) -> Vec<RowSelectionLineage> {
    let Some(table) = rs.source_table.clone() else {
        return vec![rs];
    };
    match read_through_cte(&table, &rs.source_column, source_tables) {
        CteRead::NotCte => vec![RowSelectionLineage {
            source_table: Some(renamed_qualifier(table, source_tables)),
            ..rs
        }],
        CteRead::Origins(origins) => origins
            .into_iter()
            .map(|(t, c, _)| RowSelectionLineage {
                source_table: Some(t),
                source_column: c,
                physical: true,
                ..rs.clone()
            })
            .collect(),
        CteRead::Unknown | CteRead::Listed => vec![RowSelectionLineage {
            source_table: None,
            ..rs
        }],
    }
}

/// Rewrite every column and row-selection entry of one `SELECT` that reads
/// through a CTE so it names the CTE body's physical origin, or no table when
/// that is unknown (#2307). A CTE named like a source shadows it, so an entry
/// must never keep the CTE's name: a consumer would bind it to the same-named
/// object and take that object's types.
///
/// Also records each column's origin for [`CteBody::from_result`]. Runs once
/// per `SELECT`: a rewritten entry names a physical table that a CTE in the
/// same scope may shadow, so resolving it again would be wrong.
fn resolve_through_ctes(result: &mut LineageResult) {
    let mut columns = Vec::with_capacity(result.columns.len());
    let mut origins = Vec::with_capacity(result.columns.len());
    let mut reads_listed_name = result
        .source_tables
        .iter()
        .filter_map(|t| t.body.as_ref())
        .any(|body| body.reads_listed_name);
    for mut col in std::mem::take(&mut result.columns) {
        let Some(table) = col.source_table.clone() else {
            columns.push(col);
            origins.push(None);
            continue;
        };
        let read = read_through_cte(&table, &col.source_column, &result.source_tables);
        reads_listed_name |= matches!(read, CteRead::Listed);
        match read {
            CteRead::NotCte => {
                let origin = match find_relation(&table, &result.source_tables) {
                    Some(t) if t.name == "(subquery)" => None,
                    Some(t) => Some((
                        t.name.clone(),
                        col.source_column.clone(),
                        col.transform.clone(),
                    )),
                    None => Some((
                        renamed_qualifier(table.clone(), &result.source_tables),
                        col.source_column.clone(),
                        col.transform.clone(),
                    )),
                };
                col.source_table = Some(renamed_qualifier(table, &result.source_tables));
                columns.push(col);
                origins.push(origin);
            }
            CteRead::Origins(inner) => {
                // A column built from several columns is an `Expression` edge
                // per origin, whatever wraps it here.
                let many = inner.len() > 1;
                for (i, (t, c, inner_kind)) in inner.into_iter().enumerate() {
                    let mut entry = col.clone();
                    entry.extra_source |= i > 0;
                    entry.transform = if many {
                        compose_multi_origin_transform(&col.transform)
                    } else {
                        compose_cte_read(&col.transform, &inner_kind)
                    };
                    entry.source_table = Some(t.clone());
                    entry.source_column = c.clone();
                    entry.physical = true;
                    origins.push(Some((t, c, entry.transform.clone())));
                    columns.push(entry);
                }
            }
            CteRead::Unknown | CteRead::Listed => {
                col.source_table = None;
                columns.push(col);
                origins.push(None);
            }
        }
    }
    // Two reads of one item can reach one origin only here, through two
    // relations (`COALESCE("Orders".id, o.id)` when both are the CTE): keep
    // the first. An item's entries start at one with `extra_source` unset.
    let mut seen = HashSet::new();
    let (columns, origins) = columns
        .into_iter()
        .zip(origins)
        .filter(|(col, _)| {
            if !col.extra_source {
                seen.clear();
            }
            col.source_table.is_none()
                || seen.insert((col.source_table.clone(), col.source_column.to_lowercase()))
        })
        .unzip();
    result.columns = columns;
    result.column_origins = origins;
    result.reads_listed_name = reads_listed_name;
    let source_tables = &result.source_tables;
    let mut seen = HashSet::new();
    result.row_selection = std::mem::take(&mut result.row_selection)
        .into_iter()
        .flat_map(|rs| resolve_row_selection(rs, source_tables))
        .filter(|rs| seen.insert(rs.clone()))
        .collect();
}

/// The real table names read inside `query`'s own `WITH` bodies, in clause
/// order, with `WITH`-bound names removed; and the scope `query`'s main body
/// sees: the outer CTEs plus every CTE this clause binds, with its body.
///
/// **Binding is incremental, and that is the whole point.** Inside CTE *i*,
/// only CTEs 1..*i*-1 are visible — plus *i* itself when the clause is
/// `RECURSIVE`, because a recursive CTE names itself. Binding the whole clause
/// up front would read a real table in an earlier body as a reference to a
/// later CTE and silently drop its edge:
///
/// ```sql
/// WITH a AS (SELECT * FROM orders),   -- a real read of model `orders`
///      orders AS (SELECT 1)            -- the CTE, defined AFTER
/// SELECT * FROM a
/// ```
fn walk_cte_bodies(query: &Query, outer: &CteScope) -> (NestedReads, CteScope) {
    let Some(with) = &query.with else {
        return (NestedReads::default(), outer.clone());
    };
    let mut visible = outer.clone();
    let mut found = NestedReads::default();
    for cte in &with.cte_tables {
        let own_name = &cte.alias.name;
        let mut body_scope = visible.clone();
        if with.recursive {
            body_scope.insert(own_name, None);
        }
        let list = &cte.alias.columns;
        let listed = ListedQuery::new(&cte.query, &body_scope, list).map(Arc::new);
        let body = match listed.as_ref().and_then(ListedQuery::body) {
            Some(read) => Ok(read),
            None => extract_query_lineage(&cte.query, &body_scope).map(|inner| {
                let mut body = CteBody::of_query(&cte.query, &inner, list, &[]);
                body.query = listed;
                (inner, body)
            }),
        };
        let body = match body {
            Ok((inner, mut body)) => {
                collect_nested(&inner, &mut found);
                body.hides_table = found.reads_table(&own_name.value)
                    || body
                        .columns
                        .iter()
                        .flat_map(|(_, origins)| origins.iter().map(|(table, ..)| table))
                        .chain(&body.star_sources)
                        .any(|table| same_name(table, &own_name.value));
                body.share_hides_table();
                Some(Arc::new(body))
            }
            Err(_) => None,
        };
        visible.insert(own_name, body);
    }
    (found, visible)
}

/// The output positions of `body`, whose lineage is `result`: one item per
/// position, saying whether `result` has a column group for it. The leftmost
/// `SELECT` names the outputs. `None` when the count is not fixed by the SQL: a
/// star, a function that can return several columns, `SELECT AS STRUCT`, or a
/// `UNION BY NAME`, whose other branches can add columns.
fn positions(body: &SetExpr, result: &LineageResult) -> Option<Vec<bool>> {
    match body {
        SetExpr::Select(select)
            if select.value_table_mode.is_none() && select.exclude.is_none() =>
        {
            let alias_map = early_alias_map(&result.source_tables);
            select
                .projection
                .iter()
                .map(|item| match item {
                    SelectItem::ExprWithAlias { expr, .. } => {
                        (!calls_expanding_function(expr)).then_some(true)
                    }
                    SelectItem::UnnamedExpr(expr) => (!calls_expanding_function(expr))
                        .then(|| unnamed_entry(expr, &alias_map, &result.source_tables).is_some()),
                    _ => None,
                })
                .collect()
        }
        SetExpr::Query(inner) => positions(&inner.body, result),
        SetExpr::SetOperation {
            left,
            set_quantifier,
            ..
        } if !matches!(
            set_quantifier,
            SetQuantifier::ByName | SetQuantifier::AllByName | SetQuantifier::DistinctByName
        ) =>
        {
            positions(left, result)
        }
        _ => None,
    }
}

/// Whether `query` is a `SELECT` of one `*` from one relation, with nothing
/// else in `FROM` and no pipe operator: the star's output positions are then
/// that relation's. A derived table that reads no table adds no entry to
/// `source_tables`, but its columns are in the star, so `FROM` itself is
/// checked.
fn is_plain_star_of_one(query: &Query) -> bool {
    if !query.pipe_operators.is_empty() {
        return false;
    }
    let SetExpr::Select(select) = query.body.as_ref() else {
        return false;
    };
    let [SelectItem::Wildcard(_)] = select.projection.as_slice() else {
        return false;
    };
    let [from] = select.from.as_slice() else {
        return false;
    };
    from.joins.is_empty()
        && matches!(
            from.relation,
            TableFactor::Table { args: None, .. } | TableFactor::Derived { alias: Some(_), .. }
        )
        && select.lateral_views.is_empty()
        && select.value_table_mode.is_none()
        && select.exclude.is_none()
}

/// Whether every relation in `tables`, those `query` reads, is known to give
/// its columns to the star in `query`: not behind a `SEMI` or `ANTI` join, and
/// not when only qualified stars (`i.*`) pick among several relations or name
/// something else, such as a struct column (`s.*`).
fn star_returns_every_relation(query: &SetExpr, tables: &[TableReference]) -> bool {
    let select = match query {
        SetExpr::Select(select) => select,
        SetExpr::Query(inner) => return star_returns_every_relation(&inner.body, tables),
        SetExpr::SetOperation { left, .. } => return star_returns_every_relation(left, tables),
        _ => return false,
    };
    let filtering_join = select.from.iter().flat_map(|t| &t.joins).any(|join| {
        matches!(
            join.join_operator,
            JoinOperator::Semi(_)
                | JoinOperator::LeftSemi(_)
                | JoinOperator::RightSemi(_)
                | JoinOperator::Anti(_)
                | JoinOperator::LeftAnti(_)
                | JoinOperator::RightAnti(_)
        )
    });
    // A table function is not listed in `tables`, so `FROM` itself must hold
    // one relation for a qualified star to be all of it.
    let only = match (tables, select.from.as_slice()) {
        ([only], [from]) if from.joins.is_empty() => Some(only),
        _ => None,
    };
    !filtering_join
        && select.projection.iter().any(|item| match item {
            SelectItem::Wildcard(_) => true,
            SelectItem::QualifiedWildcard(
                sqlparser::ast::SelectItemQualifiedWildcardKind::ObjectName(name),
                _,
            ) => only.is_some_and(|only| only.is_qualified_by(&name.to_string())),
            _ => false,
        })
}

/// Whether an unnamed item of `query`, such as `max(ts)`, is listed under the
/// name of the column it reads (see [`unnamed_entry`]). The warehouse names
/// that output, so the query may return no column of the listed name.
fn lists_guessed_name(query: &SetExpr, result: &LineageResult) -> bool {
    match query {
        SetExpr::Select(select) => {
            let alias_map = early_alias_map(&result.source_tables);
            select.projection.iter().any(|item| match item {
                SelectItem::UnnamedExpr(Expr::Identifier(_) | Expr::CompoundIdentifier(_)) => false,
                SelectItem::UnnamedExpr(expr) => {
                    unnamed_entry(expr, &alias_map, &result.source_tables).is_some()
                }
                _ => false,
            })
        }
        SetExpr::Query(inner) => lists_guessed_name(&inner.body, result),
        SetExpr::SetOperation { left, .. } => lists_guessed_name(left, result),
        _ => false,
    }
}

/// Replaces each relation by its form for a star that may not return it (see
/// [`CteBody::narrowed`]).
fn narrow_relations(tables: &mut [TableReference]) {
    for table in tables {
        if let Some(narrowed) = table.narrowed.take() {
            *table = *narrowed;
        }
    }
}

/// The positions of a bare `SELECT *` over one `WITH` name, which are that
/// name's own (#3197): `x AS (SELECT * FROM i)`. `None` for any other body,
/// and when `body` does not hold one column per position, as after a repeated
/// name.
fn star_positions(query: &SetExpr, result: &LineageResult, body: &CteBody) -> Option<Vec<bool>> {
    let SetExpr::Select(select) = query else {
        return None;
    };
    let [SelectItem::Wildcard(options)] = select.projection.as_slice() else {
        return None;
    };
    let plain = options.opt_ilike.is_none()
        && options.opt_exclude.is_none()
        && options.opt_except.is_none()
        && options.opt_replace.is_none()
        && options.opt_rename.is_none()
        && select.value_table_mode.is_none()
        && select.exclude.is_none();
    // `FROM` must hold that name and nothing else. A derived table that reads
    // no table adds no entry to `source_tables`, but its columns are in the
    // star.
    let [from] = select.from.as_slice() else {
        return None;
    };
    if !from.joins.is_empty()
        || !matches!(from.relation, TableFactor::Table { args: None, .. })
        || !select.lateral_views.is_empty()
    {
        return None;
    }
    let [only] = result.source_tables.as_slice() else {
        return None;
    };
    let slots = only.body.as_ref()?.slots.as_ref()?;
    (plain && slots.iter().filter(|&&named| named).count() == body.columns.len())
        .then(|| slots.clone())
}

/// Whether the table name `table` is the one-part name `name`, quotes and case
/// aside.
fn same_name(table: &str, name: &str) -> bool {
    crate::with_names::unquoted(table).is_some_and(|table| table.eq_ignore_ascii_case(name))
}

/// Whether `expr` calls a function that can return several columns.
pub fn calls_expanding_function(expr: &Expr) -> bool {
    sqlparser::ast::visit_expressions(expr, |e| match e {
        Expr::Function(function)
            if function
                .name
                .0
                .last()
                .and_then(sqlparser::ast::ObjectNamePart::as_ident)
                .is_some_and(|ident| {
                    matches!(
                        ident.value.to_ascii_lowercase().as_str(),
                        "unnest"
                            | "explode"
                            | "explode_outer"
                            | "posexplode"
                            | "posexplode_outer"
                            | "inline"
                            | "inline_outer"
                            | "json_tuple"
                            | "stack"
                            | "columns"
                            | "unpack"
                            | "flatten"
                    )
                }) =>
        {
            ControlFlow::Break(())
        }
        _ => ControlFlow::Continue(()),
    })
    .is_break()
}

/// The tables read inside expression sub-queries of `select`: a scalar
/// sub-query in the projection, an `IN (SELECT …)` or `EXISTS (…)` in `WHERE`,
/// `HAVING`, `QUALIFY`, `GROUP BY` or a join condition, and a sub-query passed
/// as a function argument. A model that reads another only there still
/// depends on it, so these reads are dependencies like a derived table's.
///
/// Derived tables in `FROM` are not visited here: [`extract_tables`] already
/// returns their reads. Each sub-query is read with the enclosing CTE scope,
/// so a `WITH`-bound name it reads is not reported (#1892), and its own nested
/// sub-queries are reached by the same recursion.
fn expression_subquery_reads(select: &Select, ctes: &CteScope) -> NestedReads {
    let mut inner_queries = immediate_subqueries(&select.projection);
    inner_queries.extend(immediate_subqueries(&select.selection));
    inner_queries.extend(immediate_subqueries(&select.having));
    inner_queries.extend(immediate_subqueries(&select.qualify));
    inner_queries.extend(immediate_subqueries(&select.group_by));
    fn join_conditions(table: &TableWithJoins, out: &mut Vec<Query>) {
        if let TableFactor::NestedJoin {
            table_with_joins, ..
        } = &table.relation
        {
            join_conditions(table_with_joins, out);
        }
        for join in &table.joins {
            out.extend(immediate_subqueries(&join.join_operator));
            if let TableFactor::NestedJoin {
                table_with_joins, ..
            } = &join.relation
            {
                join_conditions(table_with_joins, out);
            }
        }
    }
    for table in &select.from {
        join_conditions(table, &mut inner_queries);
    }
    let mut found = NestedReads::default();
    for inner in &inner_queries {
        if let Ok(result) = extract_query_lineage(inner, ctes) {
            collect_nested(&result, &mut found);
        }
    }
    found
}

/// Queries directly nested in `node`, not counting queries nested in those.
fn immediate_subqueries<T: Visit>(node: &T) -> Vec<Query> {
    struct Collector {
        depth: usize,
        found: Vec<Query>,
    }
    impl Visitor for Collector {
        type Break = ();
        fn pre_visit_query(&mut self, query: &Query) -> ControlFlow<()> {
            if self.depth == 0 {
                self.found.push(query.clone());
            }
            self.depth += 1;
            ControlFlow::Continue(())
        }
        fn post_visit_query(&mut self, _query: &Query) -> ControlFlow<()> {
            self.depth -= 1;
            ControlFlow::Continue(())
        }
    }
    let mut collector = Collector {
        depth: 0,
        found: Vec::new(),
    };
    let _ = node.visit(&mut collector);
    collector.found
}

/// The names an enclosing query reads somewhere below its own `FROM`.
#[derive(Debug, Default)]
struct NestedReads {
    /// See [`LineageResult::nested_sources`].
    tables: Vec<String>,
    /// See [`LineageResult::unsure_sources`].
    unsure: Vec<String>,
}

impl NestedReads {
    /// Whether a table with the one-part name `name` is read.
    fn reads_table(&self, name: &str) -> bool {
        self.tables.iter().any(|table| same_name(table, name))
    }

    /// Record the read of a relation spelled `name`.
    fn push(&mut self, name: &str, binding: TableBinding) {
        match binding {
            TableBinding::Physical if name != "(subquery)" => self.tables.push(name.to_string()),
            TableBinding::Unsure => self.unsure.push(name.to_lowercase()),
            TableBinding::Physical | TableBinding::Cte => {}
        }
    }

    fn extend(&mut self, other: Self) {
        self.tables.extend(other.tables);
        self.unsure.extend(other.unsure);
    }
}

impl LineageResult {
    /// Add `reads` to the nested ones, each list sorted and without repeats.
    fn add_nested(&mut self, reads: NestedReads) {
        for (own, more) in [
            (&mut self.nested_sources, reads.tables),
            (&mut self.unsure_sources, reads.unsure),
        ] {
            own.extend(more);
            own.sort();
            own.dedup();
        }
    }
}

/// Fold one inner query's reads into a nested-source list.
///
/// Takes NAMES only. An inner query's `has_star` and `unresolved_projections`
/// describe the inner projection, and merging them into the outer result would
/// claim the outer model's own column set is unresolved when it is not.
fn collect_nested(inner: &LineageResult, out: &mut NestedReads) {
    for t in &inner.source_tables {
        out.push(&t.name, t.binding);
    }
    out.tables.extend(inner.nested_sources.iter().cloned());
    out.unsure.extend(inner.unsure_sources.iter().cloned());
}

fn extract_query_lineage(query: &Query, outer_ctes: &CteScope) -> Result<LineageResult, String> {
    let (nested_sources, ctes) = walk_cte_bodies(query, outer_ctes);
    let mut result = extract_set_expr_lineage(query.body.as_ref(), &ctes, nested_sources)?;
    if let Some(order_by) = &query.order_by {
        let mut found = NestedReads::default();
        for inner in immediate_subqueries(order_by) {
            if let Ok(inner) = extract_query_lineage(&inner, &ctes) {
                collect_nested(&inner, &mut found);
            }
        }
        result.add_nested(found);
    }
    if let SetExpr::Select(select) = query.body.as_ref() {
        let marked = has_shared_name(&result.source_tables).then(|| {
            let mut marked = (query.clone(), select.clone());
            mark_qualifiers(&mut marked.0.order_by, &result.source_tables, ctes.rules());
            mark_qualifiers(marked.1.as_mut(), &result.source_tables, ctes.rules());
            marked
        });
        let (ordered, traced) = marked
            .as_ref()
            .map_or((query, select.as_ref()), |(q, s)| (q, s.as_ref()));
        let edges = extract_order_limit(ordered, traced, &result.source_tables);
        for edge in edges {
            for edge in resolve_row_selection(edge, &result.source_tables) {
                if !result.row_selection.contains(&edge) {
                    result.row_selection.push(edge);
                }
            }
        }
    }
    Ok(result)
}

/// `ORDER BY` keys of a query that also cuts its rows (`LIMIT`, `OFFSET`, `FETCH`,
/// `TOP`, kind `order_limit`) or uses `DISTINCT ON (...)` (kind
/// `distinct_on`: the order picks the row kept per key). Without either, the
/// order only arranges rows, so no edge is made.
fn extract_order_limit(
    query: &Query,
    select: &Select,
    source_tables: &[TableReference],
) -> Vec<RowSelectionLineage> {
    let cuts = query.limit_clause.is_some() || query.fetch.is_some() || select.top.is_some();
    // `DISTINCT ON (...)` keeps the first row of each key group in `ORDER BY`
    // order, so the order keys also decide which row survives.
    let distinct_on = matches!(select.distinct, Some(Distinct::On(_)));
    let Some(order_by) = &query.order_by else {
        return Vec::new();
    };
    let OrderByKind::Expressions(keys) = &order_by.kind else {
        return Vec::new();
    };
    let mut kinds: Vec<RowSelectionKind> = Vec::new();
    if distinct_on {
        kinds.push(RowSelectionKind::DistinctOn);
    }
    if cuts {
        kinds.push(RowSelectionKind::OrderLimit);
    }
    if kinds.is_empty() {
        return Vec::new();
    }
    let alias_map = early_alias_map(source_tables);
    let projection = projection_exprs(&select.projection);
    let mut out: Vec<RowSelectionLineage> = Vec::new();
    for key in keys {
        for (qualifier, column) in refs_with_projection_substitution(&key.expr, &projection, true) {
            let source_table = resolve_ref_table(qualifier.as_deref(), &alias_map, source_tables);
            for kind in &kinds {
                let edge = RowSelectionLineage {
                    source_table: source_table.clone(),
                    source_column: column.clone(),
                    kind: *kind,
                    target_column: None,
                    physical: false,
                };
                if !out.contains(&edge) {
                    out.push(edge);
                }
            }
        }
    }
    out
}

/// Lineage of one query body, with `nested_sources` already gathered from the
/// enclosing query's `WITH` bodies.
///
/// A set operation (`UNION [ALL]`, `INTERSECT`, `EXCEPT`) takes its output
/// column names, and so its column entries, from the LEFT branch, as SQL
/// does. The right branch's relations are dependencies, not relations the
/// output projects from, so they land in `nested_sources` (never in
/// `source_tables`, which drives alias resolution and `SELECT *` expansion).
/// Column edges from the right branch are not recorded: lineage under-reports
/// there rather than refusing the whole model.
fn extract_set_expr_lineage(
    body: &SetExpr,
    ctes: &CteScope,
    mut nested: NestedReads,
) -> Result<LineageResult, String> {
    match body {
        SetExpr::Select(select) => {
            // A derived table's own reads come back alongside the relations.
            // The `(subquery)` entry stays in `source_tables` — alias
            // resolution and star expansion still need it — but it names no
            // object, so the names inside it are what a consumer depends on.
            let (source_tables, derived_reads) = extract_tables(&select.from, ctes);
            nested.extend(derived_reads);
            nested.extend(expression_subquery_reads(select, ctes));
            for t in source_tables
                .iter()
                .filter(|t| t.binding == TableBinding::Unsure)
            {
                nested.push(&t.name, t.binding);
            }
            let alias_map = early_alias_map(&source_tables);
            let marked = has_shared_name(&source_tables).then(|| {
                let mut marked = select.clone();
                mark_qualifiers(marked.as_mut(), &source_tables, ctes.rules());
                let projection = mark_projection(select, &source_tables, ctes.rules());
                (marked, projection)
            });
            let (traced, projection) = marked
                .as_ref()
                .map_or((select.as_ref(), &select.projection), |(s, p)| {
                    (s.as_ref(), p)
                });
            let (columns, has_star, unresolved_projections) =
                extract_select_columns(projection, &alias_map, &source_tables);
            let row_selection =
                extract_row_selection(traced, &alias_map, &source_tables, ctes.rules());

            let mut result = LineageResult {
                source_tables,
                columns,
                has_star,
                star_modifiers: StarModifiers {
                    as_spelled: ctes.rules() == NameRules::only(NameRule::AsSpelled),
                    ..StarModifiers::of_projection(&select.projection)
                },
                unresolved_projections,
                nested_sources: Vec::new(),
                unsure_sources: Vec::new(),
                row_selection,
                lineage_gaps: None,
                column_origins: Vec::new(),
                reads_listed_name: false,
            };
            result.add_nested(nested);
            resolve_through_ctes(&mut result);
            // A star that may not return every relation must not list what
            // is known of one only through its derived tables (#3208).
            if result.has_star && !star_returns_every_relation(body, &result.source_tables) {
                narrow_relations(&mut result.source_tables);
            }
            Ok(result)
        }
        SetExpr::Query(inner) => {
            let mut result = extract_query_lineage(inner, ctes)?;
            result.add_nested(nested);
            Ok(result)
        }
        SetExpr::SetOperation { left, right, .. } => {
            let mut result = extract_set_expr_lineage(left, ctes, nested)?;
            let mut found = NestedReads::default();
            // A right branch the extractor cannot read (`VALUES`, `TABLE t`)
            // contributes no reads rather than refusing the whole model: the
            // output columns come from the left branch either way.
            if let Ok(right) = extract_set_expr_lineage(right, ctes, NestedReads::default()) {
                collect_nested(&right, &mut found);
                result.row_selection.extend(right.row_selection);
            } else if let SetExpr::Table(table) = right.as_ref() {
                // `TABLE t` reads `t` (#2771). A one-part name a `WITH`
                // clause binds is the CTE, as for a `FROM` read.
                if let Some(name) = &table.table_name {
                    match &table.schema_name {
                        Some(schema) => {
                            found.push(&format!("{schema}.{name}"), TableBinding::Physical);
                        }
                        None => {
                            let name = name.to_string();
                            found.push(&name, binding_of(&name, ctes).0);
                        }
                    }
                }
            }
            result.add_nested(found);
            Ok(result)
        }
        _ => Err("unsupported query type for lineage".to_string()),
    }
}

/// The relations named in `from`, plus the table names read INSIDE any derived
/// table there (#1867). The two are returned separately because they answer
/// different questions: the first is what the query can select from, the second
/// is what it depends on.
fn extract_tables(from: &[TableWithJoins], ctes: &CteScope) -> (Vec<TableReference>, NestedReads) {
    let mut tables = Vec::new();
    let mut nested = NestedReads::default();

    for table_with_joins in from {
        extract_table_factor(&table_with_joins.relation, ctes, &mut tables, &mut nested);
        for join in &table_with_joins.joins {
            extract_table_factor(&join.relation, ctes, &mut tables, &mut nested);
        }
    }

    (tables, nested)
}

/// What the one-part or longer `name` reads, and the body when that is a
/// `WITH` name Rocky could resolve.
///
/// A CTE reference is always a single unqualified name, so a multi-part read
/// can never be one — checking the whole spelling is what keeps `v2.orders`
/// from being shadowed by a CTE `orders`.
fn binding_of(name: &str, ctes: &CteScope) -> (TableBinding, Option<Arc<CteBody>>) {
    match ctes.get(name) {
        WithRead::Cte(body) => (TableBinding::Cte, body.clone()),
        WithRead::NotACte => (TableBinding::Physical, None),
        // A CTE whichever it is, so never a table. Its columns are unknown,
        // so a star over it is unresolved.
        WithRead::SomeCte => {
            let body = CteBody {
                star_modifiers: StarModifiers {
                    unmodelled: true,
                    ..StarModifiers::default()
                },
                ..CteBody::default()
            };
            (TableBinding::Cte, Some(Arc::new(body)))
        }
        WithRead::Unsure => (TableBinding::Unsure, None),
    }
}

/// The read of the table or `WITH` name `name`, whose body, its columns
/// renamed by the list on `alias`, is `body`.
fn table_read(
    name: &str,
    alias: Option<&TableAlias>,
    binding: TableBinding,
    some_cte: bool,
    body: Option<Arc<CteBody>>,
) -> TableReference {
    let cte_columns = body
        .as_ref()
        .map(|body| {
            body.columns
                .iter()
                .flat_map(|(target, origins)| {
                    // One entry per origin: a column built from
                    // several columns has several (#2318).
                    let mut entries: Vec<ColumnLineage> = origins
                        .iter()
                        .enumerate()
                        .map(|(i, (table, column, transform))| ColumnLineage {
                            source_table: Some(table.clone()),
                            source_column: column.clone(),
                            target_column: target.clone(),
                            transform: transform.clone(),
                            physical: false,
                            extra_source: i > 0,
                        })
                        .collect();
                    if entries.is_empty() {
                        entries.push(ColumnLineage {
                            source_table: None,
                            source_column: target.clone(),
                            target_column: target.clone(),
                            transform: TransformKind::Direct,
                            physical: false,
                            extra_source: false,
                        });
                    }
                    entries
                })
                .collect()
        })
        .unwrap_or_default();
    let derived_sources = body
        .as_ref()
        .map(|body| body.star_sources.clone())
        .unwrap_or_default();
    let star_modifiers = body
        .as_ref()
        .map(|body| body.star_modifiers.clone())
        .unwrap_or_default();
    let derived_column_list = body
        .as_ref()
        .map(|body| body.star_list.clone())
        .unwrap_or_default();
    let derived_list_unplaced = body.as_ref().is_some_and(|body| body.list_unplaced);
    let derived_star_names = body
        .as_ref()
        .map(|body| body.star_names.clone())
        .unwrap_or_default();
    let column_list = match (binding, alias) {
        (TableBinding::Physical, Some(a)) => {
            a.columns.iter().map(|c| c.name.value.clone()).collect()
        }
        _ => Vec::new(),
    };
    TableReference {
        name: name.to_string(),
        column_list,
        alias: alias.map(|a| a.name.value.clone()),
        alias_quoted: alias.is_some_and(|a| a.name.quote_style.is_some()),
        binding,
        derived_columns: None,
        derived_sources,
        cte_columns,
        star_modifiers,
        some_cte,
        star_reads_with_name: body.as_ref().is_some_and(|b| b.star_reads_with_name),
        over_lists: body.as_ref().is_some_and(|b| b.over_lists),
        narrowed: None,
        body,
        derived_in_order: false,
        derived_star_names,
        derived_column_list,
        derived_list_unplaced,
    }
}

/// The read of the derived table `(subquery) AS alias`, whose lineage is
/// `inner` when it can be read.
///
/// The inner query is held as a `WITH` body would be, with the column list on
/// the alias applied (#3187, #3197). Its columns, sources and modifiers are
/// the derived table's own: a `WITH` name under the inner star gives the
/// columns of its body, and only the tables that body passes through (#3208).
fn derived_read(
    subquery: &Query,
    inner: Option<&LineageResult>,
    alias: &TableAlias,
) -> TableReference {
    let body = inner.map(|inner| CteBody::of_query(subquery, inner, &alias.columns, &[]));
    // The tables the inner query reads itself.
    let reads_itself = |source: &str| {
        inner.iter().flat_map(|q| &q.source_tables).any(|t| {
            t.name == source
                && t.name != "(subquery)"
                && (t.binding == TableBinding::Physical
                    || t.body.as_ref().is_some_and(|body| body.hides_table))
        })
    };
    let has_star = inner.is_some_and(|inner| inner.has_star);
    // `SELECT COLUMNS(*) FROM u` or `SELECT (a) FROM u`: no star and no known
    // column. Any column of `u` may be returned, so all are listed, unless a
    // column list names every output.
    let any_column = inner
        .filter(|inner| !has_star && inner.columns.is_empty())
        .filter(|inner| {
            positions(&subquery.body, inner).is_none_or(|slots| alias.columns.len() < slots.len())
        })
        .map(|inner| {
            CteBody::from_result(&LineageResult {
                has_star: true,
                ..inner.clone()
            })
        });
    let read = |narrow: bool| {
        let body = body
            .as_ref()
            .map(|body| if narrow { body.narrowed() } else { body });
        // One name per output, not one per source column of it.
        let derived_columns: Option<Vec<String>> = body
            .filter(|body| !(body.columns.is_empty() || narrow && has_star))
            .map(|body| body.columns.iter().map(|(name, _)| name.clone()).collect());
        // The tables an unresolved inner `SELECT *` reads, so a
        // model/source-graph-aware consumer can resolve the star
        // transitively. e.g. the importer's microbatch wrapper
        // `SELECT * FROM (SELECT * FROM up) AS _rocky_microbatch`.
        let star = any_column.as_ref().or(body);
        let mut derived_sources = star.map_or_else(Vec::new, |star| star.star_sources.clone());
        if narrow || any_column.is_some() {
            derived_sources.retain(|source| reads_itself(source));
        }
        // A column of a `WITH` name is listed, but a read of one that is not
        // listed must not be traced to a table (#3187). Nor must one that a
        // derived table left out here may give.
        let star_reads_with_name = inner.is_some_and(|inner| {
            has_star
                && inner.source_tables.iter().any(|t| {
                    t.star_reads_with_name
                        || (narrow && t.name == "(subquery)")
                        || (t.binding == TableBinding::Cte
                            && !t.body.as_ref().is_some_and(|body| body.hides_table))
                })
        });
        let keeps_list = derived_columns.is_none() || !derived_sources.is_empty();
        TableReference {
            name: "(subquery)".to_string(),
            alias: Some(alias.name.value.clone()),
            alias_quoted: alias.name.quote_style.is_some(),
            binding: TableBinding::Physical,
            derived_columns,
            derived_sources,
            cte_columns: Vec::new(),
            // The inner star's `EXCEPT` / `REPLACE` travel with its sources,
            // so the consumer that expands them drops and retypes the same
            // columns (#2618).
            star_modifiers: star
                .map_or_else(StarModifiers::default, |star| star.star_modifiers.clone()),
            some_cte: false,
            star_reads_with_name,
            column_list: Vec::new(),
            derived_column_list: body
                .filter(|_| keeps_list)
                .map(|body| body.star_list.clone())
                .unwrap_or_default(),
            derived_list_unplaced: body.is_some_and(|body| body.list_unplaced),
            body: None,
            over_lists: any_column.is_some() || body.is_some_and(|body| body.over_lists),
            narrowed: None,
            derived_in_order: body.is_some_and(|body| body.in_order),
            derived_star_names: Vec::new(),
        }
    };
    if body.as_ref().is_some_and(|body| body.over_lists) {
        return TableReference {
            over_lists: true,
            ..read(true)
        };
    }
    TableReference {
        narrowed: Some(Box::new(read(true))),
        ..read(false)
    }
}

fn extract_table_factor(
    factor: &TableFactor,
    ctes: &CteScope,
    tables: &mut Vec<TableReference>,
    nested: &mut NestedReads,
) {
    match factor {
        TableFactor::Table { name, alias, .. } => {
            let name = name.to_string();
            let (binding, body) = binding_of(&name, ctes);
            let some_cte = matches!(ctes.get(&name), WithRead::SomeCte);
            let mut columns = alias.as_ref().map_or(&[][..], |a| a.columns.as_slice());
            let mut body = body;
            if let Some(relisted) = body.as_ref().and_then(|body| body.relisted(columns)) {
                body = Some(Arc::new(relisted));
                columns = &[];
            }
            let read = |body: Option<Arc<CteBody>>| {
                table_read(&name, alias.as_ref(), binding, some_cte, body)
            };
            let narrowed = body
                .as_ref()
                .and_then(|body| body.narrowed_under(columns))
                .map(|body| Box::new(read(Some(Arc::new(body)))));
            let body = body.map(|body| body.renamed(columns).map_or(body, Arc::new));
            tables.push(TableReference {
                narrowed,
                ..read(body)
            });
        }
        TableFactor::Derived {
            subquery,
            alias: Some(a),
            ..
        } => {
            // Resolve the subquery's output columns so that an outer
            // `SELECT *` over this derived table can expand to them. We can
            // only do this when the inner query enumerates its columns — an
            // inner `SELECT *` (or a nested derived table that doesn't expand)
            // leaves `has_star = true` with no individual columns, in which
            // case we fall back to `None`.
            let inner = extract_query_lineage(subquery, ctes).ok();
            // The inner query's own reads are this model's dependencies. Taken
            // as NAMES only — the inner `has_star` describes the inner
            // projection, not the outer model's column set (#1867).
            if let Some(inner) = inner.as_ref() {
                collect_nested(inner, nested);
            }
            tables.push(derived_read(subquery, inner.as_ref(), a));
        }
        // A derived table with no alias, `FROM (SELECT … FROM t)`, which
        // DuckDB accepts. The outer query cannot name its columns, so it adds
        // no relation; its reads are still this model's dependencies (#2771).
        TableFactor::Derived {
            subquery,
            alias: None,
            ..
        } => {
            if let Ok(inner) = extract_query_lineage(subquery, ctes) {
                collect_nested(&inner, nested);
            }
        }
        // A parenthesised join, `FROM (a JOIN b ON …) JOIN c`. Its relations
        // are dependencies, recorded by name only: they are not added to
        // `tables`, so alias resolution and star expansion are unchanged.
        TableFactor::NestedJoin {
            table_with_joins, ..
        } => {
            let (inner, inner_nested) =
                extract_tables(std::slice::from_ref(table_with_joins.as_ref()), ctes);
            for t in &inner {
                nested.push(&t.name, t.binding);
            }
            nested.extend(inner_nested);
        }
        _ => {}
    }
}

/// The map a column qualifier goes through while one `SELECT`'s columns are
/// read. With one relation it is the alias map. With several it is empty: the
/// qualifier keeps its alias until [`resolve_through_ctes`], which still
/// needs it. Rewritten to the name here, `o` (an aliased `orders`) would look
/// like a qualifier `orders`, which may name a `WITH` name in the same `FROM`
/// (#2696). [`renamed_qualifier`] makes the rewrite there.
fn early_alias_map(tables: &[TableReference]) -> HashMap<String, String> {
    if tables.len() > 1 {
        HashMap::new()
    } else {
        build_alias_map(tables)
    }
}

/// A qualifier that [`early_alias_map`] kept as an alias, rewritten to its
/// relation's name, as the alias map would have done.
fn renamed_qualifier(table: String, source_tables: &[TableReference]) -> String {
    if let Some(relation) = marked_relation(&table, source_tables) {
        return relation.name.clone();
    }
    if source_tables.len() <= 1 {
        return table;
    }
    build_alias_map(source_tables)
        .remove(&table)
        .unwrap_or(table)
}

fn build_alias_map(tables: &[TableReference]) -> HashMap<String, String> {
    let mut map = HashMap::new();
    for t in tables {
        if let Some(alias) = &t.alias {
            map.insert(alias.to_lowercase(), t.name.clone());
        }
    }
    map
}

/// A model output column with no column-level lineage to any source — an
/// aliased `COUNT(*)`, a literal, a computed expression. It belongs in the
/// model's column set but has no upstream edge.
fn source_less_column(target: &str) -> ColumnLineage {
    ColumnLineage {
        source_table: None,
        source_column: String::new(),
        target_column: target.to_string(),
        transform: TransformKind::Expression,
        physical: false,
        extra_source: false,
    }
}

/// Returns `(columns, has_star, unresolved_projections)` — see
/// [`LineageResult::unresolved_projections`] for what the third element means
/// and why `columns` alone cannot answer "is this the model's whole output?".
fn extract_select_columns(
    projection: &[SelectItem],
    alias_map: &HashMap<String, String>,
    source_tables: &[TableReference],
) -> (Vec<ColumnLineage>, bool, usize) {
    let mut columns = Vec::new();
    let mut has_star = false;
    let mut unresolved_projections = 0usize;

    for item in projection {
        match item {
            SelectItem::Wildcard(_) => {
                has_star = true;
            }
            SelectItem::QualifiedWildcard(_, _) => {
                has_star = true;
            }
            SelectItem::UnnamedExpr(expr) => {
                // An unnamed item has a predictable output name only when it is
                // a bare (optionally table-qualified) identifier: `SELECT a` and
                // `SELECT t.a` both output a column named `a`. Everything else —
                // `SELECT (a)`, `SELECT a + b`, `SELECT UPPER(a)`, `SELECT 1` —
                // is named by the warehouse's own rules, which Rocky does not
                // model. Count those as unresolved even when `extract_expr_lineage`
                // succeeds: the entry it produces is named after the *traced
                // source* column, which is the right answer for lineage and the
                // wrong one for the output schema.
                if !matches!(expr, Expr::Identifier(_) | Expr::CompoundIdentifier(_)) {
                    unresolved_projections += 1;
                }
                columns.extend(unnamed_entry(expr, alias_map, source_tables));
            }
            SelectItem::ExprWithAlias { expr, alias } => {
                let sources = extract_expr_lineage(expr, alias_map, source_tables);
                if sources.is_empty() {
                    // A named projection with no upstream column — `COUNT(*)`
                    // or a literal — is still a real output column. Emit a
                    // source-less entry so it's not dropped from the model's
                    // schema (the column set drives `rocky profile` / the
                    // Inspector Columns tab and the typed schema); it simply
                    // has no column-level lineage edge.
                    columns.push(source_less_column(&alias.value));
                }
                // One entry per source column: an output built from several
                // columns has several value-lineage edges with one target.
                for (i, mut lineage) in sources.into_iter().enumerate() {
                    lineage.target_column = alias.value.clone();
                    lineage.extra_source = i > 0;
                    columns.push(lineage);
                }
            }
            // Spark SQL `SELECT expr AS (a, b, c)` — multi-alias binding.
            // Emit one lineage entry per alias and source, cloning the upstream lineage.
            SelectItem::ExprWithAliases { expr, aliases } => {
                let sources = extract_expr_lineage(expr, alias_map, source_tables);
                for alias in aliases {
                    if sources.is_empty() {
                        columns.push(source_less_column(&alias.value));
                    }
                    for (i, base) in sources.iter().enumerate() {
                        let mut lineage = base.clone();
                        lineage.target_column = alias.value.clone();
                        lineage.extra_source = i > 0;
                        columns.push(lineage);
                    }
                }
            }
        }
    }

    (columns, has_star, unresolved_projections)
}

/// The column entry an unnamed projection item adds, if any: a bare column, a
/// cast or a one-column function call. It is pushed even though the output name
/// is not authoritative: the entry is named after the traced source column,
/// which is right for impact analysis.
///
/// An expression over several columns (`SELECT a + b`) has no single name to
/// give them, so it adds no entry: naming each one after its source would
/// invent output columns. A parenthesised item is not traced either: it stays
/// as it was before #2318 (unresolved, no entry), so a model's column set does
/// not change under it. An `Expression` edge (`amount * 100`) is skipped too:
/// the source column's name is not the output's.
fn unnamed_entry(
    expr: &Expr,
    alias_map: &HashMap<String, String>,
    source_tables: &[TableReference],
) -> Option<ColumnLineage> {
    if matches!(expr, Expr::Nested(_)) {
        return None;
    }
    match extract_expr_lineage(expr, alias_map, source_tables).as_slice() {
        [lineage] if lineage.transform != TransformKind::Expression => Some(lineage.clone()),
        _ => None,
    }
}

/// The value sources of one expression: an edge for every column it reads,
/// outside nested queries (#2318).
///
/// Edge kinds, outermost wins:
/// - a bare column (optionally parenthesised) is `Direct`;
/// - `CAST` / `TRY_CAST` compose with the inner edge ([`compose_cast_transform`]);
/// - a function over exactly one column is `Aggregation(name)`, composed with
///   what the argument did ([`compose_function_transform`]);
/// - everything else (a binary or unary operator, `CASE`, `BETWEEN`, `IN`, a
///   function over several columns) is `Expression`, one edge per column.
///
/// The fallback reads columns through [`ColumnRefCollector`], the same visitor
/// the row-selection code uses. That visitor covers every `Expr` variant, so
/// a new operator cannot be skipped the way a hand-written match skipped
/// `BinaryOp`.
fn extract_expr_lineage(
    expr: &Expr,
    alias_map: &HashMap<String, String>,
    source_tables: &[TableReference],
) -> Vec<ColumnLineage> {
    match expr {
        Expr::Identifier(_) | Expr::CompoundIdentifier(_) => column_refs(expr)
            .into_iter()
            .take(1)
            .map(|(qualifier, column)| {
                column_lineage(
                    qualifier,
                    column,
                    TransformKind::Direct,
                    alias_map,
                    source_tables,
                )
            })
            .collect(),
        Expr::Nested(inner) => extract_expr_lineage(inner, alias_map, source_tables),
        Expr::Cast { expr, kind, .. } => {
            let mut sources = extract_expr_lineage(expr, alias_map, source_tables);
            for lineage in &mut sources {
                lineage.transform = compose_cast_transform(kind, &lineage.transform);
            }
            sources
        }
        Expr::Function(func) => {
            let func_name = func.name.to_string().to_uppercase();
            let mut sources = Vec::new();
            if let FunctionArguments::List(arg_list) = &func.args {
                for arg in &arg_list.args {
                    let (FunctionArg::Unnamed(FunctionArgExpr::Expr(inner_expr))
                    | FunctionArg::Named {
                        arg: FunctionArgExpr::Expr(inner_expr),
                        ..
                    }
                    | FunctionArg::ExprNamed {
                        arg: FunctionArgExpr::Expr(inner_expr),
                        ..
                    }) = arg
                    else {
                        continue;
                    };
                    sources.extend(extract_expr_lineage(inner_expr, alias_map, source_tables));
                }
            }
            let mut sources = dedup_sources(sources, source_tables);
            // DuckDB's `max(x, n)` / `min(x, n)` is a top-n aggregate that
            // returns a list: not an aggregate of `x`'s type.
            let top_n = matches!(func_name.as_str(), "MIN" | "MAX")
                && !matches!(&func.args, FunctionArguments::List(list) if list.args.len() == 1);
            match sources.as_mut_slice() {
                [only] if top_n => only.transform = TransformKind::Expression,
                [only] => only.transform = compose_function_transform(&func_name, &only.transform),
                many => {
                    for lineage in many {
                        lineage.transform = compose_multi_source_function(&func_name);
                    }
                }
            }
            sources
        }
        _ => dedup_sources(
            column_refs(expr)
                .into_iter()
                .map(|(qualifier, column)| {
                    column_lineage(
                        qualifier,
                        column,
                        TransformKind::Expression,
                        alias_map,
                        source_tables,
                    )
                })
                .collect(),
            source_tables,
        ),
    }
}

/// One value-lineage edge for a column reference, resolving its qualifier
/// through `alias_map`. An unqualified column resolves to the only source
/// table, and to none when several are in scope.
fn column_lineage(
    qualifier: Option<String>,
    column: String,
    transform: TransformKind,
    alias_map: &HashMap<String, String>,
    source_tables: &[TableReference],
) -> ColumnLineage {
    let source_table = match qualifier {
        Some(table) => Some(alias_map.get(&table).cloned().unwrap_or(table)),
        None if source_tables.len() == 1 => Some(
            source_tables[0]
                .alias
                .clone()
                .unwrap_or(source_tables[0].name.clone()),
        ),
        None => None,
    };
    ColumnLineage {
        source_table,
        source_column: column.clone(),
        target_column: column,
        transform,
        physical: false,
        extra_source: false,
    }
}

/// Drops repeated reads of one column (`x * x`), keeping the first.
///
/// With several relations a qualifier is still an alias here
/// ([`early_alias_map`]). Two reads are the same column when their qualifiers
/// name relations of one name and one binding: in `orders o1 JOIN orders o2`,
/// `o1.amount` and `o2.amount` are one read of `orders.amount`, as they were
/// before the qualifier kept its alias. The binding keeps a `WITH` name apart
/// from a table of the same name (#2696).
fn dedup_sources(
    sources: Vec<ColumnLineage>,
    source_tables: &[TableReference],
) -> Vec<ColumnLineage> {
    let mut seen = HashSet::new();
    sources
        .into_iter()
        .filter(|s| {
            let table = s
                .source_table
                .as_deref()
                .map(|q| dedup_relation_key(q, source_tables));
            seen.insert((table, s.source_column.to_lowercase()))
        })
        .collect()
}

/// The relation a column qualifier names, for [`dedup_sources`]: its name and
/// binding when one relation matches, else the qualifier as written.
fn dedup_relation_key(
    qualifier: &str,
    source_tables: &[TableReference],
) -> (String, Option<TableBinding>) {
    if source_tables.len() > 1 {
        let by_alias = marked_relation(qualifier, source_tables).or_else(|| {
            source_tables.iter().find(|t| {
                t.alias
                    .as_deref()
                    .is_some_and(|a| a.eq_ignore_ascii_case(qualifier))
            })
        });
        let relation = by_alias.or_else(|| {
            let mut named = source_tables
                .iter()
                .filter(|t| t.alias.is_none() && t.may_be_named(qualifier));
            match (named.next(), named.next()) {
                (Some(only), None) => Some(only),
                _ => None,
            }
        });
        if let Some(t) = relation {
            return (t.name.to_lowercase(), Some(t.binding));
        }
    }
    (qualifier.to_string(), None)
}

/// The edge kind of a cast over an edge of kind `inner`.
fn compose_cast_transform(kind: &CastKind, inner: &TransformKind) -> TransformKind {
    // A fallible cast (`TRY_CAST` / `SAFE_CAST`) yields NULL on a failed
    // conversion, so its output is nullable even over a non-null input.
    // Track it distinctly so typecheck doesn't carry the input's
    // non-null bit through (#1148).
    //
    // The outer cast composes with the inner edge kind; it never
    // overwrites what the inner expression did (#2295).
    match (kind, inner) {
        // Fallible outer cast: nullable output regardless of the inner.
        (CastKind::TryCast | CastKind::SafeCast, _) => TransformKind::TryCast,
        // Infallible outer cast: fallibility is sticky; an inner edge
        // already classified `TryCast` (e.g.
        // `CAST(TRY_CAST(x AS INT) AS BIGINT)`) still returns NULL when
        // the inner conversion fails, so the output stays nullable.
        (CastKind::Cast | CastKind::DoubleColon, TransformKind::TryCast) => TransformKind::TryCast,
        // An infallible cast over a bare column, or over a cast chain
        // with no fallible link, keeps the column's nullability. That
        // is what `Cast` promises. The outer cast's target type is
        // recovered in typecheck Step 2.
        (CastKind::Cast | CastKind::DoubleColon, TransformKind::Direct | TransformKind::Cast) => {
            TransformKind::Cast
        }
        // An infallible cast over a computed value (`CAST(MAX(x) AS
        // BIGINT)`, `CAST(NULLIF(x, 0) AS INT)`, `CAST(a * b AS INT)`) can be
        // NULL when the column is not. It takes the inner expression's
        // nullability, which the edge cannot carry, so it is a general
        // expression.
        (
            CastKind::Cast | CastKind::DoubleColon,
            TransformKind::Aggregation(_) | TransformKind::Expression,
        ) => TransformKind::Expression,
    }
}

/// The edge kind of each column of a call to `func_name` over several columns.
/// The result has no single input column's type, so it is an `Expression`;
/// `COUNT` is the exception, a non-null integer whatever it counts.
fn compose_multi_source_function(func_name: &str) -> TransformKind {
    if func_name == "COUNT" {
        TransformKind::Aggregation(func_name.to_string())
    } else {
        TransformKind::Expression
    }
}

/// The edge kind of a call to `func_name` whose traced argument has edge kind
/// `inner`.
///
/// `Aggregation(f)` means "`f` applied directly to a bare column": typecheck
/// derives the result type from that column's type. A call over a computed
/// argument — `MAX(LENGTH(n))`, `SUM(CAST(y AS DOUBLE))` — does not have the
/// column's type, so it is a general `Expression` (#2295). `COUNT` is the
/// exception: it is a non-null integer whatever its argument is.
fn compose_function_transform(func_name: &str, inner: &TransformKind) -> TransformKind {
    match inner {
        TransformKind::Direct => TransformKind::Aggregation(func_name.to_string()),
        TransformKind::Cast
        | TransformKind::TryCast
        | TransformKind::Aggregation(_)
        | TransformKind::Expression => {
            if func_name == "COUNT" {
                TransformKind::Aggregation(func_name.to_string())
            } else {
                TransformKind::Expression
            }
        }
    }
}

// ---------------------------------------------------------------------------
// Row-selection lineage
// ---------------------------------------------------------------------------

/// A column reference found in an expression: `(qualifier, column)`, where the
/// qualifier is lower-cased.
type ColumnRef = (Option<String>, String);

/// Collects column references from an expression tree without descending into
/// nested queries. A subquery's columns resolve against its own `FROM`, so
/// attributing them to the outer query would invent edges.
#[derive(Default)]
struct ColumnRefCollector {
    query_depth: usize,
    /// Collect references inside nested queries too.
    include_nested: bool,
    refs: Vec<ColumnRef>,
}

impl Visitor for ColumnRefCollector {
    type Break = ();

    fn pre_visit_query(&mut self, _query: &Query) -> ControlFlow<Self::Break> {
        self.query_depth += 1;
        ControlFlow::Continue(())
    }

    fn post_visit_query(&mut self, _query: &Query) -> ControlFlow<Self::Break> {
        self.query_depth -= 1;
        ControlFlow::Continue(())
    }

    fn pre_visit_expr(&mut self, expr: &Expr) -> ControlFlow<Self::Break> {
        if self.query_depth == 0 || self.include_nested {
            match expr {
                Expr::Identifier(ident) => self.refs.push((None, ident.value.clone())),
                Expr::CompoundIdentifier(parts) if parts.len() >= 2 => self.refs.push((
                    Some(parts[parts.len() - 2].value.to_lowercase()),
                    parts[parts.len() - 1].value.clone(),
                )),
                _ => {}
            }
        }
        ControlFlow::Continue(())
    }
}

/// Every column reference in `node`, outside nested queries.
fn column_refs<V: Visit>(node: &V) -> Vec<ColumnRef> {
    let mut collector = ColumnRefCollector::default();
    let _ = node.visit(&mut collector);
    collector.refs
}

/// One column reference anywhere in a statement, as written.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ColumnReference {
    /// The table qualifier (`t` in `t.col`), lower-cased. `None` when the
    /// column is unqualified.
    pub qualifier: Option<String>,
    /// The column name as written.
    pub column: String,
}

/// Every column reference in `sql`, **including** references inside
/// subqueries, `WITH` bodies and derived tables. No scope resolution is done:
/// this answers "does the SQL mention this column name anywhere", which is
/// the conservative question an impact check needs when lineage could not
/// attribute a reference. Aliases (`expr AS name`) are not references.
pub fn all_column_references(
    sql: &str,
    dialect: ParseDialect,
) -> Result<Vec<ColumnReference>, String> {
    let statements = dialect.parse(sql).map_err(|e| e.to_string())?;
    let mut out = Vec::new();
    for stmt in &statements {
        let mut collector = ColumnRefCollector {
            include_nested: true,
            ..Default::default()
        };
        let _ = stmt.visit(&mut collector);
        out.extend(
            collector
                .refs
                .into_iter()
                .map(|(qualifier, column)| ColumnReference { qualifier, column }),
        );
    }
    Ok(out)
}

/// Collects the window specs of window-function calls, outside nested queries.
#[derive(Default)]
struct WindowCollector {
    query_depth: usize,
    windows: Vec<WindowType>,
}

impl Visitor for WindowCollector {
    type Break = ();

    fn pre_visit_query(&mut self, _query: &Query) -> ControlFlow<Self::Break> {
        self.query_depth += 1;
        ControlFlow::Continue(())
    }

    fn post_visit_query(&mut self, _query: &Query) -> ControlFlow<Self::Break> {
        self.query_depth -= 1;
        ControlFlow::Continue(())
    }

    fn pre_visit_expr(&mut self, expr: &Expr) -> ControlFlow<Self::Break> {
        if self.query_depth == 0
            && let Expr::Function(func) = expr
            && let Some(over) = &func.over
        {
            self.windows.push(over.clone());
        }
        ControlFlow::Continue(())
    }
}

/// Resolve a window reference to its inline spec. A `WINDOW w AS (…)` name is
/// followed one level; a chain of named references is not resolved.
fn resolve_window<'a>(
    window: &'a WindowType,
    named: &'a [NamedWindowDefinition],
) -> Option<&'a WindowSpec> {
    match window {
        WindowType::WindowSpec(spec) => Some(spec),
        WindowType::NamedWindow(name) => named.iter().find_map(|def| {
            if def.0.value.eq_ignore_ascii_case(&name.value)
                && let NamedWindowExpr::WindowSpec(spec) = &def.1
            {
                Some(spec)
            } else {
                None
            }
        }),
    }
}

/// The output name and expression of each projection item that has one.
fn projection_exprs(projection: &[SelectItem]) -> Vec<(Option<String>, &Expr)> {
    projection
        .iter()
        .filter_map(|item| match item {
            SelectItem::UnnamedExpr(expr) => {
                let name = match expr {
                    Expr::Identifier(ident) => Some(ident.value.clone()),
                    Expr::CompoundIdentifier(parts) => parts.last().map(|p| p.value.clone()),
                    _ => None,
                };
                Some((name, expr))
            }
            SelectItem::ExprWithAlias { expr, alias } => Some((Some(alias.value.clone()), expr)),
            _ => None,
        })
        .collect()
}

/// Column references of a `GROUP BY` / `HAVING` / `QUALIFY` expression, with
/// projection aliases and ordinals substituted by the projected expression.
///
/// DuckDB, Snowflake and Databricks accept `GROUP BY 1` and `GROUP BY alias`.
/// Recording `alias` as a source column would point at a column that does not
/// exist upstream, so an unqualified name matching a renaming projection alias
/// is replaced by the references of the aliased expression.
fn refs_with_projection_substitution(
    expr: &Expr,
    projection: &[(Option<String>, &Expr)],
    allow_ordinal: bool,
) -> Vec<ColumnRef> {
    if allow_ordinal
        && let Expr::Value(v) = expr
        && let Value::Number(n, _) = &v.value
        && let Ok(idx) = n.parse::<usize>()
        && idx >= 1
        && let Some((_, projected)) = projection.get(idx - 1)
    {
        return column_refs(*projected);
    }
    let mut out = Vec::new();
    for (qualifier, column) in column_refs(expr) {
        if qualifier.is_none()
            && let Some((_, projected)) = projection.iter().find(|(name, projected)| {
                name.as_deref()
                    .is_some_and(|n| n.eq_ignore_ascii_case(&column))
                    // A plain `SELECT col` projects the column under its own
                    // name; substituting it would be a no-op.
                    && !matches!(projected, Expr::Identifier(i) if i.value.eq_ignore_ascii_case(&column))
            })
        {
            out.extend(column_refs(*projected));
            continue;
        }
        out.push((qualifier, column));
    }
    out
}

/// The name a `FROM`/`JOIN` relation is known by (alias first), or `None` for
/// relations that name no columns (`UNNEST`, table functions, …).
fn relation_name(factor: &TableFactor) -> Option<String> {
    match factor {
        TableFactor::Table { name, alias, .. } => Some(
            alias
                .as_ref()
                .map_or_else(|| name.to_string(), |a| a.name.value.clone()),
        ),
        TableFactor::Derived { alias: Some(a), .. } => Some(a.name.value.clone()),
        _ => None,
    }
}

/// [`relation_name`] as the identifier written: the alias, else the last
/// part of the table's name.
fn relation_ident(factor: &TableFactor) -> Option<Ident> {
    match factor {
        TableFactor::Table { name, alias, .. } => alias
            .as_ref()
            .map(|a| a.name.clone())
            .or_else(|| name.0.last().and_then(|part| part.as_ident()).cloned()),
        TableFactor::Derived { alias: Some(a), .. } => Some(a.name.clone()),
        _ => None,
    }
}

/// The constraint and optional ASOF match condition of a join operator.
fn join_parts(op: &JoinOperator) -> (Option<&JoinConstraint>, Option<&Expr>) {
    match op {
        JoinOperator::Join(c)
        | JoinOperator::Inner(c)
        | JoinOperator::Left(c)
        | JoinOperator::LeftOuter(c)
        | JoinOperator::Right(c)
        | JoinOperator::RightOuter(c)
        | JoinOperator::FullOuter(c)
        | JoinOperator::CrossJoin(c)
        | JoinOperator::Semi(c)
        | JoinOperator::LeftSemi(c)
        | JoinOperator::RightSemi(c)
        | JoinOperator::Anti(c)
        | JoinOperator::LeftAnti(c)
        | JoinOperator::RightAnti(c)
        | JoinOperator::StraightJoin(c) => (Some(c), None),
        JoinOperator::AsOf {
            match_condition,
            constraint,
        } => (Some(constraint), Some(match_condition)),
        JoinOperator::CrossApply
        | JoinOperator::OuterApply
        | JoinOperator::ArrayJoin
        | JoinOperator::LeftArrayJoin
        | JoinOperator::InnerArrayJoin => (None, None),
    }
}

/// Resolve a column reference's table the same way value lineage does: a
/// qualifier goes through the alias map; an unqualified name binds to the only
/// relation when there is exactly one, and stays unknown otherwise.
fn resolve_ref_table(
    qualifier: Option<&str>,
    alias_map: &HashMap<String, String>,
    source_tables: &[TableReference],
) -> Option<String> {
    match qualifier {
        Some(q) => Some(alias_map.get(q).cloned().unwrap_or_else(|| q.to_string())),
        None if source_tables.len() == 1 => Some(
            source_tables[0]
                .alias
                .clone()
                .unwrap_or_else(|| source_tables[0].name.clone()),
        ),
        None => None,
    }
}

/// Row-selection edges of one `SELECT`. See [`RowSelectionLineage`].
fn extract_row_selection(
    select: &Select,
    alias_map: &HashMap<String, String>,
    source_tables: &[TableReference],
    rules: NameRules,
) -> Vec<RowSelectionLineage> {
    let mut out: Vec<RowSelectionLineage> = Vec::new();
    let mut push = |refs: Vec<ColumnRef>, kind: RowSelectionKind, target: Option<&str>| {
        for (qualifier, column) in refs {
            let edge = RowSelectionLineage {
                source_table: resolve_ref_table(qualifier.as_deref(), alias_map, source_tables),
                source_column: column,
                kind,
                target_column: target.map(str::to_string),
                physical: false,
            };
            if !out.contains(&edge) {
                out.push(edge);
            }
        }
    };

    // JOIN keys.
    for twj in &select.from {
        // The name a `USING` column is read from on each side, marked like a
        // written qualifier when another relation shares it.
        let side_of = |factor: &TableFactor| {
            let exact = relation_ident(factor)
                .and_then(|ident| exact_relation(&ident, source_tables, rules));
            match exact {
                Some(index) => Some(format!("{MARK}{index}")),
                None => relation_name(factor),
            }
        };
        let mut preceding: Vec<Option<String>> = vec![side_of(&twj.relation)];
        for join in &twj.joins {
            let right = side_of(&join.relation);
            let (constraint, match_condition) = join_parts(&join.join_operator);
            if let Some(cond) = match_condition {
                push(column_refs(cond), RowSelectionKind::JoinKey, None);
            }
            match constraint {
                Some(JoinConstraint::On(expr)) => {
                    push(column_refs(expr), RowSelectionKind::JoinKey, None);
                }
                Some(JoinConstraint::Using(names) | JoinConstraint::UsingAlias(names, _)) => {
                    // `USING (k)` reads `k` from the right relation and from
                    // the left side. The left side is unambiguous only when a
                    // single relation precedes this join.
                    let left = match preceding.as_slice() {
                        [Some(only)] => Some(only.clone()),
                        _ => None,
                    };
                    for name in names {
                        let Some(column) = name.0.last().and_then(|p| p.as_ident()) else {
                            continue;
                        };
                        for side in [right.as_ref(), left.as_ref()].into_iter().flatten() {
                            push(
                                vec![(Some(side.to_lowercase()), column.value.clone())],
                                RowSelectionKind::JoinKey,
                                None,
                            );
                        }
                    }
                }
                Some(JoinConstraint::Natural | JoinConstraint::None) | None => {}
            }
            preceding.push(right);
        }
    }

    // DISTINCT ON (...) keys.
    if let Some(Distinct::On(keys)) = &select.distinct {
        let projection = projection_exprs(&select.projection);
        for key in keys {
            push(
                refs_with_projection_substitution(key, &projection, true),
                RowSelectionKind::DistinctOn,
                None,
            );
        }
    }

    // WHERE / PREWHERE.
    for expr in [&select.prewhere, &select.selection].into_iter().flatten() {
        push(column_refs(expr), RowSelectionKind::Filter, None);
    }

    let projection = projection_exprs(&select.projection);

    // GROUP BY (ordinals and projection aliases resolve to the projected
    // expression). `GROUP BY ALL` is not resolved.
    if let GroupByExpr::Expressions(exprs, _) = &select.group_by {
        for expr in exprs {
            push(
                refs_with_projection_substitution(expr, &projection, true),
                RowSelectionKind::GroupBy,
                None,
            );
        }
    }
    if let Some(expr) = &select.having {
        push(
            refs_with_projection_substitution(expr, &projection, false),
            RowSelectionKind::Having,
            None,
        );
    }
    if let Some(expr) = &select.qualify {
        push(
            refs_with_projection_substitution(expr, &projection, false),
            RowSelectionKind::Qualify,
            None,
        );
    }

    // Window keys, attributed to the output column the window feeds.
    for (name, expr) in &projection {
        let Some(name) = name.as_deref() else {
            continue;
        };
        let mut collector = WindowCollector::default();
        let _ = expr.visit(&mut collector);
        for window in &collector.windows {
            let Some(spec) = resolve_window(window, &select.named_window) else {
                continue;
            };
            for key in &spec.partition_by {
                push(
                    column_refs(key),
                    RowSelectionKind::WindowPartition,
                    Some(name),
                );
            }
            for key in &spec.order_by {
                push(
                    column_refs(&key.expr),
                    RowSelectionKind::WindowOrder,
                    Some(name),
                );
            }
        }
    }

    out
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Each output column of `sql` as `(name, source table, source column)`,
    /// with the columns a star takes from a derived table or `WITH` name.
    fn read_columns(sql: &str) -> Vec<(String, Option<String>, String)> {
        let result = extract_lineage(sql).expect(sql);
        let columns = result.columns.iter().map(|c| {
            (
                c.target_column.clone(),
                c.source_table.clone(),
                c.source_column.clone(),
            )
        });
        let starred = result
            .source_tables
            .iter()
            .filter(|_| result.has_star)
            .flat_map(|t| &t.cte_columns)
            .map(|c| {
                (
                    c.target_column.clone(),
                    c.source_table.clone(),
                    c.source_column.clone(),
                )
            });
        columns.chain(starred).collect()
    }

    fn edge(name: &str, table: &str, column: &str) -> (String, Option<String>, String) {
        (name.into(), Some(table.into()), column.into())
    }

    /// #3187: a `WITH` column list and a table alias list rename by position.
    #[test]
    fn test_column_list_renames_with_body_columns() {
        for sql in [
            "WITH i(z) AS (SELECT p FROM u), x AS (SELECT * FROM i) SELECT * FROM x",
            "WITH x AS (WITH i(z) AS (SELECT p FROM u) SELECT * FROM i) SELECT * FROM x",
            "WITH i AS (SELECT p FROM u) SELECT * FROM i AS k(z)",
            "WITH i AS (SELECT p FROM u), x AS (SELECT * FROM i AS k(z)) SELECT * FROM x",
            "WITH i(z) AS (SELECT p FROM u) SELECT z FROM i",
            "WITH i AS (SELECT p FROM u) SELECT k.z FROM i AS k(z)",
        ] {
            assert_eq!(read_columns(sql), [edge("z", "u", "p")], "{sql}");
        }
        // A shorter list leaves the other names.
        assert_eq!(
            read_columns("WITH i(z) AS (SELECT p, q FROM u) SELECT * FROM i"),
            [edge("z", "u", "p"), edge("q", "u", "q")]
        );
    }

    /// Where the positions are unknown, the listed names are added and no body
    /// name is dropped.
    #[test]
    fn test_column_list_over_unknown_positions_adds_the_listed_names() {
        let names = |sql: &str| -> Vec<String> {
            read_columns(sql)
                .into_iter()
                .map(|(name, ..)| name)
                .collect()
        };
        let sql = "WITH i(z) AS (SELECT COLUMNS(['p']) AS x, q FROM u) SELECT * FROM i";
        assert_eq!(names(sql), ["x", "q", "z"]);
        // A known output takes no extra name, and keeps none it replaced.
        let sql = "WITH i(z, w) AS (SELECT p FROM u) SELECT * FROM i";
        assert_eq!(names(sql), ["z"]);
        // With no known column the listed names are still returned (#3208).
        let result = extract_lineage("SELECT * FROM (SELECT COLUMNS(['p']) FROM u) AS d(z)");
        let read = &result.unwrap().source_tables[0];
        assert_eq!(read.derived_columns, Some(vec!["z".to_string()]));
        assert!(read.derived_list_unplaced);
    }

    /// A list over a plain `*` travels with the star's sources, for the
    /// consumer that knows their columns (#3197). Lists compose by position,
    /// and a listed name traces to no table.
    #[test]
    fn test_column_list_over_a_star_travels_with_its_sources() {
        for (sql, list, unplaced) in [
            (
                "WITH i(z) AS (SELECT * FROM u) SELECT * FROM i",
                &["z"][..],
                false,
            ),
            ("SELECT * FROM (SELECT * FROM u) AS d(z)", &["z"], false),
            (
                "SELECT * FROM (SELECT * FROM u AS k(z)) AS d",
                &["z"],
                false,
            ),
            (
                "SELECT * FROM (SELECT * FROM u AS k(a, b)) AS d(c)",
                &["c", "b"],
                false,
            ),
            (
                "WITH i AS (SELECT * FROM u AS k(z)) SELECT * FROM i",
                &["z"],
                false,
            ),
            (
                "WITH i AS (SELECT *, 1 AS v FROM u AS k(z)) SELECT * FROM i",
                &["z"],
                true,
            ),
            (
                "SELECT * FROM (SELECT * FROM u AS k(z) JOIN v ON v.id = k.id) AS d",
                &["z"],
                true,
            ),
            (
                "SELECT * FROM (SELECT * FROM u, (SELECT 1 AS w)) AS d(z)",
                &["z"],
                true,
            ),
            (
                "WITH x AS (SELECT * FROM u), y(z) AS (SELECT * FROM x) SELECT * FROM y",
                &["z"],
                false,
            ),
            (
                "SELECT * FROM (SELECT * FROM (SELECT * FROM u) AS q) AS d(z)",
                &["z"],
                false,
            ),
            (
                "WITH x AS (SELECT *, 1 AS v FROM u), y(z) AS (SELECT * FROM x) SELECT * FROM y",
                &["z"],
                true,
            ),
            (
                "SELECT * FROM (SELECT * FROM (SELECT a + 1, * FROM u) AS q) AS d(z)",
                &["z"],
                true,
            ),
        ] {
            let result = extract_lineage(sql).expect(sql);
            let read = &result.source_tables[0];
            assert_eq!(read.derived_column_list, list, "{sql}");
            assert_eq!(read.derived_list_unplaced, unplaced, "{sql}");
        }
        assert_eq!(
            read_columns("WITH i AS (SELECT * FROM u AS k(z)) SELECT z, q FROM i"),
            [("z".into(), None, "z".into()), edge("q", "u", "q")]
        );
    }

    /// A position with no entry gets the listed name and no origin, and a
    /// shorter list keeps the names it does not reach.
    #[test]
    fn test_column_list_names_positions_with_no_entry() {
        assert_eq!(
            read_columns("WITH i(n) AS (SELECT a + b, c FROM u) SELECT * FROM i"),
            [("n".into(), None, "n".into()), edge("c", "u", "c")]
        );
        let result = extract_lineage("SELECT * FROM (SELECT COUNT(*), ts FROM u) AS d(n)").unwrap();
        assert_eq!(
            result.source_tables[0].derived_columns,
            Some(vec!["n".to_string(), "ts".to_string()])
        );
    }

    /// A list over a body with no known column names its outputs (#3208).
    #[test]
    fn test_column_list_names_the_columns_of_a_body_with_no_known_column() {
        for sql in [
            "WITH i(n) AS (SELECT a + b FROM u) SELECT * FROM i",
            "WITH i AS (SELECT a + b FROM u) SELECT * FROM i AS k(n)",
        ] {
            assert_eq!(read_columns(sql), [("n".into(), None, "n".into())], "{sql}");
        }
        let result = extract_lineage("SELECT * FROM (SELECT a + b FROM u) AS d(n)").unwrap();
        assert_eq!(
            result.source_tables[0].derived_columns,
            Some(vec!["n".to_string()])
        );
    }

    /// DuckDB takes a list longer than the output of a `WITH` body. The extra
    /// names are no columns (#3208).
    #[test]
    fn test_column_list_longer_than_an_unnamed_output_adds_no_name() {
        assert_eq!(
            read_columns("WITH i(n, m) AS (SELECT a + b FROM u) SELECT * FROM i"),
            [("n".into(), None, "n".into())]
        );
    }

    /// The other branches of a `UNION BY NAME` can add columns, so the list
    /// cannot rename by position.
    #[test]
    fn test_column_list_over_union_by_name_drops_no_name() {
        let sql = |quantifier: &str| {
            format!(
                "WITH i(z) AS (SELECT p FROM u UNION {quantifier} SELECT q FROM u) SELECT * FROM i"
            )
        };
        let names = |sql: &str| -> Vec<String> {
            read_columns(sql)
                .into_iter()
                .map(|(name, ..)| name)
                .collect()
        };
        assert_eq!(names(&sql("ALL")), ["z"]);
        assert_eq!(names(&sql("ALL BY NAME")), ["p", "z"]);
    }

    /// #3187: a column list on a derived table's alias renames its columns.
    #[test]
    fn test_column_list_renames_derived_table_columns() {
        let result = extract_lineage("SELECT * FROM (SELECT p FROM u) AS d(z)").unwrap();
        assert_eq!(
            result.source_tables[0].derived_columns,
            Some(vec!["z".to_string()])
        );
    }

    /// #3208: a derived table's star over a `WITH` name lists the columns of
    /// that name's body and the tables the body passes through, never the
    /// name. The read is still marked, so no other column is traced.
    #[test]
    fn test_derived_star_over_with_name_lists_its_columns() {
        for (sql, columns, sources) in [
            (
                "WITH i AS (SELECT a FROM u) SELECT * FROM (SELECT * FROM i) d",
                Some(&["a"][..]),
                &[][..],
            ),
            (
                "WITH i AS (SELECT * FROM u) SELECT * FROM (SELECT *, a * 2 AS b FROM i) d",
                Some(&["b"]),
                &["u"],
            ),
            (
                "WITH i AS (VALUES (1)) SELECT * FROM (SELECT *, 1 AS b FROM i) d",
                Some(&["b"]),
                &[],
            ),
            // Qualified stars over two relations: which columns the query
            // returns is not told apart, so none is listed.
            (
                "WITH i AS (SELECT a FROM u), j AS (SELECT b FROM u) \
                 SELECT * FROM (SELECT i.* FROM i JOIN j ON true) d",
                None,
                &[],
            ),
            // A filtering join returns none of the right side's columns.
            (
                "WITH i AS (SELECT a FROM u) SELECT * FROM (SELECT * FROM t SEMI JOIN i USING (a)) d",
                None,
                &["t"],
            ),
            (
                "WITH i AS (SELECT a FROM u) SELECT * FROM (SELECT * FROM i JOIN t ON true) d",
                Some(&["a"]),
                &["t"],
            ),
            (
                "WITH i AS (SELECT a, b FROM u) SELECT * FROM (SELECT * FROM i) AS d(z)",
                Some(&["z", "b"]),
                &[],
            ),
        ] {
            let result = extract_lineage(sql).expect(sql);
            let read = &result.source_tables[0];
            let listed: Option<Vec<&str>> = read
                .derived_columns
                .as_ref()
                .map(|c| c.iter().map(String::as_str).collect());
            assert_eq!(listed.as_deref(), columns, "{sql}");
            assert_eq!(read.derived_sources, sources, "{sql}");
            assert!(read.star_reads_with_name, "{sql}");
        }
    }

    /// Where a `*` returns only some of the relations it reads, the derived
    /// table passes no table of a `WITH` body through, also when that `*` is
    /// inside a `WITH` body it reads (#3208).
    #[test]
    fn test_derived_star_that_returns_one_side_passes_no_with_body_table() {
        const WITH: &str = "WITH i AS (SELECT a FROM u), j AS (SELECT * FROM u)";
        for inner in [
            "SELECT i.* FROM i JOIN j ON true",
            "SELECT * FROM i SEMI JOIN j USING (a)",
            "SELECT * FROM i ANTI JOIN j USING (a)",
            // A parenthesised join adds no entry to `source_tables`.
            "SELECT j.* FROM j, (v CROSS JOIN w)",
        ] {
            for sql in [
                format!("{WITH} SELECT * FROM ({inner}) d"),
                format!("{WITH}, x AS ({inner}) SELECT * FROM (SELECT * FROM x) d"),
            ] {
                let result = extract_lineage(&sql).expect(&sql);
                let read = &result.source_tables[0];
                assert_eq!(read.derived_columns, None, "{sql}");
                assert_eq!(read.derived_sources, Vec::<String>::new(), "{sql}");
            }
        }
        // A table read next to such a body stays, and so does a `WITH` name
        // over the table of the same name.
        for sql in [
            "WITH x AS (SELECT * FROM t SEMI JOIN u USING (a)) \
             SELECT * FROM (SELECT * FROM x JOIN r ON true) d",
            "WITH r AS (SELECT * FROM r), u AS (SELECT a FROM v) \
             SELECT * FROM (SELECT * FROM r SEMI JOIN u USING (a)) d",
        ] {
            let result = extract_lineage(sql).expect(sql);
            assert_eq!(result.source_tables[0].derived_sources, ["r"], "{sql}");
        }
    }

    /// A `WITH` name over a table of the same name gives the columns of its
    /// body: the table's own are listed only where the body passes them
    /// through a star (#3208).
    #[test]
    fn test_derived_star_over_a_hiding_with_name_reads_its_body() {
        for sql in [
            "WITH t AS (SELECT * FROM t) SELECT * FROM (SELECT * FROM t) d",
            "WITH a AS (SELECT * FROM t), t AS (SELECT * FROM a) SELECT * FROM (SELECT * FROM t) d",
            "WITH b AS (SELECT * FROM t), \
             x AS (WITH t AS (SELECT * FROM b) SELECT * FROM (SELECT * FROM t) d) SELECT * FROM x",
        ] {
            let result = extract_lineage(sql).expect(sql);
            let read = &result.source_tables[0];
            assert_eq!(read.derived_sources, ["t"], "{sql}");
            assert!(!read.star_reads_with_name, "{sql}");
        }
        let sql = "WITH t AS (SELECT a, b + 1 AS c FROM \"T\") SELECT * FROM (SELECT * FROM t) d";
        let read = &extract_lineage(sql).unwrap().source_tables[0];
        assert_eq!(
            read.derived_columns,
            Some(vec!["a".to_string(), "c".to_string()])
        );
        assert!(read.derived_sources.is_empty());
    }

    /// A column read through a star that left a `WITH` name out may come from
    /// that name, so it is not traced to the table that is listed.
    #[test]
    fn test_column_through_a_left_out_with_name_has_no_source() {
        let read = |from: &str| {
            read_columns(&format!(
                "WITH i AS (SELECT a FROM u), x AS (SELECT * FROM (SELECT * FROM {from}) d) \
                 SELECT a FROM x"
            ))
        };
        assert_eq!(read("i JOIN t ON true"), [("a".into(), None, "a".into())]);
        assert_eq!(read("t"), [edge("a", "t", "a")]);
    }

    /// #2771: an unaliased derived table and a `TABLE t` right branch no
    /// longer drop their reads. A `TABLE` name a `WITH` clause binds stays
    /// the CTE.
    #[test]
    fn referenced_tables_reads_unaliased_derived_tables_and_table_branches() {
        assert_eq!(
            referenced_tables("SELECT * FROM (SELECT * FROM raw.t)").unwrap(),
            vec!["raw.t".to_string()]
        );
        assert_eq!(
            referenced_tables("SELECT id FROM raw.a UNION ALL TABLE raw.b").unwrap(),
            vec!["raw.a".to_string(), "raw.b".to_string()]
        );
        assert_eq!(
            referenced_tables("SELECT id FROM raw.a UNION ALL TABLE b").unwrap(),
            vec!["b".to_string(), "raw.a".to_string()]
        );
        assert_eq!(
            referenced_tables("WITH b AS (SELECT 1 AS id) SELECT id FROM raw.a UNION ALL TABLE b")
                .unwrap(),
            vec!["raw.a".to_string()]
        );
    }

    /// #2618: the star modifiers a projection records.
    #[test]
    fn star_modifiers_record_exclusions_and_replacements() {
        let m = |sql: &str| extract_lineage(sql).expect(sql).star_modifiers;
        let except = m("SELECT * EXCEPT (a, b) FROM t");
        assert_eq!(except.excluded, vec!["a", "b"]);
        assert_eq!(except.column("A"), StarColumn::Excluded);
        assert_eq!(except.column("c"), StarColumn::Kept);
        let both = m("SELECT * EXCLUDE (b) REPLACE (a + 1 AS a) FROM t");
        assert_eq!(both.column("b"), StarColumn::Excluded);
        assert_eq!(both.column("a"), StarColumn::Replaced);
        assert!(!both.unmodelled);
        assert!(m("SELECT * FROM t").is_empty());
        // Two qualified stars, one modified: the modifier is the relation's.
        let two = m("SELECT t.* EXCLUDE (a), u.* FROM t JOIN u ON t.k = u.k");
        assert!(!two.unmodelled);
        assert_eq!(two.for_relation(&["t"]).column("a"), StarColumn::Excluded);
        assert_eq!(two.for_relation(&["u"]).column("a"), StarColumn::Kept);
        // An unqualified star beside another cannot be split by relation.
        assert!(m("SELECT *, t.* EXCLUDE (a) FROM t").unmodelled);
        // A WITH body whose star mixes a modified CTE with another relation
        // cannot carry one set of modifiers: no star sources are passed on.
        let r = extract_lineage(
            "WITH a AS (SELECT * EXCLUDE (n) FROM t), \
             b AS (SELECT * FROM a JOIN u ON a.x = u.x) SELECT * FROM b",
        )
        .unwrap();
        assert!(r.source_tables[0].star_modifiers.unmodelled, "{r:?}");
        assert!(r.source_tables[0].derived_sources.is_empty(), "{r:?}");
        // Two plain stars are not unmodelled.
        assert!(m("SELECT t.*, u.* FROM t JOIN u ON t.k = u.k").is_empty());
        // A qualified EXCLUDE name is not read.
        assert!(m("SELECT * EXCLUDE (t.a) FROM t").unmodelled);
    }

    /// #2618: a CTE body's star modifiers travel with its star sources, and
    /// a replaced column read through the CTE has no `Direct` origin.
    #[test]
    fn a_cte_star_carries_its_modifiers() {
        let r = extract_lineage(
            "WITH c AS (SELECT * EXCLUDE (b) REPLACE (a + 1 AS a) FROM t) SELECT a, d FROM c",
        )
        .unwrap();
        let c = &r.source_tables[0];
        assert_eq!(c.derived_sources, vec!["t"]);
        assert_eq!(c.star_modifiers.column("b"), StarColumn::Excluded);
        let a = r.columns.iter().find(|l| l.target_column == "a").unwrap();
        assert_eq!(a.source_table, None, "{a:?}");
        let d = r.columns.iter().find(|l| l.target_column == "d").unwrap();
        assert_eq!(d.source_table.as_deref(), Some("t"), "{d:?}");
        // A derived table carries them too.
        let r = extract_lineage("SELECT * FROM (SELECT * EXCLUDE (b) FROM t) AS x").unwrap();
        assert_eq!(r.source_tables[0].star_modifiers.excluded, vec!["b"]);
        assert_eq!(r.source_tables[0].derived_sources, vec!["t"]);
    }

    fn gaps(sql: &str) -> Vec<LineageGap> {
        extract_lineage(sql)
            .unwrap_or_else(|e| panic!("{sql}: {e}"))
            .lineage_gaps
            .unwrap_or_else(|| panic!("{sql}: extract_lineage must fill lineage_gaps"))
    }

    /// #2377: a query the extractor fully traces says so: `Some(vec![])`,
    /// not `None`. Root-level filters, joins, group and window keys are
    /// recorded, so they are not gaps.
    #[test]
    fn a_fully_traced_query_has_no_lineage_gaps() {
        for sql in [
            "SELECT id, name FROM raw.users",
            "SELECT o.id, c.name FROM raw.orders o JOIN raw.customers c ON o.cid = c.id \
             WHERE o.status = 'paid'",
            "SELECT region, SUM(amount) AS total FROM raw.sales GROUP BY region HAVING SUM(amount) > 0",
            "SELECT id, ROW_NUMBER() OVER (PARTITION BY region ORDER BY ts) AS rn FROM raw.t",
            "SELECT a.id FROM raw.a a JOIN raw.b b USING (id)",
            "WITH c AS (SELECT id, amount FROM raw.t) SELECT id, amount FROM c",
            "SELECT id FROM (SELECT id FROM raw.t) AS d",
        ] {
            assert_eq!(gaps(sql), Vec::<LineageGap>::new(), "{sql}");
        }
    }

    /// One construct per row: each is reported, and only it.
    #[test]
    fn each_untraced_construct_is_a_lineage_gap() {
        for (sql, expected) in [
            (
                "SELECT a.id, b.name FROM raw.a a NATURAL JOIN raw.b b",
                LineageGap::NaturalJoin,
            ),
            (
                "SELECT region, SUM(amount) AS total FROM raw.sales GROUP BY ALL",
                LineageGap::GroupByAll,
            ),
            (
                "SELECT id FROM raw.a UNION ALL SELECT id FROM raw.b",
                LineageGap::SetOperation,
            ),
            (
                "WITH paid AS (SELECT id FROM raw.t WHERE status = 'paid') SELECT id FROM paid",
                LineageGap::CteBodyRowSelection,
            ),
            (
                "SELECT id FROM (SELECT id FROM raw.t WHERE status = 'paid') AS d",
                LineageGap::DerivedTableRowSelection,
            ),
            (
                "SELECT id FROM raw.t WHERE id IN (SELECT id FROM raw.allow)",
                LineageGap::SubqueryExpression,
            ),
            (
                "SELECT id FROM raw.t WHERE EXISTS (SELECT 1 AS one FROM raw.u WHERE u.id = t.id)",
                LineageGap::SubqueryExpression,
            ),
            (
                "SELECT id, SUM(x) OVER w2 AS s FROM raw.t \
                 WINDOW w1 AS (PARTITION BY region), w2 AS (w1 ORDER BY ts)",
                LineageGap::NestedNamedWindow,
            ),
            (
                "SELECT id FROM raw.t, (VALUES (1), (2)) AS v(n)",
                LineageGap::UnmodelledRelation,
            ),
            (
                "SELECT id FROM range(10) AS r",
                LineageGap::UnmodelledRelation,
            ),
            (
                "SELECT id, tag FROM raw.t LATERAL VIEW EXPLODE(tags) x AS tag",
                LineageGap::UnmodelledRelation,
            ),
            (
                "SELECT name FROM raw.a a JOIN raw.b b ON a.id = b.id",
                LineageGap::UnattributedColumn,
            ),
            ("SELECT (id) FROM raw.t", LineageGap::UnresolvedProjection),
        ] {
            let found = gaps(sql);
            assert!(found.contains(&expected), "{sql}: {found:?}");
        }
    }

    /// A row-selection gap is named for where the query sits, and a root
    /// predicate is never one.
    #[test]
    fn a_nested_predicate_gap_names_its_place() {
        assert_eq!(
            gaps("WITH paid AS (SELECT id FROM raw.t WHERE status = 'paid') SELECT id FROM paid"),
            vec![LineageGap::CteBodyRowSelection]
        );
        assert_eq!(
            gaps("SELECT id FROM (SELECT id FROM raw.t GROUP BY id) AS d"),
            vec![LineageGap::DerivedTableRowSelection]
        );
        assert_eq!(
            gaps("WITH c AS (SELECT id FROM raw.t ORDER BY id LIMIT 5) SELECT id FROM c"),
            vec![LineageGap::CteBodyRowSelection]
        );
        // A NATURAL join inside a CTE body is still a NATURAL join.
        assert!(
            gaps("WITH c AS (SELECT a.id FROM raw.a a NATURAL JOIN raw.b b) SELECT id FROM c")
                .contains(&LineageGap::NaturalJoin)
        );
    }

    /// HARD RULE (#2377): a `LineageResult` serialized before the field
    /// existed reads as unknown (`None`), never as complete (`Some([])`).
    #[test]
    fn an_old_cached_result_without_lineage_gaps_reads_as_unknown() {
        let old = r#"{"source_tables":[],"columns":[],"has_star":false}"#;
        let result: LineageResult = serde_json::from_str(old).unwrap();
        assert_eq!(result.lineage_gaps, None);

        let fresh = extract_lineage("SELECT id FROM raw.t").unwrap();
        let round_trip: LineageResult =
            serde_json::from_str(&serde_json::to_string(&fresh).unwrap()).unwrap();
        assert_eq!(round_trip.lineage_gaps, Some(Vec::new()));
    }

    #[test]
    fn test_simple_select() {
        let result = extract_lineage("SELECT id, name FROM catalog.schema.users").unwrap();
        assert_eq!(result.source_tables.len(), 1);
        assert_eq!(result.source_tables[0].name, "catalog.schema.users");
        assert!(!result.has_star);
        assert_eq!(result.columns.len(), 2);
        assert_eq!(result.columns[0].source_column, "id");
        assert_eq!(result.columns[0].target_column, "id");
        assert_eq!(result.columns[1].source_column, "name");
    }

    #[test]
    fn test_select_star() {
        let result = extract_lineage("SELECT * FROM catalog.schema.users").unwrap();
        assert!(result.has_star);
        assert!(result.columns.is_empty()); // star doesn't produce individual lineage
    }

    // ----- projection completeness (`unresolved_projections`) -----
    //
    // `columns` is a lineage graph that doubles as a schema enumeration, and it
    // is not always a faithful one. These pin the cases where it isn't, so a
    // consumer that needs the model's *whole* output set has a signal to gate
    // on rather than inferring completeness from `has_star` or emptiness.

    #[test]
    fn test_plain_identifiers_are_fully_resolved() {
        let result = extract_lineage("SELECT id, name FROM catalog.schema.users").unwrap();
        assert_eq!(result.unresolved_projections, 0);
        assert!(!result.has_star);
    }

    #[test]
    fn test_qualified_identifiers_are_fully_resolved() {
        // `u.id` outputs a column named `id` — predictable, so not unresolved.
        let result = extract_lineage("SELECT u.id, u.name FROM catalog.schema.users u").unwrap();
        assert_eq!(result.unresolved_projections, 0);
    }

    #[test]
    fn test_aliased_expressions_are_fully_resolved() {
        // `expr AS name` always yields a correctly named output column, so
        // computing something does not cost completeness — only *not naming*
        // the result does.
        let result = extract_lineage(
            "SELECT UPPER(name) AS upper_name, COUNT(*) AS n FROM catalog.schema.users GROUP BY 1",
        )
        .unwrap();
        assert_eq!(result.unresolved_projections, 0);
        assert_eq!(result.columns.len(), 2);
    }

    #[test]
    fn test_parenthesised_projection_counts_as_unresolved() {
        // `(id)` is `Expr::Nested`, which an unnamed item does not trace: it
        // yields no column entry, and with no star and no alias there is
        // nothing else to signal the gap.
        let result = extract_lineage("SELECT (id) FROM catalog.schema.users").unwrap();
        assert_eq!(result.unresolved_projections, 1);
        assert!(!result.has_star);
        assert!(result.columns.is_empty());
    }

    #[test]
    fn test_partial_parenthesised_projection_counts_as_unresolved() {
        // The case that defeats an emptiness heuristic: one item resolves, one
        // does not, so `columns` is non-empty and still short of the truth.
        let result = extract_lineage("SELECT (id), name FROM catalog.schema.users").unwrap();
        assert_eq!(result.unresolved_projections, 1);
        assert_eq!(result.columns.len(), 1);
        assert_eq!(result.columns[0].target_column, "name");
    }

    #[test]
    fn test_unnamed_traced_expression_counts_as_unresolved() {
        // `UPPER(name)` *is* traced — to `name`. That entry is correct lineage
        // and an incorrect output name (the warehouse names this column by its
        // own rules), so completeness must not be claimed.
        let result = extract_lineage("SELECT UPPER(name) FROM catalog.schema.users").unwrap();
        assert_eq!(result.unresolved_projections, 1);
        // The lineage edge is still recorded — the signal is additive and does
        // not change what `columns` contains.
        assert_eq!(result.columns.len(), 1);
        assert_eq!(result.columns[0].source_column, "name");
    }

    #[test]
    fn test_unresolved_projections_counts_every_offending_item() {
        let result =
            extract_lineage("SELECT (id), (name), email FROM catalog.schema.users").unwrap();
        assert_eq!(result.unresolved_projections, 2);
    }

    #[test]
    fn test_derived_table_columns_resolved() {
        // `SELECT * FROM (<subquery>) AS alias` records the inner query's
        // output columns on the derived TableReference so the outer star can
        // expand to them.
        let result =
            extract_lineage("SELECT * FROM (SELECT ts, id FROM raw.base) AS x WHERE ts >= '2026'")
                .unwrap();
        assert!(result.has_star);
        assert_eq!(result.source_tables.len(), 1);
        assert_eq!(result.source_tables[0].name, "(subquery)");
        assert_eq!(result.source_tables[0].alias, Some("x".to_string()));
        assert_eq!(
            result.source_tables[0].derived_columns,
            Some(vec!["ts".to_string(), "id".to_string()])
        );
    }

    #[test]
    fn test_derived_table_inner_star_records_sources() {
        // When the inner query is itself an unresolved `SELECT *`, its columns
        // can't be enumerated here — but the inner source names are recorded on
        // `derived_sources` so a model/source-graph-aware consumer can resolve
        // the star transitively. This is the import-dbt microbatch wrapper over
        // a `SELECT *` staging body.
        let result = extract_lineage(
            "SELECT * FROM (SELECT * FROM up) AS _rocky_microbatch \
             WHERE ts >= @start_date AND ts < @end_date",
        )
        .unwrap();
        assert!(result.has_star);
        assert_eq!(result.source_tables.len(), 1);
        assert_eq!(result.source_tables[0].name, "(subquery)");
        assert_eq!(result.source_tables[0].derived_columns, None);
        assert_eq!(
            result.source_tables[0].derived_sources,
            vec!["up".to_string()]
        );
    }

    #[test]
    fn test_derived_table_columns_with_time_interval_placeholders() {
        // The exact shape the import-dbt microbatch→time_interval rewrite emits.
        let result = extract_lineage(
            "SELECT * FROM (SELECT ts, id FROM raw.base) AS _rocky_microbatch \
             WHERE ts >= @start_date AND ts < @end_date",
        )
        .unwrap();
        assert!(result.has_star);
        assert_eq!(
            result.source_tables[0].derived_columns,
            Some(vec!["ts".to_string(), "id".to_string()])
        );
    }

    #[test]
    fn test_derived_table_uses_inner_output_names() {
        // Inner aliases become the derived table's output column names.
        let result =
            extract_lineage("SELECT * FROM (SELECT ts AS event_time, id FROM raw.base) AS x")
                .unwrap();
        assert_eq!(
            result.source_tables[0].derived_columns,
            Some(vec!["event_time".to_string(), "id".to_string()])
        );
    }

    #[test]
    fn test_qualified_wildcard_over_derived_table() {
        // `SELECT x.*` (QualifiedWildcard) over a derived table still resolves.
        let result = extract_lineage("SELECT x.* FROM (SELECT ts, id FROM raw.base) AS x").unwrap();
        assert!(result.has_star);
        assert_eq!(
            result.source_tables[0].derived_columns,
            Some(vec!["ts".to_string(), "id".to_string()])
        );
    }

    #[test]
    fn test_derived_table_inner_star_not_resolved() {
        // An inner `SELECT *` can't be enumerated statically — no derived
        // columns, falling back to the pre-existing (empty) behavior.
        let result = extract_lineage("SELECT * FROM (SELECT * FROM raw.base) AS x").unwrap();
        assert!(result.has_star);
        assert_eq!(result.source_tables[0].derived_columns, None);
    }

    #[test]
    fn test_plain_table_has_no_derived_columns() {
        let result = extract_lineage("SELECT * FROM catalog.schema.users").unwrap();
        assert_eq!(result.source_tables[0].derived_columns, None);
    }

    #[test]
    fn test_aliased_columns() {
        let result =
            extract_lineage("SELECT id, name AS customer_name FROM catalog.schema.customers")
                .unwrap();
        assert_eq!(result.columns.len(), 2);
        assert_eq!(result.columns[1].source_column, "name");
        assert_eq!(result.columns[1].target_column, "customer_name");
    }

    #[test]
    fn test_join_with_table_aliases() {
        let result = extract_lineage(
            "SELECT o.order_id, c.name FROM catalog.schema.orders o JOIN catalog.schema.customers c ON o.customer_id = c.id",
        )
        .unwrap();
        assert_eq!(result.source_tables.len(), 2);
        assert_eq!(result.source_tables[0].alias, Some("o".to_string()));
        assert_eq!(result.source_tables[1].alias, Some("c".to_string()));
        assert_eq!(result.columns.len(), 2);
        // o.order_id resolves to catalog.schema.orders
        assert_eq!(
            result.columns[0].source_table,
            Some("catalog.schema.orders".to_string())
        );
        assert_eq!(result.columns[0].source_column, "order_id");
        // c.name resolves to catalog.schema.customers
        assert_eq!(
            result.columns[1].source_table,
            Some("catalog.schema.customers".to_string())
        );
    }

    /// A self-join reads one column once: `o1.amount` and `o2.amount` are
    /// both `orders.amount`, one edge of the function's kind (#2696 review).
    #[test]
    fn a_self_join_reads_one_column_once() {
        let cases = [
            (
                "SELECT COALESCE(o1.amount, o2.amount) AS amount \
                 FROM orders o1 LEFT JOIN orders o2 ON o1.id = o2.id",
                TransformKind::Aggregation("COALESCE".to_string()),
            ),
            (
                "SELECT o1.amount + o2.amount AS amount \
                 FROM orders o1 LEFT JOIN orders o2 ON o1.id = o2.id",
                TransformKind::Expression,
            ),
            // An alias and the bare name of one table.
            (
                "SELECT COALESCE(orders.amount, o.amount) AS amount \
                 FROM orders JOIN orders o ON orders.id = o.id",
                TransformKind::Aggregation("COALESCE".to_string()),
            ),
        ];
        for (sql, transform) in cases {
            let r = extract_lineage(sql).unwrap();
            assert_eq!(r.columns.len(), 1, "{sql}: {:?}", r.columns);
            let col = &r.columns[0];
            assert_eq!(col.source_table.as_deref(), Some("orders"), "{sql}");
            assert_eq!(col.source_column, "amount", "{sql}");
            assert_eq!(col.transform, transform, "{sql}");
        }
    }

    #[test]
    fn test_star_with_qualified_columns() {
        let result = extract_lineage(
            "SELECT *, CAST(NULL AS STRING) AS _loaded_by FROM catalog.schema.table",
        )
        .unwrap();
        assert!(result.has_star);
        // CAST(NULL...) is a function-like expression, may not produce lineage
    }

    #[test]
    fn test_subquery_in_from() {
        let result =
            extract_lineage("SELECT id FROM (SELECT id FROM catalog.schema.users) t").unwrap();
        // Outer query sees the subquery as a derived table
        assert!(!result.source_tables.is_empty());
    }

    #[test]
    fn test_lineage_serialization() {
        let result = extract_lineage("SELECT id, name FROM cat.sch.tbl").unwrap();
        let json = serde_json::to_string(&result).unwrap();
        assert!(json.contains("source_column"));
        assert!(json.contains("target_column"));
    }

    #[test]
    fn test_empty_sql() {
        let result = extract_lineage("");
        assert!(result.is_err());
    }

    #[test]
    fn test_non_select() {
        let result = extract_lineage("CREATE TABLE t (id INT)");
        assert!(result.is_err());
    }

    // ── TransformKind Display tests ────────────────────────────────────────

    #[test]
    fn test_transform_kind_display_direct() {
        assert_eq!(TransformKind::Direct.to_string(), "direct");
    }

    #[test]
    fn test_transform_kind_display_cast() {
        assert_eq!(TransformKind::Cast.to_string(), "cast");
    }

    #[test]
    fn test_transform_kind_display_aggregation() {
        assert_eq!(
            TransformKind::Aggregation("SUM".to_string()).to_string(),
            "aggregation: sum"
        );
        assert_eq!(
            TransformKind::Aggregation("COUNT".to_string()).to_string(),
            "aggregation: count"
        );
    }

    #[test]
    fn test_transform_kind_display_try_cast() {
        assert_eq!(TransformKind::TryCast.to_string(), "try_cast");
    }

    #[test]
    fn test_transform_kind_display_expression() {
        assert_eq!(TransformKind::Expression.to_string(), "expression");
    }

    #[test]
    fn test_transform_kind_is_cast() {
        assert!(TransformKind::Cast.is_cast());
        assert!(TransformKind::TryCast.is_cast());
        assert!(!TransformKind::Direct.is_cast());
        assert!(!TransformKind::Expression.is_cast());
        assert!(!TransformKind::Aggregation("SUM".to_string()).is_cast());
    }

    #[test]
    fn test_fallible_casts_classified_distinctly() {
        // TRY_CAST / SAFE_CAST return NULL on a failed conversion, so lineage
        // must classify them as `TryCast` (nullable output) rather than the
        // infallible `Cast` — the input's non-null bit must not carry through
        // (#1148). `CAST` and `::` stay `Cast`.
        let try_cast =
            extract_lineage("SELECT TRY_CAST(id AS BIGINT) AS id FROM catalog.schema.users")
                .unwrap();
        assert_eq!(try_cast.columns[0].transform, TransformKind::TryCast);

        let safe_cast =
            extract_lineage("SELECT SAFE_CAST(id AS BIGINT) AS id FROM catalog.schema.users")
                .unwrap();
        assert_eq!(safe_cast.columns[0].transform, TransformKind::TryCast);

        let plain_cast =
            extract_lineage("SELECT CAST(id AS BIGINT) AS id FROM catalog.schema.users").unwrap();
        assert_eq!(plain_cast.columns[0].transform, TransformKind::Cast);

        let double_colon =
            extract_lineage("SELECT id::BIGINT AS id FROM catalog.schema.users").unwrap();
        assert_eq!(double_colon.columns[0].transform, TransformKind::Cast);
    }

    #[test]
    fn test_fallible_cast_nested_in_infallible_stays_try_cast() {
        // Fallibility is sticky: an infallible `CAST` / `::` wrapping an inner
        // `TRY_CAST` still returns NULL when the inner conversion fails, so the
        // whole edge must remain `TryCast` — the outer cast must not overwrite
        // the inner fallibility back to `Cast` (#1148).
        let nested_cast = extract_lineage(
            "SELECT CAST(TRY_CAST(id AS INT) AS BIGINT) AS id FROM catalog.schema.users",
        )
        .unwrap();
        assert_eq!(nested_cast.columns[0].transform, TransformKind::TryCast);

        let nested_colon =
            extract_lineage("SELECT TRY_CAST(id AS INT)::BIGINT AS id FROM catalog.schema.users")
                .unwrap();
        assert_eq!(nested_colon.columns[0].transform, TransformKind::TryCast);

        // Two infallible casts with no fallible link stay `Cast`.
        let nested_plain = extract_lineage(
            "SELECT CAST(CAST(id AS STRING) AS BIGINT) AS id FROM catalog.schema.users",
        )
        .unwrap();
        assert_eq!(nested_plain.columns[0].transform, TransformKind::Cast);
    }

    /// A nested call or cast composes its edge kind with the inner one instead
    /// of overwriting it (#2295). Before, every row below was labelled with
    /// the outer kind alone: `Cast` or `Aggregation(outer)`.
    #[test]
    fn nested_calls_compose_edge_kinds() {
        let sql = "SELECT CAST(NULLIF(x, 0) AS INT) AS a, CAST(MAX(x) AS BIGINT) AS b, \
                   MAX(LENGTH(n)) AS c, SUM(CAST(y AS DOUBLE)) AS d, \
                   COUNT(UPPER(n)) AS e, TRY_CAST(MAX(x) AS INT) AS f, \
                   MAX(x) AS g, CAST(x AS BIGINT) AS h FROM cat.sch.t";
        let result = extract_lineage(sql).unwrap();
        let kinds: Vec<_> = result
            .columns
            .iter()
            .map(|c| (c.target_column.as_str(), c.transform.clone()))
            .collect();
        assert_eq!(
            kinds,
            vec![
                ("a", TransformKind::Expression),
                ("b", TransformKind::Expression),
                ("c", TransformKind::Expression),
                ("d", TransformKind::Expression),
                ("e", TransformKind::Aggregation("COUNT".to_string())),
                ("f", TransformKind::TryCast),
                ("g", TransformKind::Aggregation("MAX".to_string())),
                ("h", TransformKind::Cast),
            ]
        );
    }

    #[test]
    fn test_lineage_transform_kinds_in_select() {
        // Direct reference
        let result = extract_lineage("SELECT id FROM catalog.schema.users").unwrap();
        assert_eq!(result.columns[0].transform, TransformKind::Direct);

        // Cast
        let result =
            extract_lineage("SELECT CAST(id AS BIGINT) AS id FROM catalog.schema.users").unwrap();
        assert_eq!(result.columns[0].transform, TransformKind::Cast);

        // Aggregation
        let result =
            extract_lineage("SELECT SUM(amount) AS total FROM catalog.schema.orders").unwrap();
        assert_eq!(
            result.columns[0].transform,
            TransformKind::Aggregation("SUM".to_string())
        );
    }

    /// Named projections with no traceable source (an aliased `COUNT(*)`, a
    /// computed multi-source expression) must still appear as output columns —
    /// with no source, so they carry no lineage edge but aren't dropped from
    /// the model's schema. (Regression: `COUNT(*) AS order_count` was silently
    /// omitted, so it vanished from `rocky profile` / the Inspector Columns.)
    #[test]
    fn source_less_named_projections_are_kept() {
        let result = extract_lineage(
            "SELECT customer_id, COUNT(*) AS order_count, \
             1 AS one, total_revenue / order_count AS avg_order_value \
             FROM cat.sch.customer_orders GROUP BY customer_id",
        )
        .unwrap();
        let by_name: std::collections::HashMap<_, _> = result
            .columns
            .iter()
            .map(|c| (c.target_column.as_str(), c))
            .collect();
        // COUNT(*) and the literal both lack a source column, but are present
        // in the column set.
        let order_count = by_name.get("order_count").expect("order_count kept");
        assert_eq!(order_count.source_table, None);
        let one = by_name.get("one").expect("one kept");
        assert_eq!(one.source_table, None);
        // The division reads two columns: one edge each (#2318). Lineage does
        // not substitute a sibling alias, so `order_count` is attributed to the
        // table, the same as a bare `order_count AS x` always was.
        let avg: Vec<_> = result
            .columns
            .iter()
            .filter(|c| c.target_column == "avg_order_value")
            .map(|c| (c.source_column.as_str(), c.extra_source))
            .collect();
        assert_eq!(avg, vec![("total_revenue", false), ("order_count", true)]);
        // The sourced column still resolves normally.
        assert!(by_name.contains_key("customer_id"));
    }

    /// #1892: a `WITH`-bound name looks exactly like a table read, and a
    /// consumer that cannot tell them apart derives an edge to a model that
    /// the query never reads.
    fn origin(sql: &str) -> Vec<(Option<String>, String, String)> {
        extract_lineage(sql)
            .unwrap()
            .columns
            .into_iter()
            .map(|c| (c.source_table, c.source_column, c.target_column))
            .collect()
    }

    /// #2307: a column read through a CTE names the CTE body's physical
    /// origin, never the CTE's own name (which a same-named source would
    /// capture).
    #[test]
    fn a_cte_column_traces_to_its_bodys_origin() {
        let some = |t: &str, c: &str, x: &str| (Some(t.to_string()), c.to_string(), x.to_string());
        // Shadowed name.
        assert_eq!(
            origin("WITH t AS (SELECT n AS x FROM u) SELECT x FROM t"),
            vec![some("u", "n", "x")]
        );
        assert_eq!(
            origin("WITH t AS (SELECT n AS x FROM u) SELECT a.x FROM t AS a"),
            vec![some("u", "n", "x")]
        );
        // Import CTE: the star passes the same-named physical table through.
        assert_eq!(
            origin("WITH orders AS (SELECT * FROM orders) SELECT id FROM orders"),
            vec![some("orders", "id", "id")]
        );
        // A chain of CTEs, by column and by star.
        assert_eq!(
            origin(
                "WITH a AS (SELECT n AS x FROM u AS uu), b AS (SELECT x AS y FROM a) SELECT y FROM b"
            ),
            vec![some("u", "n", "y")]
        );
        assert_eq!(
            origin("WITH a AS (SELECT * FROM raw.o), b AS (SELECT * FROM a) SELECT id FROM b"),
            vec![some("raw.o", "id", "id")]
        );
        // A star over two tables cannot tell which one owns the column.
        assert_eq!(
            origin("WITH c AS (SELECT * FROM p, q) SELECT id FROM c"),
            vec![(None, "id".to_string(), "id".to_string())]
        );
        // A transform in the body carries through a plain outer read.
        let r =
            extract_lineage("WITH c AS (SELECT TRY_CAST(n AS INT) AS x FROM u) SELECT x FROM c")
                .unwrap();
        assert_eq!(r.columns[0].transform, TransformKind::TryCast);
    }

    /// #2307: a CTE reference carries the body's traced columns, and an import
    /// CTE's star lists the physical table it passes through.
    #[test]
    fn a_cte_reference_carries_its_bodys_columns() {
        let r = extract_lineage("WITH c AS (SELECT n AS x FROM u) SELECT * FROM c").unwrap();
        let c = &r.source_tables[0].cte_columns;
        assert_eq!(c.len(), 1);
        assert_eq!(c[0].source_table.as_deref(), Some("u"));
        assert_eq!(c[0].source_column, "n");
        assert_eq!(c[0].target_column, "x");
        let r =
            extract_lineage("WITH orders AS (SELECT * FROM orders) SELECT * FROM orders").unwrap();
        assert_eq!(r.source_tables[0].binding, TableBinding::Cte);
        assert_eq!(
            r.source_tables[0].derived_sources,
            vec!["orders".to_string()]
        );
    }

    /// #2307: a row-selection edge through a CTE names the body's origin.
    #[test]
    fn a_row_selection_edge_through_a_cte_names_the_bodys_origin() {
        let r = extract_lineage("WITH c AS (SELECT n AS x FROM u) SELECT x FROM c WHERE x > 1")
            .unwrap();
        let filter = r
            .row_selection
            .iter()
            .find(|rs| rs.kind == RowSelectionKind::Filter)
            .unwrap();
        assert_eq!(filter.source_table.as_deref(), Some("u"));
        assert_eq!(filter.source_column, "n");
    }

    #[test]
    fn a_cte_reference_is_not_a_table_read() {
        let result =
            extract_lineage("WITH orders AS (SELECT 2 AS id) SELECT id FROM orders").unwrap();

        assert_eq!(result.source_tables.len(), 1);
        assert_eq!(result.source_tables[0].name, "orders");
        assert_eq!(result.source_tables[0].binding, TableBinding::Cte);

        assert!(
            referenced_tables("WITH orders AS (SELECT 2 AS id) SELECT id FROM orders")
                .unwrap()
                .is_empty(),
            "a CTE names no object outside the query, so nothing can depend on it"
        );
    }

    /// The other half of the same rule, and the one that keeps the fix from
    /// suppressing real edges: the SAME spelling with no `WITH` clause is an
    /// ordinary read and must stay one.
    #[test]
    fn the_same_name_without_a_with_clause_is_still_a_table_read() {
        let result = extract_lineage("SELECT id FROM orders").unwrap();

        assert_eq!(result.source_tables[0].binding, TableBinding::Physical);
        assert_eq!(
            referenced_tables("SELECT id FROM orders").unwrap(),
            vec!["orders".to_string()]
        );
    }

    /// A query may bind one CTE and read a real table in the same `FROM`.
    /// Only the bound name is shadowed.
    #[test]
    fn only_the_bound_name_is_shadowed() {
        let result =
            extract_lineage("WITH c AS (SELECT 1 AS id) SELECT c.id FROM c JOIN orders USING (id)")
                .unwrap();

        let by_name: HashMap<&str, TableBinding> = result
            .source_tables
            .iter()
            .map(|t| (t.name.as_str(), t.binding))
            .collect();
        assert_eq!(by_name["c"], TableBinding::Cte);
        assert_eq!(by_name["orders"], TableBinding::Physical);
    }

    /// CTE names fold case, as SQL identifiers do. Without the fold, a project
    /// writing `WITH Orders AS (…) … FROM orders` would keep the false edge.
    #[test]
    fn a_cte_name_shadows_across_case() {
        let result =
            extract_lineage("WITH Orders AS (SELECT 1 AS id) SELECT id FROM ORDERS").unwrap();

        assert_eq!(result.source_tables[0].binding, TableBinding::Cte);
    }

    /// Scope nests inward: a name bound by the outer query is visible inside
    /// that query's derived tables, so the inner read is shadowed too.
    #[test]
    fn an_outer_cte_shadows_inside_a_derived_table() {
        let result = extract_lineage(
            "WITH orders AS (SELECT 1 AS id) \
             SELECT id FROM (SELECT id FROM orders) AS s",
        )
        .unwrap();

        assert!(
            referenced_tables(
                "WITH orders AS (SELECT 1 AS id) SELECT id FROM (SELECT id FROM orders) AS s"
            )
            .unwrap()
            .is_empty(),
            "the inner read is the outer CTE, not a table: {:?}",
            result.source_tables
        );
    }

    /// A CTE reference is always a single unqualified name, so a qualified
    /// read must not be shadowed by a CTE that shares its last part. Checking
    /// the whole spelling rather than the stem is what buys this.
    #[test]
    fn a_qualified_read_is_not_shadowed_by_a_same_stem_cte() {
        let result =
            extract_lineage("WITH orders AS (SELECT 1 AS id) SELECT id FROM v2.orders").unwrap();

        assert_eq!(result.source_tables[0].name, "v2.orders");
        assert_eq!(result.source_tables[0].binding, TableBinding::Physical);
    }

    /// The CTE name lives on the alias, and an explicit column list puts a
    /// second thing there. The name must still bind, or the shadow silently
    /// would not apply to this spelling.
    ///
    /// The other spelling worth naming is `WITH x AS MATERIALIZED (…)`, which
    /// `DatabricksDialect` does not parse at all — so a model using it already
    /// fails lineage extraction outright, long before binding is asked about.
    /// That is pre-existing and unrelated to CTE scopes.
    #[test]
    fn an_explicit_column_list_still_binds_the_name() {
        let result =
            extract_lineage("WITH orders (id) AS (SELECT 1 AS id) SELECT id FROM orders").unwrap();

        assert_eq!(
            result.source_tables[0].binding,
            TableBinding::Cte,
            "the name is bound whatever else the clause carries"
        );
    }

    /// A `WITH RECURSIVE` body names itself. The main body's read is still the
    /// CTE, not a table.
    #[test]
    fn a_recursive_cte_binds_its_own_name() {
        let result = extract_lineage(
            "WITH RECURSIVE orders AS (SELECT 1 AS id UNION ALL SELECT id + 1 FROM orders \
             WHERE id < 3) SELECT id FROM orders",
        )
        .unwrap();

        assert_eq!(result.source_tables[0].binding, TableBinding::Cte);
    }

    /// #1867: a read inside a derived table is a dependency. It used to reach
    /// no consumer at all — `source_tables` held the literal `(subquery)` and
    /// nothing looked inside it — so no scheduler ordered the reader after its
    /// producer.
    #[test]
    fn a_subquery_read_surfaces_as_a_dependency() {
        let sql = "SELECT id FROM (SELECT id FROM orders) AS s";
        let result = extract_lineage(sql).unwrap();

        assert_eq!(result.source_tables[0].name, "(subquery)");
        assert_eq!(result.nested_sources, vec!["orders".to_string()]);
        assert_eq!(
            referenced_tables(sql).unwrap(),
            vec!["orders".to_string()],
            "the marker is gone and the real read is there"
        );
    }

    /// A table read only inside an expression sub-query is a dependency too:
    /// `IN (SELECT …)`, `EXISTS`, a scalar sub-query in the projection, a
    /// join condition, `HAVING` and `ORDER BY`, nested to any depth.
    #[test]
    fn an_expression_subquery_read_is_a_dependency() {
        let cases: &[(&str, &[&str])] = &[
            (
                "SELECT id FROM orders WHERE customer_id IN (SELECT customer_id FROM ltv)",
                &["ltv", "orders"],
            ),
            (
                "SELECT id FROM orders o WHERE EXISTS (SELECT 1 FROM refunds r WHERE r.id = o.id)",
                &["orders", "refunds"],
            ),
            (
                "SELECT c.id, (SELECT COUNT(*) FROM orders AS so WHERE so.cid = c.id) AS n \
                 FROM customers AS c",
                &["customers", "orders"],
            ),
            (
                "SELECT a.id FROM a JOIN b ON a.id = b.id AND b.k IN (SELECT k FROM keys)",
                &["a", "b", "keys"],
            ),
            (
                "SELECT id, COUNT(*) FROM a GROUP BY id HAVING COUNT(*) > (SELECT MIN(n) FROM caps)",
                &["a", "caps"],
            ),
            (
                "SELECT id FROM a ORDER BY (SELECT MAX(x) FROM rank_src) LIMIT 1",
                &["a", "rank_src"],
            ),
            (
                "SELECT id FROM a WHERE id IN (SELECT id FROM b WHERE b.k IN (SELECT k FROM deep))",
                &["a", "b", "deep"],
            ),
            (
                "SELECT a.id FROM (a JOIN b ON b.k IN (SELECT k FROM keys)) JOIN c ON c.id = a.id",
                &["a", "b", "c", "keys"],
            ),
        ];
        for (sql, expected) in cases {
            let mut want: Vec<String> = expected.iter().map(|s| (*s).to_string()).collect();
            want.sort();
            assert_eq!(referenced_tables(sql).unwrap(), want, "{sql}");
        }
    }

    /// A `WITH`-bound name read inside an expression sub-query is not a read
    /// (#1892), and the outer query's own columns stay as they were.
    #[test]
    fn an_expression_subquery_read_of_a_cte_is_not_a_dependency() {
        let sql = "WITH ltv AS (SELECT 1 AS customer_id) \
                   SELECT id FROM orders WHERE customer_id IN (SELECT customer_id FROM ltv)";
        assert_eq!(referenced_tables(sql).unwrap(), vec!["orders".to_string()]);
        let result = extract_lineage(sql).unwrap();
        assert_eq!(result.source_tables.len(), 1);
        assert_eq!(result.columns.len(), 1);
    }

    /// The same for a `WITH` body. The CTE's own name stays out — it names no
    /// object outside the query (#1892).
    #[test]
    fn a_cte_body_read_surfaces_but_the_cte_name_does_not() {
        let sql = "WITH c AS (SELECT id FROM orders) SELECT id FROM c";

        assert_eq!(referenced_tables(sql).unwrap(), vec!["orders".to_string()]);
    }

    /// The rule the incremental binding exists for. `orders` inside `a`'s body
    /// is a REAL table: a non-recursive CTE only sees the CTEs declared before
    /// it, so the `orders` CTE declared afterwards does not shadow it.
    ///
    /// Binding the whole clause up front would classify that read as a CTE
    /// reference and drop the edge — silently, and only for this ordering.
    #[test]
    fn a_cte_declared_after_a_body_does_not_shadow_that_bodys_read() {
        let sql = "WITH a AS (SELECT id FROM orders), \
                   orders AS (SELECT 1 AS id) \
                   SELECT id FROM a";

        assert_eq!(
            referenced_tables(sql).unwrap(),
            vec!["orders".to_string()],
            "the read in `a` predates the `orders` CTE, so it is the table"
        );
    }

    /// And the other ordering, which must give the opposite answer: declared
    /// FIRST, the CTE does shadow the read.
    #[test]
    fn a_cte_declared_before_a_body_does_shadow_that_bodys_read() {
        let sql = "WITH orders AS (SELECT 1 AS id), \
                   a AS (SELECT id FROM orders) \
                   SELECT id FROM a";

        assert!(
            referenced_tables(sql).unwrap().is_empty(),
            "the read in `a` is the CTE above it, not a table"
        );
    }

    /// A `WITH RECURSIVE` body names itself, so its self-read is not a table.
    #[test]
    fn a_recursive_body_does_not_read_itself_as_a_table() {
        let sql = "WITH RECURSIVE walk AS (SELECT id FROM walk) SELECT id FROM walk";

        assert!(
            referenced_tables(sql).unwrap().is_empty(),
            "the recursive CTE is not a table"
        );
    }

    /// A CTE body that is a SET OPERATION is walked: both branches' reads
    /// surface. This was a pinned gap — `UNION ALL` inside a CTE is the
    /// ordinary spelling, and the body used to contribute nothing.
    #[test]
    fn a_set_operation_cte_body_contributes_both_branches() {
        let sql = "WITH walk AS ( \
                     SELECT id FROM seed \
                     UNION ALL \
                     SELECT id FROM other \
                   ) SELECT id FROM walk";

        assert_eq!(
            referenced_tables(sql).unwrap(),
            vec!["other".to_string(), "seed".to_string()]
        );
    }

    /// A recursive CTE's self-reference in the right branch is a CTE binding,
    /// not a read.
    #[test]
    fn a_recursive_union_cte_does_not_read_itself() {
        let sql = "WITH RECURSIVE walk AS ( \
                     SELECT id FROM seed \
                     UNION ALL \
                     SELECT id FROM walk \
                   ) SELECT id FROM walk";

        assert_eq!(referenced_tables(sql).unwrap(), vec!["seed".to_string()]);
    }

    /// A top-level set operation used to fail lineage outright ("unsupported
    /// query type"), which failed dependency resolution for the whole project.
    /// Output columns come from the left branch; the right branch's reads are
    /// dependencies.
    #[test]
    fn a_top_level_union_takes_columns_from_the_left_and_reads_from_both() {
        let result = extract_lineage(
            "SELECT a.id, a.amount FROM left_t a \
             UNION ALL SELECT b.id, b.total FROM right_t b \
             UNION ALL SELECT c.id, c.total FROM third_t c",
        )
        .unwrap();
        let targets: Vec<&str> = result
            .columns
            .iter()
            .map(|c| c.target_column.as_str())
            .collect();
        assert_eq!(targets, vec!["id", "amount"]);
        assert_eq!(
            result.source_tables.len(),
            1,
            "only the left branch projects"
        );
        assert_eq!(result.source_tables[0].name, "left_t");
        assert_eq!(
            result.nested_sources,
            vec!["right_t".to_string(), "third_t".to_string()]
        );
        assert!(!result.has_star);
    }

    #[test]
    fn a_union_with_a_values_branch_still_extracts() {
        let result = extract_lineage("SELECT id, name FROM t UNION ALL VALUES (1, 'x')").unwrap();
        assert_eq!(result.source_tables[0].name, "t");
        assert_eq!(result.columns.len(), 2);
    }

    #[test]
    fn a_union_under_with_resolves_cte_reads_in_both_branches() {
        let sql = "WITH x AS (SELECT id FROM base) \
                   SELECT * FROM x UNION ALL SELECT id FROM extra";

        assert_eq!(
            referenced_tables(sql).unwrap(),
            vec!["base".to_string(), "extra".to_string()]
        );
    }

    /// Reads two levels down still surface — the walk recurses rather than
    /// looking one level.
    #[test]
    fn a_read_two_levels_down_still_surfaces() {
        let sql = "SELECT id FROM (SELECT id FROM (SELECT id FROM orders) AS inner_q) AS outer_q";

        assert_eq!(referenced_tables(sql).unwrap(), vec!["orders".to_string()]);
    }

    /// The inner query's OWN projection facts must not become the outer
    /// model's. An inner `SELECT *` says nothing about whether the outer
    /// model's column set is known, and merging it would make every model with
    /// a `SELECT *` subquery look unresolved.
    #[test]
    fn an_inner_star_does_not_make_the_outer_projection_unresolved() {
        let result = extract_lineage("SELECT id FROM (SELECT * FROM orders) AS s").unwrap();

        assert!(!result.has_star, "the OUTER projection names its column");
        assert_eq!(result.unresolved_projections, 0);
        assert_eq!(result.nested_sources, vec!["orders".to_string()]);
    }

    // --- Row-selection lineage --------------------------------------------

    fn row_sel(sql: &str) -> Vec<(Option<String>, String, RowSelectionKind, Option<String>)> {
        extract_lineage(sql)
            .unwrap()
            .row_selection
            .into_iter()
            .map(|r| (r.source_table, r.source_column, r.kind, r.target_column))
            .collect()
    }

    fn has_edge(
        edges: &[(Option<String>, String, RowSelectionKind, Option<String>)],
        table: Option<&str>,
        column: &str,
        kind: RowSelectionKind,
        target: Option<&str>,
    ) -> bool {
        edges.iter().any(|(t, c, k, tc)| {
            t.as_deref() == table && c == column && *k == kind && tc.as_deref() == target
        })
    }

    #[test]
    fn distinct_on_keys_are_row_selection_edges() {
        let edges = row_sel(
            "SELECT DISTINCT ON (customer_id) customer_id, amount FROM raw.orders \
             ORDER BY customer_id, created_at DESC",
        );
        assert!(has_edge(
            &edges,
            Some("raw.orders"),
            "customer_id",
            RowSelectionKind::DistinctOn,
            None
        ));
        // The ORDER BY keys pick which row of each customer_id group survives,
        // so they are DISTINCT ON edges too.
        assert!(has_edge(
            &edges,
            Some("raw.orders"),
            "created_at",
            RowSelectionKind::DistinctOn,
            None
        ));
        // No LIMIT: no order_limit edge.
        assert!(!edges.iter().any(|e| e.2 == RowSelectionKind::OrderLimit));
    }

    #[test]
    fn order_by_with_limit_keys_are_row_selection_edges() {
        let edges = row_sel(
            "SELECT o.order_id, o.amount AS amt FROM raw.orders o \
             ORDER BY amt DESC, o.created_at LIMIT 10",
        );
        assert!(has_edge(
            &edges,
            Some("raw.orders"),
            "amount",
            RowSelectionKind::OrderLimit,
            None
        ));
        assert!(has_edge(
            &edges,
            Some("raw.orders"),
            "created_at",
            RowSelectionKind::OrderLimit,
            None
        ));
    }

    #[test]
    fn order_by_without_limit_is_not_a_row_selection() {
        let edges = row_sel("SELECT order_id FROM raw.orders ORDER BY created_at");
        assert!(edges.is_empty(), "{edges:?}");
    }

    #[test]
    fn order_by_with_fetch_first_is_a_row_selection() {
        let edges =
            row_sel("SELECT order_id FROM raw.orders ORDER BY created_at FETCH FIRST 3 ROWS ONLY");
        assert!(has_edge(
            &edges,
            Some("raw.orders"),
            "created_at",
            RowSelectionKind::OrderLimit,
            None
        ));
    }

    /// An ordinal `ORDER BY 2` names the second projected expression, so the
    /// cut is attributed to the column under it.
    #[test]
    fn order_by_ordinal_with_limit_resolves_to_the_projected_column() {
        let edges = row_sel(
            "SELECT o.order_id, o.amount * 2 AS doubled FROM raw.orders o \
             ORDER BY 2 DESC LIMIT 1",
        );
        assert!(
            has_edge(
                &edges,
                Some("raw.orders"),
                "amount",
                RowSelectionKind::OrderLimit,
                None
            ),
            "{edges:?}"
        );
    }

    /// `OFFSET` alone also cuts rows: the order decides which rows are skipped.
    #[test]
    fn order_by_with_offset_only_is_a_row_selection() {
        let edges = row_sel("SELECT order_id FROM raw.orders ORDER BY created_at OFFSET 5 ROWS");
        assert!(
            has_edge(
                &edges,
                Some("raw.orders"),
                "created_at",
                RowSelectionKind::OrderLimit,
                None
            ),
            "{edges:?}"
        );
    }

    /// A `DISTINCT ON` key and an `ORDER BY ... LIMIT` key that read a CTE
    /// trace to the table the CTE body reads.
    #[test]
    fn distinct_on_and_order_limit_keys_through_a_cte_name_the_bodys_table() {
        let edges = row_sel(
            "WITH s AS (SELECT customer_id, created_at FROM raw.orders) \
             SELECT DISTINCT ON (customer_id) customer_id FROM s \
             ORDER BY customer_id, created_at DESC LIMIT 10",
        );
        for (column, kind) in [
            ("customer_id", RowSelectionKind::DistinctOn),
            ("created_at", RowSelectionKind::DistinctOn),
            ("created_at", RowSelectionKind::OrderLimit),
        ] {
            assert!(
                has_edge(&edges, Some("raw.orders"), column, kind, None),
                "{column} {kind}: {edges:?}"
            );
        }
    }

    /// `NATURAL JOIN` keys are the columns both sides share. Only the warehouse
    /// catalog knows them, so the extractor cannot name them from SQL text.
    /// Pinned so a future schema-aware pass notices this test.
    #[test]
    fn natural_join_keys_are_not_resolvable_from_sql_text() {
        let edges = row_sel("SELECT a.x FROM raw.a a NATURAL JOIN raw.b b");
        assert!(
            !edges.iter().any(|e| e.2 == RowSelectionKind::JoinKey),
            "{edges:?}"
        );
    }

    #[test]
    fn join_keys_are_row_selection_edges() {
        let edges = row_sel(
            "SELECT o.order_id, c.customer_name FROM raw.orders o \
             JOIN raw.customers c ON o.customer_id = c.customer_id",
        );
        assert!(has_edge(
            &edges,
            Some("raw.orders"),
            "customer_id",
            RowSelectionKind::JoinKey,
            None
        ));
        assert!(has_edge(
            &edges,
            Some("raw.customers"),
            "customer_id",
            RowSelectionKind::JoinKey,
            None
        ));
        assert_eq!(edges.len(), 2, "{edges:?}");
    }

    #[test]
    fn join_using_reads_both_sides() {
        let edges = row_sel("SELECT a.x FROM a JOIN b USING (k)");
        assert!(has_edge(
            &edges,
            Some("a"),
            "k",
            RowSelectionKind::JoinKey,
            None
        ));
        assert!(has_edge(
            &edges,
            Some("b"),
            "k",
            RowSelectionKind::JoinKey,
            None
        ));
    }

    #[test]
    fn filters_group_keys_and_having_are_row_selection_edges() {
        let edges = row_sel(
            "SELECT customer_id, SUM(amount) AS total FROM raw.orders \
             WHERE status = 'paid' GROUP BY customer_id HAVING SUM(amount) > 10",
        );
        assert!(has_edge(
            &edges,
            Some("raw.orders"),
            "status",
            RowSelectionKind::Filter,
            None
        ));
        assert!(has_edge(
            &edges,
            Some("raw.orders"),
            "customer_id",
            RowSelectionKind::GroupBy,
            None
        ));
        assert!(has_edge(
            &edges,
            Some("raw.orders"),
            "amount",
            RowSelectionKind::Having,
            None
        ));
    }

    #[test]
    fn value_lineage_is_unchanged_by_row_selection() {
        // Backward compatibility: `columns` stays value-only. The filter
        // column `status` must not appear as a value edge.
        let result = extract_lineage(
            "SELECT customer_id, SUM(amount) AS total FROM raw.orders \
             WHERE status = 'paid' GROUP BY customer_id",
        )
        .unwrap();
        let sources: Vec<_> = result
            .columns
            .iter()
            .map(|c| c.source_column.as_str())
            .collect();
        assert_eq!(sources, vec!["customer_id", "amount"]);
    }

    #[test]
    fn group_by_ordinal_and_alias_resolve_to_the_projected_column() {
        let edges = row_sel(
            "SELECT date_trunc('month', order_date) AS m, COUNT(*) AS n FROM raw.orders GROUP BY 1",
        );
        assert!(has_edge(
            &edges,
            Some("raw.orders"),
            "order_date",
            RowSelectionKind::GroupBy,
            None
        ));
        let edges = row_sel(
            "SELECT date_trunc('month', order_date) AS m, COUNT(*) AS n FROM raw.orders GROUP BY m",
        );
        assert!(has_edge(
            &edges,
            Some("raw.orders"),
            "order_date",
            RowSelectionKind::GroupBy,
            None
        ));
        assert!(!edges.iter().any(|(_, c, _, _)| c == "m"), "{edges:?}");
    }

    #[test]
    fn window_keys_attach_to_their_output_column() {
        let edges = row_sel(
            "SELECT order_id, ROW_NUMBER() OVER (PARTITION BY customer_id ORDER BY order_date) AS rn \
             FROM raw.orders QUALIFY rn = 1",
        );
        assert!(has_edge(
            &edges,
            Some("raw.orders"),
            "customer_id",
            RowSelectionKind::WindowPartition,
            Some("rn")
        ));
        assert!(has_edge(
            &edges,
            Some("raw.orders"),
            "order_date",
            RowSelectionKind::WindowOrder,
            Some("rn")
        ));
        // QUALIFY rn → the window's own keys (alias substitution).
        assert!(has_edge(
            &edges,
            Some("raw.orders"),
            "customer_id",
            RowSelectionKind::Qualify,
            None
        ));
    }

    #[test]
    fn named_window_resolves_one_level() {
        let edges = row_sel(
            "SELECT SUM(amount) OVER w AS running FROM raw.orders WINDOW w AS (PARTITION BY customer_id)",
        );
        assert!(has_edge(
            &edges,
            Some("raw.orders"),
            "customer_id",
            RowSelectionKind::WindowPartition,
            Some("running")
        ));
    }

    #[test]
    fn subquery_predicates_are_not_attributed_to_the_outer_query() {
        let edges = row_sel(
            "SELECT order_id FROM raw.orders WHERE customer_id IN (SELECT customer_id FROM raw.vip WHERE tier = 'gold')",
        );
        assert!(has_edge(
            &edges,
            Some("raw.orders"),
            "customer_id",
            RowSelectionKind::Filter,
            None
        ));
        assert!(!edges.iter().any(|(_, c, _, _)| c == "tier"), "{edges:?}");
    }

    #[test]
    fn unqualified_reference_in_a_join_has_no_table() {
        let edges = row_sel("SELECT a.x FROM a JOIN b ON a.k = b.k WHERE flag");
        assert!(has_edge(
            &edges,
            None,
            "flag",
            RowSelectionKind::Filter,
            None
        ));
    }

    #[test]
    fn all_column_references_includes_nested_queries_but_not_aliases() {
        let refs = all_column_references(
            "WITH s AS (SELECT amount FROM stg) SELECT o.order_id, x AS amount_alias FROM s o \
             WHERE o.id IN (SELECT v.id FROM vip v)",
            ParseDialect::UNTARGETED,
        )
        .unwrap();
        let has = |q: Option<&str>, c: &str| {
            refs.iter()
                .any(|r| r.qualifier.as_deref() == q && r.column == c)
        };
        assert!(has(None, "amount"));
        assert!(has(Some("o"), "order_id"));
        assert!(has(Some("v"), "id"));
        assert!(has(None, "x"));
        assert!(!refs.iter().any(|r| r.column == "amount_alias"));
    }

    #[test]
    fn plain_select_has_no_row_selection_and_serializes_without_the_field() {
        let result = extract_lineage("SELECT order_id FROM raw.orders").unwrap();
        assert!(result.row_selection.is_empty());
        let json = serde_json::to_string(&result).unwrap();
        assert!(!json.contains("row_selection"));
    }

    /// #2318: every column an expression reads is a value source, whatever
    /// operator combines them. Returns `(source_table, source_column,
    /// transform)` for each edge of the `amount` output, sorted.
    fn amount_sources(sql: &str) -> Vec<(Option<String>, String, TransformKind)> {
        let mut edges: Vec<_> = extract_lineage(sql)
            .unwrap()
            .columns
            .into_iter()
            .filter(|c| c.target_column == "amount")
            .map(|c| (c.source_table, c.source_column, c.transform))
            .collect();
        edges.sort_by(|a, b| (&a.0, &a.1).cmp(&(&b.0, &b.1)));
        edges
    }

    fn expr_edge(t: &str, c: &str) -> (Option<String>, String, TransformKind) {
        (
            Some(t.to_string()),
            c.to_string(),
            TransformKind::Expression,
        )
    }

    #[test]
    fn a_binary_operator_traces_both_operands() {
        assert_eq!(
            amount_sources("SELECT x + 1 AS amount FROM a"),
            vec![expr_edge("a", "x")]
        );
        assert_eq!(
            amount_sources("SELECT a.x * b.y AS amount FROM a JOIN b ON a.id = b.id"),
            vec![expr_edge("a", "x"), expr_edge("b", "y")]
        );
    }

    #[test]
    fn nested_arithmetic_across_two_tables_traces_every_column() {
        assert_eq!(
            amount_sources(
                "SELECT CAST((a.x + 2) * (b.y - a.z) AS DECIMAL(18, 2)) AS amount \
                 FROM a JOIN b ON a.id = b.id"
            ),
            vec![
                expr_edge("a", "x"),
                expr_edge("a", "z"),
                expr_edge("b", "y")
            ]
        );
    }

    #[test]
    fn case_when_traces_conditions_and_branches() {
        assert_eq!(
            amount_sources(
                "SELECT CASE WHEN a.flag THEN a.x ELSE b.y END AS amount \
                 FROM a JOIN b ON a.id = b.id"
            ),
            vec![
                expr_edge("a", "flag"),
                expr_edge("a", "x"),
                expr_edge("b", "y")
            ]
        );
    }

    #[test]
    fn unary_minus_traces_its_operand() {
        assert_eq!(
            amount_sources("SELECT -x AS amount FROM a"),
            vec![expr_edge("a", "x")]
        );
    }

    #[test]
    fn between_traces_all_three_operands() {
        assert_eq!(
            amount_sources(
                "SELECT a.x BETWEEN a.lo AND b.hi AS amount FROM a JOIN b ON a.id = b.id"
            ),
            vec![
                expr_edge("a", "lo"),
                expr_edge("a", "x"),
                expr_edge("b", "hi")
            ]
        );
    }

    #[test]
    fn in_list_and_multi_column_function_trace_every_column() {
        assert_eq!(
            amount_sources("SELECT x IN (y, 3) AS amount FROM a"),
            vec![expr_edge("a", "x"), expr_edge("a", "y")]
        );
        assert_eq!(
            amount_sources("SELECT COALESCE(a.x, b.y) AS amount FROM a JOIN b ON a.id = b.id"),
            vec![expr_edge("a", "x"), expr_edge("b", "y")]
        );
        // One column under a function keeps the function's edge kind.
        assert_eq!(
            amount_sources("SELECT UPPER(x) AS amount FROM a"),
            vec![(
                Some("a".to_string()),
                "x".to_string(),
                TransformKind::Aggregation("UPPER".to_string())
            )]
        );
    }

    #[test]
    fn a_function_over_arithmetic_is_an_expression() {
        assert_eq!(
            amount_sources("SELECT SUM(a.x * b.y) AS amount FROM a JOIN b ON a.id = b.id"),
            vec![expr_edge("a", "x"), expr_edge("b", "y")]
        );
        assert_eq!(
            amount_sources("SELECT SUM(x + 1) AS amount FROM a"),
            vec![expr_edge("a", "x")]
        );
    }

    #[test]
    fn a_parenthesised_column_is_a_direct_edge() {
        assert_eq!(
            amount_sources("SELECT (x) AS amount FROM a"),
            vec![(
                Some("a".to_string()),
                "x".to_string(),
                TransformKind::Direct
            )]
        );
    }

    #[test]
    fn an_unnamed_multi_column_expression_invents_no_output_column() {
        let result = extract_lineage("SELECT a + b FROM t").unwrap();
        assert!(result.columns.is_empty());
        assert_eq!(result.unresolved_projections, 1);
    }

    #[test]
    fn a_cte_column_built_from_two_columns_traces_to_both_origins() {
        let mut got = origin(
            "WITH c AS (SELECT a.x * b.y AS amount FROM a JOIN b ON a.id = b.id) \
             SELECT amount FROM c",
        );
        got.sort();
        assert_eq!(
            got,
            vec![
                (Some("a".into()), "x".into(), "amount".into()),
                (Some("b".into()), "y".into(), "amount".into()),
            ]
        );
    }

    /// Transform of each edge into `amount`, in source order.
    fn amount_kinds(sql: &str) -> Vec<TransformKind> {
        extract_lineage(sql)
            .unwrap()
            .columns
            .into_iter()
            .filter(|c| c.target_column == "amount" || c.target_column == "m")
            .map(|c| c.transform)
            .collect()
    }

    /// DuckDB's top-n `max(x, n)` / `min(x, n)` returns a list: an
    /// expression over `x`, not an aggregate of its type.
    #[test]
    fn a_top_n_min_max_is_an_expression() {
        assert_eq!(
            amount_kinds("SELECT max(x, 2) AS m FROM t"),
            vec![TransformKind::Expression]
        );
        assert_eq!(
            amount_kinds("SELECT min(x, 3) AS m FROM t"),
            vec![TransformKind::Expression]
        );
        assert_eq!(
            amount_kinds("SELECT max(x) AS m FROM t"),
            vec![TransformKind::Aggregation("MAX".into())]
        );
        assert_eq!(
            amount_kinds("SELECT sum(x) AS m FROM t"),
            vec![TransformKind::Aggregation("SUM".into())]
        );
    }

    #[test]
    fn an_outer_function_or_cast_over_a_cte_expression_is_an_expression() {
        let cte = "WITH c AS (SELECT x * 1.5 AS amt FROM t) ";
        let kinds = |outer: &str| amount_kinds(&format!("{cte}{outer} FROM c"));
        assert_eq!(
            kinds("SELECT MAX(amt) AS m"),
            vec![TransformKind::Expression]
        );
        assert_eq!(
            kinds("SELECT SUM(amt) AS m"),
            vec![TransformKind::Expression]
        );
        assert_eq!(
            kinds("SELECT CAST(amt AS INT) AS m"),
            vec![TransformKind::Expression]
        );
        assert_eq!(kinds("SELECT amt AS m"), vec![TransformKind::Expression]);
        assert_eq!(
            kinds("SELECT COUNT(amt) AS m"),
            vec![TransformKind::Aggregation("COUNT".into())]
        );
        assert_eq!(
            kinds("SELECT TRY_CAST(amt AS INT) AS m"),
            vec![TransformKind::TryCast]
        );
        // Two origins: the same rules.
        let two = "WITH c AS (SELECT a.x * b.y AS amt FROM a JOIN b ON a.id = b.id) \
                   SELECT SUM(amt) AS m FROM c";
        assert_eq!(
            amount_kinds(two),
            vec![TransformKind::Expression, TransformKind::Expression]
        );
        // A bare column through a CTE stays what the body did.
        assert_eq!(
            amount_kinds("WITH c AS (SELECT x AS amount FROM t) SELECT MAX(amount) AS m FROM c"),
            vec![TransformKind::Aggregation("MAX".into())]
        );
    }

    #[test]
    fn an_unnamed_expression_adds_no_output_column() {
        let names = |sql: &str| -> Vec<String> {
            extract_lineage(sql)
                .unwrap()
                .columns
                .into_iter()
                .map(|c| c.target_column)
                .collect()
        };
        assert_eq!(names("SELECT id, amount * 100 FROM orders"), vec!["id"]);
        assert_eq!(names("SELECT x, x + 1 FROM orders"), vec!["x"]);
    }

    #[test]
    fn an_outer_wrapper_over_a_cte_cast_or_aggregate_is_an_expression() {
        let kinds = |cte: &str, outer: &str| {
            amount_kinds(&format!(
                "WITH c AS ({cte} FROM t) SELECT {outer} AS m FROM c"
            ))
        };
        let expr = vec![TransformKind::Expression];
        // Scenario A: a cast column.
        assert_eq!(kinds("SELECT CAST(x AS VARCHAR) AS s", "MAX(s)"), expr);
        // Scenario B: an aggregate column.
        assert_eq!(kinds("SELECT COUNT(n) AS k", "MAX(k)"), expr);
        assert_eq!(kinds("SELECT COUNT(n) AS k", "SUM(k)"), expr);
        assert_eq!(kinds("SELECT MAX(x) AS k", "CAST(k AS BIGINT)"), expr);
        assert_eq!(kinds("SELECT TRY_CAST(x AS INT) AS k", "MAX(k)"), expr);
        // Kept: a bare read, a cast chain, a fallible chain, COUNT.
        assert_eq!(
            kinds("SELECT CAST(x AS VARCHAR) AS s", "s"),
            vec![TransformKind::Cast]
        );
        assert_eq!(
            kinds("SELECT CAST(x AS VARCHAR) AS s", "CAST(s AS TEXT)"),
            vec![TransformKind::Cast]
        );
        assert_eq!(
            kinds("SELECT TRY_CAST(x AS INT) AS k", "CAST(k AS BIGINT)"),
            vec![TransformKind::TryCast]
        );
        assert_eq!(
            kinds("SELECT CAST(x AS VARCHAR) AS s", "COUNT(s)"),
            vec![TransformKind::Aggregation("COUNT".into())]
        );
    }

    /// #2696: how each warehouse binds a read to a `WITH` name that differs
    /// in case or quotes.
    mod with_name_rules {
        use super::*;
        use crate::with_names::{NameRule, NameRules};

        /// DuckDB, and SQL whose warehouse is not known.
        const DUCKDB: ParseDialect = ParseDialect::UNTARGETED;
        /// Unquoted names fold to upper case, unless the session ignores
        /// the case of quoted names (`QUOTED_IDENTIFIERS_IGNORE_CASE`).
        const SNOWFLAKE: ParseDialect = ParseDialect {
            with_names: NameRules::IGNORE_CASE.with(NameRule::UnquotedUpper),
            ..ParseDialect::UNTARGETED
        };
        const POSTGRES: ParseDialect = ParseDialect {
            with_names: NameRules::only(NameRule::UnquotedLower),
            ..ParseDialect::UNTARGETED
        };

        fn lineage(sql: &str, dialect: ParseDialect) -> LineageResult {
            extract_lineage_with(sql, dialect).unwrap()
        }

        fn reads(sql: &str, dialect: ParseDialect) -> TableReads {
            table_reads_with(sql, dialect).unwrap()
        }

        fn names(list: &[&str]) -> Vec<String> {
            list.iter().map(ToString::to_string).collect()
        }

        /// The quoted and unquoted spellings, both ways round. DuckDB reads
        /// the CTE in all four (checked against DuckDB 1.x itself).
        const SPELLINGS: [(&str, &str); 4] = [
            ("orders", "\"orders\""),
            ("orders", "\"ORDERS\""),
            ("\"Orders\"", "orders"),
            ("\"orders\"", "ORDERS"),
        ];

        fn query(cte: &str, read: &str) -> String {
            format!("WITH {cte} AS (SELECT n AS id FROM u) SELECT id FROM {read}")
        }

        #[test]
        fn duckdb_reads_the_cte_whatever_the_case_or_quotes() {
            for (cte, read) in SPELLINGS {
                let sql = query(cte, read);
                let r = lineage(&sql, DUCKDB);
                assert_eq!(r.source_tables[0].binding, TableBinding::Cte, "{sql}");
                assert_eq!(r.columns[0].source_table.as_deref(), Some("u"), "{sql}");
                let found = reads(&sql, DUCKDB);
                assert_eq!(found.tables, names(&["u"]), "{sql}");
                assert!(found.unsure.is_empty(), "{sql}");
            }
        }

        /// Before #2696 a quoted read never matched a `WITH` name. On
        /// DuckDB `"orders"` is the CTE, so it is no read of a table.
        #[test]
        fn a_quoted_read_of_a_cte_resolves() {
            let sql = query("\"orders\"", "\"orders\"");
            for dialect in [DUCKDB, SNOWFLAKE, POSTGRES] {
                let r = lineage(&sql, dialect);
                assert_eq!(r.source_tables[0].binding, TableBinding::Cte);
                assert_eq!(r.columns[0].source_table.as_deref(), Some("u"));
            }
        }

        /// On Snowflake each pair is the CTE or the table, depending on a
        /// session setting: neither one's columns are known.
        #[test]
        fn snowflake_cannot_tell_a_case_or_quote_difference() {
            for (cte, read) in [SPELLINGS[0], SPELLINGS[2]] {
                let sql = query(cte, read);
                let r = lineage(&sql, SNOWFLAKE);
                assert_eq!(r.source_tables[0].binding, TableBinding::Unsure, "{sql}");
                assert_eq!(r.columns[0].source_table, None, "{sql}");
                assert!(r.column_origins.iter().all(Option::is_none), "{sql}");
                let found = reads(&sql, SNOWFLAKE);
                assert_eq!(found.tables, vec!["u".to_string()], "{sql}");
                assert_eq!(found.unsure, vec![read.to_lowercase()], "{sql}");
            }
            // One name under both readings: an unquoted name folds to the
            // quoted upper-case one, and unquoted names fold alike.
            for (cte, read) in [SPELLINGS[1], ("orders", "ORDERS"), ("\"O\"", "o")] {
                let sql = query(cte, read);
                assert_eq!(
                    lineage(&sql, SNOWFLAKE).source_tables[0].binding,
                    TableBinding::Cte,
                    "{sql}"
                );
            }
        }

        /// `"orders"` is folded to `ORDERS` unquoted only: under the default
        /// setting a quoted lower-case CTE and an unquoted read differ.
        #[test]
        fn snowflake_unquoted_read_of_a_quoted_lower_case_cte_is_unsure() {
            let sql = query("\"orders\"", "ORDERS");
            assert_eq!(
                lineage(&sql, SNOWFLAKE).source_tables[0].binding,
                TableBinding::Unsure
            );
        }

        /// PostgreSQL keeps a quoted name's case: `"Orders"` is not `orders`.
        #[test]
        fn postgres_reads_the_table_past_a_quoted_cte_of_another_case() {
            let sql = query("\"Orders\"", "orders");
            let r = lineage(&sql, POSTGRES);
            assert_eq!(r.source_tables[0].binding, TableBinding::Physical);
            let found = reads(&sql, POSTGRES);
            assert_eq!(found.tables, names(&["orders", "u"]));
            assert!(found.unsure.is_empty());
            // An unquoted CTE and a quoted lower-case read are one name.
            let sql = query("orders", "\"orders\"");
            assert_eq!(
                lineage(&sql, POSTGRES).source_tables[0].binding,
                TableBinding::Cte
            );
        }

        /// A star over an unsure read claims no column of either relation.
        #[test]
        fn a_star_over_an_unsure_read_is_unknown() {
            let sql = "WITH \"Orders\" AS (SELECT n AS id FROM u) SELECT * FROM orders";
            let r = lineage(sql, SNOWFLAKE);
            assert!(r.has_star);
            assert_eq!(r.source_tables[0].binding, TableBinding::Unsure);
            assert!(r.source_tables[0].cte_columns.is_empty());
            assert!(r.source_tables[0].derived_sources.is_empty());
            // Through a second CTE: its star is not modelled either.
            let sql = "WITH \"Orders\" AS (SELECT n AS id FROM u), b AS (SELECT * FROM orders) \
                       SELECT * FROM b";
            let r = lineage(sql, SNOWFLAKE);
            assert_eq!(r.source_tables[0].binding, TableBinding::Cte);
            assert!(r.source_tables[0].star_modifiers.unmodelled);
            assert_eq!(reads(sql, SNOWFLAKE).unsure, names(&["orders"]));
        }

        /// #3038: a `WITH` name under every rule, but not which one: no table
        /// is read, and a star over it is unresolved.
        #[test]
        fn a_star_over_some_with_name_is_unresolved() {
            let sql = "WITH orders AS (SELECT 1 AS a) SELECT * FROM \
                       (WITH \"Orders\" AS (SELECT 2 AS b) SELECT * FROM orders) AS d";
            let found = reads(sql, SNOWFLAKE);
            assert!(found.tables.is_empty(), "{found:?}");
            assert!(found.unsure.is_empty(), "{found:?}");
            let result = extract_lineage_with(sql, SNOWFLAKE).unwrap();
            let read = &result.source_tables[0];
            assert!(read.star_modifiers.unmodelled, "{read:?}");
        }

        /// #3038: the same read inside a `WITH` body leaves that body's star
        /// unresolved, and no candidate's column is claimed: not with both
        /// names in one clause, not with the newer one in a nested clause,
        /// and not beside a relation whose columns are known.
        #[test]
        fn a_with_body_star_over_some_with_name_is_unresolved() {
            for body in [
                "SELECT * FROM orders",
                "SELECT * FROM (SELECT * FROM orders) AS d",
                "SELECT * FROM orders CROSS JOIN k",
            ] {
                for with in [
                    format!("\"Orders\" AS (SELECT b AS id FROM u), b AS ({body})"),
                    format!("b AS (WITH \"Orders\" AS (SELECT b AS id FROM u) {body})"),
                ] {
                    let sql = |select: &str| {
                        format!(
                            "WITH k AS (SELECT id FROM w), \
                             orders AS (SELECT a AS id FROM t), {with} SELECT {select} FROM b"
                        )
                    };
                    let star = lineage(&sql("*"), SNOWFLAKE);
                    let read = &star.source_tables[0];
                    assert_eq!(read.binding, TableBinding::Cte, "{with}");
                    assert!(read.star_modifiers.unmodelled, "{with}: {read:?}");
                    assert!(read.cte_columns.is_empty(), "{with}: {read:?}");
                    assert!(read.derived_sources.is_empty(), "{with}: {read:?}");
                    let named = lineage(&sql("id"), SNOWFLAKE);
                    assert_eq!(named.columns[0].source_table, None, "{with}");
                }
            }
        }

        /// A `WITH` body's star reads the body's own `WITH` name, not an
        /// outer one of the same name, and one only the body declares.
        #[test]
        fn a_with_body_star_reads_the_bodys_own_with_name() {
            let own = "b AS (WITH x AS (SELECT p + q AS id, 1 AS one FROM u) SELECT * FROM x)";
            for sql in [
                format!("WITH x AS (SELECT a AS id FROM t), {own} SELECT * FROM b"),
                format!("WITH {own} SELECT * FROM b"),
            ] {
                let r = lineage(&sql, DUCKDB);
                let read = &r.source_tables[0];
                assert!(!read.star_modifiers.unmodelled, "{sql}");
                let columns: Vec<_> = read
                    .cte_columns
                    .iter()
                    .map(|c| {
                        (
                            c.target_column.as_str(),
                            c.source_table.as_deref(),
                            c.source_column.as_str(),
                        )
                    })
                    .collect();
                assert_eq!(
                    columns,
                    [
                        ("id", Some("u"), "p"),
                        ("id", Some("u"), "q"),
                        ("one", None, "one")
                    ],
                    "{sql}"
                );
            }
        }

        /// An unsure read is listed at any depth, and never as a table.
        #[test]
        fn unsure_reads_are_listed_at_every_depth() {
            let cases = [
                // Expression sub-query.
                "SELECT id FROM t WHERE id IN \
                 (WITH \"o\" AS (SELECT 1 AS id) SELECT id FROM o)",
                // Derived table.
                "SELECT id FROM (WITH \"o\" AS (SELECT 1 AS id) SELECT id FROM o) AS d, t",
                // Parenthesised join.
                "WITH \"o\" AS (SELECT 1 AS id) SELECT t.id FROM (t JOIN o ON t.id = o.id)",
                // Inside another CTE's body.
                "WITH \"o\" AS (SELECT 1 AS id), b AS (SELECT id FROM o) \
                 SELECT b.id FROM b, t",
                // `TABLE o` in a set operation (#2771).
                "WITH \"o\" AS (SELECT 1 AS id) SELECT id FROM t UNION ALL TABLE o",
                // A second branch of a set operation.
                "WITH \"o\" AS (SELECT 1 AS id) SELECT id FROM t UNION ALL SELECT id FROM o",
            ];
            for sql in cases {
                let found = reads(sql, SNOWFLAKE);
                assert_eq!(found.tables, names(&["t"]), "{sql}");
                assert_eq!(found.unsure, names(&["o"]), "{sql}");
                // DuckDB: the CTE, read by nobody outside the query.
                let found = reads(sql, DUCKDB);
                assert_eq!(found.tables, names(&["t"]), "{sql}");
                assert!(found.unsure.is_empty(), "{sql}");
                // PostgreSQL: `o` folds to `"o"`, the CTE.
                let found = reads(sql, POSTGRES);
                assert_eq!(found.tables, names(&["t"]), "{sql}");
                assert!(found.unsure.is_empty(), "{sql}");
                // PostgreSQL past `"O"`: the table `o`.
                let sql = sql.replace("\"o\"", "\"O\"");
                let found = reads(&sql, POSTGRES);
                assert_eq!(found.tables, names(&["o", "t"]), "{sql}");
                assert!(found.unsure.is_empty(), "{sql}");
            }
        }

        /// A qualifier loses its quotes, so with both `"Orders"` (the CTE)
        /// and `orders` (a table, on PostgreSQL) in `FROM` it names neither
        /// for sure.
        #[test]
        fn a_qualifier_that_can_name_two_relations_is_unknown() {
            let sql = "WITH \"Orders\" AS (SELECT n AS id FROM u) \
                       SELECT orders.id FROM \"Orders\" CROSS JOIN orders";
            let r = lineage(sql, POSTGRES);
            assert_eq!(r.source_tables[0].binding, TableBinding::Cte);
            assert_eq!(r.source_tables[1].binding, TableBinding::Physical);
            assert_eq!(r.columns[0].source_table, None, "{:?}", r.columns);
        }

        /// An aliased relation is named by its alias only, in either
        /// relation order. On PostgreSQL `orders` is the table and `"Orders"`
        /// the CTE; on DuckDB both are the CTE.
        #[test]
        fn an_aliased_relation_is_not_named_by_its_name() {
            const CTE: &str = "WITH \"Orders\" AS (SELECT n AS id FROM u) ";
            /// (select list, relations, origin on PostgreSQL, origin on DuckDB)
            type Shape = (
                &'static str,
                [&'static str; 2],
                Option<&'static str>,
                Option<&'static str>,
            );
            let shapes: [Shape; 7] = [
                (
                    "\"Orders\".id",
                    ["orders AS o", "\"Orders\""],
                    Some("u"),
                    Some("u"),
                ),
                (
                    "o.id",
                    ["orders AS o", "\"Orders\""],
                    Some("orders"),
                    Some("u"),
                ),
                ("c.id", ["orders", "\"Orders\" AS c"], Some("u"), Some("u")),
                (
                    "orders.id",
                    ["orders", "\"Orders\" AS c"],
                    Some("orders"),
                    Some("u"),
                ),
                // The qualifier has lost its quotes: it may name either one.
                ("\"Orders\".id", ["orders", "\"Orders\""], None, None),
                ("orders.id", ["main.orders", "\"Orders\""], None, None),
                // Two aliases: each names its own relation.
                (
                    "c.id",
                    ["orders AS o", "\"Orders\" AS c"],
                    Some("u"),
                    Some("u"),
                ),
            ];
            for (select, relations, on_postgres, on_duckdb) in shapes {
                for [first, second] in [relations, [relations[1], relations[0]]] {
                    let sql = format!("{CTE}SELECT {select} FROM {first} CROSS JOIN {second}");
                    for (dialect, expected) in [(POSTGRES, on_postgres), (DUCKDB, on_duckdb)] {
                        let r = lineage(&sql, dialect);
                        assert_eq!(
                            r.columns[0].source_table.as_deref(),
                            expected,
                            "{sql} on {:?}: {:?} {:?}",
                            dialect.with_names,
                            r.columns,
                            r.source_tables
                        );
                    }
                }
            }
        }

        /// A read of the `WITH` name and a read of the table of the same name
        /// stay two edges: the dedup of one column keeps their bindings
        /// apart. On DuckDB both are the CTE, one edge.
        #[test]
        fn a_with_name_and_a_table_of_its_name_are_two_reads() {
            let sql = "WITH \"Orders\" AS (SELECT n AS id FROM u) \
                       SELECT COALESCE(\"Orders\".id, o.id) AS id \
                       FROM orders AS o CROSS JOIN \"Orders\"";
            let r = lineage(sql, POSTGRES);
            let origins: Vec<_> = r
                .columns
                .iter()
                .map(|c| (c.source_table.as_deref(), c.source_column.as_str()))
                .collect();
            assert_eq!(origins, [(Some("u"), "n"), (Some("orders"), "id")]);
            let r = lineage(sql, DUCKDB);
            let origins: Vec<_> = r
                .columns
                .iter()
                .map(|c| (c.source_table.as_deref(), c.source_column.as_str()))
                .collect();
            assert_eq!(origins, [(Some("u"), "n")], "{:?}", r.columns);
        }
    }

    /// `FROM u AS k(z)` renames a column of `u` that lineage cannot name, so
    /// `z` traces to no source. A name the list leaves alone still does
    /// (#3197).
    #[test]
    fn a_listed_name_of_a_table_alias_traces_to_no_source() {
        let sql = "SELECT k.z, k.w, Z AS up FROM u AS k(z) WHERE k.z > 0 AND k.w > 0 \
                   ORDER BY z LIMIT 1";
        let r = extract_lineage(sql).unwrap();
        let origins: Vec<_> = r
            .columns
            .iter()
            .map(|c| (c.source_table.as_deref(), c.target_column.as_str()))
            .collect();
        assert_eq!(origins, [(None, "z"), (Some("u"), "w"), (None, "up")]);
        assert_eq!(r.source_tables[0].column_list, ["z"]);
        assert!(
            r.row_selection
                .iter()
                .filter(|edge| edge.source_column.eq_ignore_ascii_case("z"))
                .all(|edge| edge.source_table.is_none()),
            "{:?}",
            r.row_selection
        );
    }
}

/// #3183: a column qualifier that two relations answer to ignoring case.
#[cfg(test)]
mod shared_name_tests {
    use super::*;
    use crate::with_names::NameRule;

    const POSTGRES: NameRules = NameRules::only(NameRule::UnquotedLower);
    const SNOWFLAKE: NameRules = NameRules::IGNORE_CASE.with(NameRule::UnquotedUpper);
    const REDSHIFT: NameRules = NameRules::IGNORE_CASE.with(NameRule::UnquotedLower);

    /// The tables the value edges, then the row-selection edges, name.
    fn tables(sql: &str, rules: NameRules) -> (Vec<String>, Vec<String>) {
        let dialect = ParseDialect {
            with_names: rules,
            ..ParseDialect::UNTARGETED
        };
        let result = extract_lineage_with(sql, dialect).unwrap();
        let name = |t: &Option<String>| t.clone().unwrap_or_default();
        (
            result
                .columns
                .iter()
                .map(|c| name(&c.source_table))
                .collect(),
            result
                .row_selection
                .iter()
                .map(|r| name(&r.source_table))
                .collect(),
        )
    }

    fn check(sql: &str, rules: NameRules, value: &[&str], rows: &[&str]) {
        let (got_value, got_rows) = tables(sql, rules);
        assert_eq!(got_value, value, "value edges of {sql} under {rules:?}");
        assert_eq!(got_rows, rows, "row edges of {sql} under {rules:?}");
    }

    /// Every row-selection edge names the relation the warehouse reads, in
    /// either order and for each kind of relation: what two distinct aliases
    /// give.
    #[test]
    fn a_row_selection_edge_reads_the_alias_the_warehouse_names() {
        const WITH: &str = "WITH c AS (SELECT a, b, k FROM t3) ";
        const RELATIONS: [&str; 3] = ["t1", "c", "(SELECT a, b, k FROM t4)"];
        // The spelling of the two aliases, per rules.
        for (rules, quoted, plain) in [
            (POSTGRES, "\"O\"", "o"),
            (REDSHIFT, "\"O\"", "o"),
            (SNOWFLAKE, "\"o\"", "o"),
        ] {
            for left in RELATIONS {
                for right in RELATIONS {
                    let sql = |l: &str, r: &str| {
                        format!(
                            "{WITH}SELECT 1 AS x FROM {left} AS {l} JOIN {right} AS {r} \
                             ON {l}.k = {r}.a WHERE {l}.a = 1 GROUP BY {r}.b, {l}.b \
                             ORDER BY {r}.k LIMIT 1"
                        )
                    };
                    // Redshift may keep or drop the case of a quoted name.
                    let names: &[(&str, &str)] = if rules == REDSHIFT {
                        &[]
                    } else {
                        &[(quoted, plain), (plain, quoted)]
                    };
                    for (l, r) in names {
                        assert_eq!(
                            tables(&sql(l, r), rules).1,
                            tables(&sql("p", "q"), rules).1,
                            "{} under {rules:?}",
                            sql(l, r)
                        );
                    }
                }
            }
        }
        for from in [
            "t1 AS \"O\" CROSS JOIN t2 AS o",
            "t2 AS o CROSS JOIN t1 AS \"O\"",
        ] {
            let sql = format!("SELECT 1 AS x FROM {from} WHERE O.b = 1");
            check(&sql, REDSHIFT, &[""], &["t2"]);
        }
    }

    #[test]
    fn a_using_column_and_an_order_key_read_the_named_alias() {
        check(
            "SELECT 1 AS x FROM t1 AS \"O\" JOIN t2 AS o USING (k)",
            POSTGRES,
            &[""],
            &["t2", "t1"],
        );
        check(
            "SELECT 1 AS x FROM t1 AS \"O\" CROSS JOIN t2 AS o ORDER BY \"O\".k LIMIT 1",
            POSTGRES,
            &[""],
            &["t1"],
        );
    }

    /// A value edge moves only to the last relation of the name, the one
    /// type inference reads.
    #[test]
    fn a_value_edge_reads_the_named_relation_when_it_is_the_last() {
        const WITH: &str = "WITH c AS (SELECT a FROM t2) ";
        for (sql, value) in [
            (
                format!("{WITH}SELECT o.a FROM t1 AS \"O\" CROSS JOIN c AS o"),
                "t2",
            ),
            ("SELECT O.a FROM t1 AS \"O\" CROSS JOIN o".to_string(), "o"),
        ] {
            check(&sql, POSTGRES, &[value], &[]);
        }
    }

    /// Any other value edge is what it was. Type inference reads the last
    /// relation, so an edge to an earlier one would prove a guessed nullable
    /// bit (#3196).
    #[test]
    fn any_other_value_edge_reads_as_before() {
        for (sql, value) in [
            ("SELECT o.a FROM t2 AS o CROSS JOIN t1 AS \"O\"", "t1"),
            ("SELECT \"O\".a FROM t1 AS \"O\" CROSS JOIN t2 AS o", "t2"),
            (
                "SELECT \"O\".a FROM t1 AS \"O\" CROSS JOIN (SELECT a FROM t2) AS o",
                "(subquery)",
            ),
            // The last relation is named, but the earlier one may be a guess.
            (
                "WITH c AS (SELECT a FROM t2) SELECT o.a FROM c AS \"O\" CROSS JOIN t1 AS o",
                "t2",
            ),
            // One read of the item is of the earlier relation.
            (
                "SELECT o.a + \"O\".a AS s FROM t1 AS \"O\" CROSS JOIN t2 AS o",
                "t2",
            ),
            // Inference does not merge a quoted table name with an alias.
            (
                "SELECT \"O\".a FROM raw.t2 AS o CROSS JOIN raw.\"O\"",
                "raw.t2",
            ),
            // Inference reads the relations of the parenthesised join last.
            (
                "WITH c AS (SELECT a FROM t2) SELECT ab.a FROM t1 AS \"AB\" CROSS JOIN c AS ab \
                 CROSS JOIN (t3 AS \"Ab\" CROSS JOIN t4)",
                "c",
            ),
        ] {
            check(sql, POSTGRES, &[value], &[]);
        }
    }

    #[test]
    fn two_aliases_of_one_table_stay_one_read() {
        check(
            "SELECT o.a + \"O\".a AS s FROM t1 AS \"O\" CROSS JOIN t1 AS o",
            POSTGRES,
            &["t1"],
            &[],
        );
    }

    /// A function over both aliases of one table reads one column, as it
    /// does under two distinct aliases.
    #[test]
    fn a_function_over_two_aliases_of_one_table_reads_one_column() {
        let transforms = |first: &str, second: &str| {
            let sql = format!(
                "SELECT coalesce({first}.a, {second}.a) AS s \
                 FROM t1 AS {first} CROSS JOIN t1 AS {second}"
            );
            let dialect = ParseDialect {
                with_names: POSTGRES,
                ..ParseDialect::UNTARGETED
            };
            let result = extract_lineage_with(&sql, dialect).unwrap();
            result
                .columns
                .into_iter()
                .map(|c| c.transform)
                .collect::<Vec<_>>()
        };
        assert_eq!(transforms("o", "\"O\""), transforms("p", "q"));
    }

    /// A named sub-query read inside a `WITH` body traces to no table, as it
    /// does under a name of its own.
    #[test]
    fn a_sub_query_read_in_a_with_body_traces_to_no_table() {
        for alias in ["o", "p"] {
            let sql = format!(
                "WITH w AS (SELECT {alias}.a FROM (SELECT a FROM t2) AS {alias} \
                 CROSS JOIN t1 AS \"O\") SELECT a FROM w"
            );
            check(&sql, POSTGRES, &[""], &[]);
        }
    }

    /// Where the rules do not tell the two names apart, the query is not
    /// valid SQL there, and the answer stays what it was: the last alias.
    #[test]
    fn a_name_the_rules_do_not_settle_reads_as_before() {
        for rules in [
            NameRules::IGNORE_CASE,
            NameRules::only(NameRule::IgnoreAsciiCase),
        ] {
            check(
                "SELECT o.a FROM t1 AS \"O\" CROSS JOIN t2 AS o",
                rules,
                &["t2"],
                &[],
            );
        }
        check(
            "SELECT o.a FROM t1 AS \"O\" CROSS JOIN t2 AS o",
            SNOWFLAKE,
            &["t2"],
            &[],
        );
    }

    #[test]
    fn a_marked_qualifier_never_leaves_the_extractor() {
        let result = extract_lineage_with(
            "WITH c AS (SELECT * FROM u) SELECT o.a, \"O\".b FROM t1 AS \"O\" \
             CROSS JOIN c AS o GROUP BY o.a, \"O\".b",
            ParseDialect {
                with_names: POSTGRES,
                ..ParseDialect::UNTARGETED
            },
        )
        .unwrap();
        let json = serde_json::to_string(&result).unwrap();
        assert!(!json.contains("\\u0000"), "{json}");
    }
}
