//! Whitelist completeness check for the simple FROM/JOIN source walk.
//!
//! [`lineage_is_provably_complete`] returns `true` only when a model's SQL is a
//! shape for which the plain FROM/JOIN table enumeration in
//! [`crate::lineage::extract_lineage`] is *guaranteed* to surface **every**
//! upstream source. It is the gate-local fail-safe that keeps the
//! `--skip-unchanged` model-skip gate from proving "upstream unchanged" against
//! sources the lineage walk silently dropped.
//!
//! # Why this exists
//!
//! `extract_lineage`'s `source_tables` holds only the top-level `FROM`/`JOIN`
//! relations, recording non-`Table` table-factors as either the opaque
//! `(subquery)` marker (for a derived table) or nothing at all (Pivot, Unpivot,
//! Unnest, table functions, JSON tables, nested joins — its `_ => {}` arm).
//!
//! Since #1867 it does descend into derived tables and `WITH` bodies, carrying
//! what it finds on `LineageResult::nested_sources`. That is a **widening, not
//! completeness**, and this gate must not be relaxed for it. Expression
//! sub-queries (`WHERE … IN (SELECT …)`, scalar sub-queries) are now read too.
//! Still not reached: a sub-query inside a table function or other table
//! factor the extractor does not read, and any body that is a set operation (`extract_query_lineage`
//! returns `Err` for `SetExpr::SetOperation`, so a `UNION` CTE body is skipped
//! entirely). Partial coverage that reads as complete is exactly the silent
//! staleness this gate exists to prevent.
//!
//! So for anything but a plain single `SELECT` over bare tables, the source set
//! can be **incomplete** — and an incomplete-but-non-empty (or empty) source set
//! would let the gate skip a model whose true upstream actually moved. That is
//! silent production staleness, the worst failure the gate exists to prevent.
//!
//! Rather than make `extract_lineage` recurse (it feeds dependency derivation
//! and the lineage/Inspector surfaces, which have different needs), this check
//! stays contained to the skip-gate decision: if the model is not provably
//! simple, the gate forces a build.
//!
//! # The whitelist (allow only known-simple; build on anything else)
//!
//! `true` IFF **all** hold:
//!
//! - the statement parses to a single plain `SELECT` query — a `Query` whose
//!   body is `SetExpr::Select`, **not** a set operation (`UNION`/`INTERSECT`/
//!   `EXCEPT`);
//! - the query carries no CTEs (`WITH` is `None`/empty);
//! - **every** table-factor reachable in `FROM` and every `JOIN` is a bare
//!   `TableFactor::Table` (rejecting `Derived`, `Pivot`, `Unpivot`, `Unnest`,
//!   `Function`, `TableFunction`, `JsonTable`, `NestedJoin`, and any future
//!   variant);
//! - there is **no** sub-query anywhere in the statement — not in the
//!   projection, `WHERE`, `HAVING`, `GROUP BY`, a qualifier, a function
//!   argument, or as a FROM-derived table.
//!
//! The sub-query rule is enforced *structurally*, by counting `Query` nodes:
//! the whole statement must contain exactly one (the root). Every sub-query of
//! any kind — a derived table, an `IN (…)` / `EXISTS (…)` / scalar sub-select,
//! a sub-query passed as a function argument (`ARRAY(SELECT …)`), or a set-op
//! branch — introduces an additional `Query` node that the derived `Visit`
//! walk reaches. Counting nodes therefore catches sub-queries an explicit
//! `Expr`-variant blacklist would miss (e.g. `FunctionArguments::Subquery`),
//! which is exactly the silent-staleness class this guard closes.
//!
//! This is a **whitelist**: an unparseable body, an unrecognised future
//! construct, or anything not positively matched returns `false` ⇒ the caller
//! builds. A false "incomplete" verdict costs at most a redundant rebuild; a
//! false "complete" verdict could let the gate skip on stale data.

use crate::dialect::ParseDialect;
use std::ops::ControlFlow;

use sqlparser::ast::{
    Cte, Expr, FunctionArg, FunctionArgExpr, FunctionArguments, Ident, ObjectNamePart, Query,
    SetExpr, Statement, TableFactor, ValueWithSpan, Visit, Visitor,
};

use crate::parser::parse_single_statement_with;
use crate::with_names::{NameRules, WithNames, WithRead};

/// Returns `true` iff the plain FROM/JOIN table walk is *guaranteed* to
/// enumerate every upstream source of `sql` — i.e. `sql` is a single plain
/// `SELECT` over bare tables with no CTEs and no sub-queries anywhere.
///
/// Fail-safe: an un-parseable body, a non-`SELECT` statement, a set operation,
/// a CTE, a non-bare table-factor, or any embedded sub-query returns `false`.
/// The caller must treat `false` as "lineage may be incomplete — do not trust
/// the enumerated source set", not merely "is complex".
#[must_use]
pub fn lineage_is_provably_complete(sql: &str, dialect: ParseDialect) -> bool {
    let Ok(statement) = parse_single_statement_with(sql, dialect) else {
        return false;
    };
    let Statement::Query(query) = &statement else {
        // Only SELECT/query bodies are model SQL; anything else is out of
        // scope and treated conservatively.
        return false;
    };

    // Top-level structure: a plain SELECT body (reject set operations, which do
    // not add a nested Query node and so are invisible to the count) and no
    // CTEs.
    if !matches!(query.body.as_ref(), SetExpr::Select(_)) {
        return false;
    }
    if query.with.is_some() {
        return false;
    }

    // Structural walk: exactly one Query node (the root — no sub-queries of any
    // kind), and every table-factor a bare `Table`.
    let mut visitor = CompletenessVisitor {
        query_count: 0,
        complex_factor: false,
    };
    let _: ControlFlow<()> = statement.visit(&mut visitor);
    visitor.query_count == 1 && !visitor.complex_factor
}

/// Counts `Query` nodes (must be exactly one) and trips `complex_factor` on the
/// first table-factor that is not a bare [`TableFactor::Table`].
struct CompletenessVisitor {
    query_count: usize,
    complex_factor: bool,
}

impl Visitor for CompletenessVisitor {
    type Break = ();

    fn pre_visit_query(&mut self, _query: &Query) -> ControlFlow<()> {
        self.query_count += 1;
        ControlFlow::Continue(())
    }

    fn pre_visit_table_factor(&mut self, table_factor: &TableFactor) -> ControlFlow<()> {
        // Whitelist: only a bare table reference is enumerable by the plain
        // FROM/JOIN walk. Everything else (Derived, Pivot, Unpivot, Unnest,
        // Function/LATERAL FLATTEN, TableFunction, JsonTable, NestedJoin, and
        // any future variant) hides or omits its sources.
        //
        // A table-valued-function call (`UNNEST(...)`, `generate_series(...)`,
        // a LATERAL `FLATTEN(...)`) parses under the engine dialect as a
        // `TableFactor::Table` whose `args` is `Some(...)` — its real inputs
        // live in the function arguments, not in the table name, so the plain
        // walk records only the bare function name. Require `args.is_none()`
        // to reject these while still accepting a regular table reference.
        let bare_table = matches!(table_factor, TableFactor::Table { args: None, .. });
        if !bare_table {
            self.complex_factor = true;
            return ControlFlow::Break(());
        }
        ControlFlow::Continue(())
    }
}

/// The reads [`containment_read_set`] lists.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct ContainmentReads {
    /// Reads that are a table on every warehouse the model runs on.
    pub tables: Vec<String>,
    /// One-part reads that are a table on some warehouses or settings and a
    /// `WITH` name on others (#2696). Whoever orders by them should treat
    /// them as a weaker guess than a bare read.
    pub unsure: Vec<String>,
}

/// Every table `sql` reads, for failure containment only, or `None` when the
/// read set cannot be listed (#2737).
///
/// Wider than [`lineage_is_provably_complete`], which the skip gate, backfill
/// and the defer edges keep. The walk visits every table factor in the
/// statement: the `FROM` and every `JOIN`, `WITH` bodies, derived tables,
/// parenthesised joins, both branches of every set operation, and every
/// expression sub-query. Each bare table (`TableFactor::Table` with no
/// arguments) is a read, listed as the SQL spells it: the caller knows whether
/// the warehouse matches names by exact spelling (#3230).
///
/// A one-part name that reads a `WITH` name in scope, on every warehouse
/// `dialect` stands for ([`ParseDialect::with_names`], #2696), is a reference
/// to that CTE, not a read, even when which `WITH` name is not known. The
/// scope follows SQL: a CTE body sees the CTEs
/// declared before it; the query body, its sub-queries and its derived tables
/// see every CTE of the clause. A name that is the CTE on some warehouses and
/// a table on others stays a read, listed in [`ContainmentReads::unsure`].
/// Any doubt keeps the read: an extra read can only withhold a model, a
/// missing one could let it build on stale output.
///
/// `None` (fail closed) when:
///
/// - the SQL does not parse, or is not a query;
/// - any table factor is not a bare table, a derived table or a
///   parenthesised join (a table function, `PIVOT`, `UNPIVOT`, `UNNEST`, a
///   JSON table, any future variant);
/// - a table name has a part that is not a plain identifier
///   (`IDENTIFIER('t')`), or a part in single quotes (`FROM 't'`, which
///   DuckDB reads as table `t`);
/// - any `WITH` clause is `WITH RECURSIVE`: warehouses bind a recursive
///   body's own name differently (DuckDB reads the physical table in the
///   anchor and the CTE in the recursive term), so the read set is not
///   listed;
/// - any query body is `TABLE t` or a DML form.
#[must_use]
pub fn containment_read_set(sql: &str, dialect: ParseDialect) -> Option<ContainmentReads> {
    let Ok(statement) = parse_single_statement_with(sql, dialect) else {
        return None;
    };
    if !matches!(statement, Statement::Query(_)) {
        return None;
    }
    let mut visitor = ReadSetVisitor::new(dialect.with_names, false);
    let _: ControlFlow<()> = statement.visit(&mut visitor);
    (!visitor.unlistable).then(|| visitor.into_reads())
}

/// Every table `query` may read, as far as the SQL text shows it (#3387).
///
/// The walk of [`containment_read_set`], which goes on where that one gives
/// up. It is for a count of what a change reaches: an extra read costs a
/// review, a missing one hides a reader. So it also lists:
///
/// - a table name in a string: `IDENTIFIER('t')`, `TABLE('t')`,
///   `query_table('t')`, `table_changes('t', 1)`, `FROM 't'`;
/// - `TABLE t` as a query body, and `TABLE(t)` as a function argument;
/// - a `WITH RECURSIVE` name that its own first branch reads. DuckDB reads the
///   table of that name there.
///
/// A name that the text does not show, such as `IDENTIFIER($1)`, is not
/// listed. The result is not a proof that the query reads nothing else.
pub(crate) fn possible_read_set(query: &Query, rules: NameRules) -> ContainmentReads {
    let mut visitor = ReadSetVisitor::new(rules, true);
    let _: ControlFlow<()> = query.visit(&mut visitor);
    visitor.into_reads()
}

/// One `Query` node on the walk: the CTE names its table factors see, and
/// its own `WITH` clause, to scope its children.
struct ReadSetFrame {
    /// The CTE names visible to this query's own body.
    scope: WithNames<()>,
    /// This query's CTE bodies, by address, with the names each body sees.
    cte_scopes: Vec<(*const Query, WithNames<()>)>,
}

struct ReadSetVisitor {
    /// How the warehouses compare a read with a `WITH` name.
    rules: NameRules,
    frames: Vec<ReadSetFrame>,
    reads: ContainmentReads,
    unlistable: bool,
    /// Go on past a form that cannot be listed in full
    /// ([`possible_read_set`]).
    keep_going: bool,
    /// Walking the first branch of a recursive `WITH` body a second time. The
    /// bodies nested in it are not walked twice again, so the work stays in
    /// proportion to the nesting; a read of their own name counts as a table.
    in_anchor: bool,
}

impl ReadSetVisitor {
    fn new(rules: NameRules, keep_going: bool) -> Self {
        Self {
            rules,
            frames: Vec::new(),
            reads: ContainmentReads::default(),
            unlistable: false,
            keep_going,
            in_anchor: false,
        }
    }

    fn into_reads(self) -> ContainmentReads {
        let mut reads = self.reads;
        for list in [&mut reads.tables, &mut reads.unsure] {
            list.sort();
            list.dedup();
        }
        reads
    }

    fn refuse(&mut self) -> ControlFlow<()> {
        self.unlistable = true;
        if self.keep_going {
            ControlFlow::Continue(())
        } else {
            ControlFlow::Break(())
        }
    }

    /// Record the read of the one-part name `written` as `listed`, unless it is
    /// a `WITH` name in scope.
    fn read_bare(&mut self, written: &str, listed: &str) {
        let found = self
            .frames
            .last()
            .map_or(WithRead::NotACte, |frame| frame.scope.get(written));
        match found {
            WithRead::Cte(_) | WithRead::SomeCte => {}
            WithRead::NotACte => self.reads.tables.push(listed.to_string()),
            WithRead::Unsure => self.reads.unsure.push(listed.to_string()),
        }
    }

    /// Record each `TABLE t` among the set operands of `body`.
    fn read_table_bodies(&mut self, body: &SetExpr) {
        match body {
            SetExpr::SetOperation { left, right, .. } => {
                self.read_table_bodies(left);
                self.read_table_bodies(right);
            }
            SetExpr::Table(table) => match (&table.schema_name, &table.table_name) {
                (Some(schema), Some(name)) => self.reads.tables.push(format!("{schema}.{name}")),
                (None, Some(name)) => {
                    let name = name.to_string();
                    self.read_bare(&name, &name);
                }
                (_, None) => {}
            },
            _ => {}
        }
    }

    /// Record each table that `args` name, for a function that
    /// [`names_a_table`]: in a string, or as `query_table(orders)`.
    fn read_named(&mut self, args: &[FunctionArg]) {
        for arg in args {
            if let FunctionArg::Unnamed(FunctionArgExpr::Expr(Expr::Identifier(table))) = arg {
                let table = table.to_string();
                self.read_bare(&table, &table);
            }
            self.read_strings(arg);
        }
    }

    /// Record each table that `node` names in a string. A `WITH` name there is
    /// recorded too: only some warehouses look one up.
    fn read_strings<T: Visit>(&mut self, node: &T) {
        struct Strings<'a>(&'a mut Vec<String>);
        impl Visitor for Strings<'_> {
            type Break = ();
            fn pre_visit_value(&mut self, value: &ValueWithSpan) -> ControlFlow<()> {
                self.0.extend(value.clone().into_string());
                ControlFlow::Continue(())
            }
        }
        let _ = node.visit(&mut Strings(&mut self.reads.tables));
    }

    /// Walk what the recursive `WITH` body `cte` reads before its name is
    /// bound: the first branch of its set operation, or all of it.
    /// `outside` is what the body sees besides its own name.
    fn read_anchor(&mut self, cte: &Cte, outside: &WithNames<()>) {
        let mut anchor = cte.query.as_ref().clone();
        if let SetExpr::SetOperation { left, .. } = anchor.body.as_ref() {
            anchor.body = left.clone();
        }
        let mut visitor = Self::new(self.rules, true);
        visitor.in_anchor = true;
        visitor.frames.push(ReadSetFrame {
            scope: outside.clone(),
            cte_scopes: Vec::new(),
        });
        let _: ControlFlow<()> = anchor.visit(&mut visitor);
        self.reads.tables.extend(visitor.reads.tables);
        self.reads.unsure.extend(visitor.reads.unsure);
    }
}

/// Whether a table function named `name` reads the table that its argument
/// names.
fn names_a_table(name: &Ident) -> bool {
    ["identifier", "query_table", "table_changes"]
        .iter()
        .any(|function| name.value.eq_ignore_ascii_case(function))
}

/// Whether a query body, through its set operations, holds only forms the
/// table-factor walk lists: `SELECT`, `VALUES` and nested queries.
fn body_is_listable(body: &SetExpr) -> bool {
    match body {
        SetExpr::Select(_) | SetExpr::Values(_) | SetExpr::Query(_) => true,
        SetExpr::SetOperation { left, right, .. } => {
            body_is_listable(left) && body_is_listable(right)
        }
        _ => false,
    }
}

impl Visitor for ReadSetVisitor {
    type Break = ();

    fn pre_visit_query(&mut self, query: &Query) -> ControlFlow<()> {
        if !body_is_listable(&query.body) && self.refuse().is_break() {
            return ControlFlow::Break(());
        }
        // The names this query sees from outside: a CTE body of the parent
        // sees the parent's earlier CTEs; anything else under the parent
        // sees all of them.
        let address: *const Query = query;
        let outer = match self.frames.last() {
            None => WithNames::new(self.rules),
            Some(parent) => parent
                .cte_scopes
                .iter()
                .find(|(body, _)| *body == address)
                .map_or_else(|| parent.scope.clone(), |(_, seen)| seen.clone()),
        };
        let mut scope = outer.clone();
        let mut cte_scopes = Vec::new();
        if let Some(with) = &query.with {
            // A recursive body's own name binds to the CTE or to the table
            // depending on the warehouse and the branch: fail closed.
            if with.recursive && self.refuse().is_break() {
                return ControlFlow::Break(());
            }
            let mut declared = outer;
            for cte in &with.cte_tables {
                let mut seen = declared.clone();
                if with.recursive {
                    // Inside an anchor the name is left unbound instead: its
                    // own anchor may read the table, and a second walk at
                    // each level would multiply.
                    if !self.in_anchor {
                        self.read_anchor(cte, &seen);
                        seen.insert(&cte.alias.name, ());
                    }
                }
                cte_scopes.push((std::ptr::from_ref(cte.query.as_ref()), seen));
                declared.insert(&cte.alias.name, ());
            }
            scope = declared;
        }
        self.frames.push(ReadSetFrame { scope, cte_scopes });
        self.read_table_bodies(&query.body);
        ControlFlow::Continue(())
    }

    fn post_visit_query(&mut self, _query: &Query) -> ControlFlow<()> {
        self.frames.pop();
        ControlFlow::Continue(())
    }

    /// `my_function(TABLE(orders))` passes a table as an argument (Databricks).
    fn pre_visit_expr(&mut self, expr: &Expr) -> ControlFlow<()> {
        if self.keep_going
            && let Expr::Function(function) = expr
            && function.name.to_string().eq_ignore_ascii_case("table")
            && let FunctionArguments::List(list) = &function.args
            && let [FunctionArg::Unnamed(FunctionArgExpr::Expr(Expr::Identifier(table)))] =
                list.args.as_slice()
        {
            let table = table.to_string();
            self.read_bare(&table, &table);
        }
        ControlFlow::Continue(())
    }

    fn pre_visit_table_factor(&mut self, table_factor: &TableFactor) -> ControlFlow<()> {
        match table_factor {
            TableFactor::Table {
                name, args: None, ..
            } => {
                for part in &name.0 {
                    let listable = match part {
                        // A single-quoted name (`FROM 'bad'`) is a table read
                        // in DuckDB, but its quotes do not fold like an
                        // identifier's: fail closed.
                        ObjectNamePart::Identifier(ident) => ident.quote_style != Some('\''),
                        ObjectNamePart::Function(function) => {
                            if name.0.len() == 1 && names_a_table(&function.name) {
                                self.read_named(&function.args);
                            }
                            return self.refuse();
                        }
                    };
                    if !listable && self.refuse().is_break() {
                        return ControlFlow::Break(());
                    }
                }
                let written = name.to_string();
                match name.0.as_slice() {
                    [ObjectNamePart::Identifier(ident)] if ident.quote_style == Some('\'') => {
                        self.read_bare(&written, &ident.value);
                    }
                    [_] => self.read_bare(&written, &written),
                    _ => self.reads.tables.push(written),
                }
                ControlFlow::Continue(())
            }
            TableFactor::Derived { .. } | TableFactor::NestedJoin { .. } => {
                ControlFlow::Continue(())
            }
            TableFactor::Table {
                name,
                args: Some(args),
                ..
            } => {
                if let [ObjectNamePart::Identifier(function)] = name.0.as_slice()
                    && names_a_table(function)
                {
                    self.read_named(&args.args);
                }
                self.refuse()
            }
            TableFactor::TableFunction { expr, .. } => {
                match expr {
                    Expr::Value(_) => self.read_strings(expr),
                    Expr::Function(function) => {
                        if let [ObjectNamePart::Identifier(name)] = function.name.0.as_slice()
                            && names_a_table(name)
                            && let FunctionArguments::List(list) = &function.args
                        {
                            self.read_named(&list.args);
                        }
                    }
                    _ => {}
                }
                self.refuse()
            }
            _ => self.refuse(),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn plain_select_from_bare_table_is_complete() {
        assert!(lineage_is_provably_complete(
            "SELECT id FROM main.src",
            ParseDialect::UNTARGETED
        ));
        assert!(lineage_is_provably_complete(
            "SELECT id, name FROM cat.sch.t WHERE id > 10",
            ParseDialect::UNTARGETED
        ));
    }

    #[test]
    fn bare_table_joins_are_complete() {
        // Every relation is a bare table — `extract_tables` walks the relation
        // plus every join, so a multi-table join is fully enumerable and must
        // stay eligible (otherwise the feature is inert for joined models).
        assert!(lineage_is_provably_complete(
            "SELECT o.id, c.name FROM cat.sch.orders o \
             JOIN cat.sch.customers c ON o.cid = c.id",
            ParseDialect::UNTARGETED
        ));
        assert!(lineage_is_provably_complete(
            "SELECT a.id FROM s.a a \
             JOIN s.b b ON a.id = b.id \
             LEFT JOIN s.c c ON b.id = c.id",
            ParseDialect::UNTARGETED
        ));
    }

    #[test]
    fn aggregation_over_bare_table_is_complete() {
        assert!(lineage_is_provably_complete(
            "SELECT customer_id, SUM(amount) AS total \
             FROM cat.sch.orders GROUP BY customer_id HAVING SUM(amount) > 0",
            ParseDialect::UNTARGETED
        ));
    }

    #[test]
    fn subquery_in_from_is_incomplete() {
        // Derived table — the lineage walk records only `(subquery)`.
        assert!(!lineage_is_provably_complete(
            "SELECT id FROM (SELECT id FROM main.src) t",
            ParseDialect::UNTARGETED
        ));
    }

    #[test]
    fn nested_join_in_from_is_incomplete() {
        // Parenthesised join parses as TableFactor::NestedJoin, dropped by the
        // lineage walk's `_ => {}` arm.
        assert!(!lineage_is_provably_complete(
            "SELECT a.id FROM (cat.sch.a a JOIN cat.sch.b b ON a.id = b.id)",
            ParseDialect::UNTARGETED
        ));
    }

    #[test]
    fn pivot_source_is_incomplete() {
        assert!(!lineage_is_provably_complete(
            "SELECT * FROM main.monthly_sales \
             PIVOT(SUM(amount) FOR month IN ('jan', 'feb'))",
            ParseDialect::UNTARGETED
        ));
    }

    #[test]
    fn unnest_in_from_is_incomplete() {
        // `UNNEST(...)` parses as a `TableFactor::Table` with `args = Some(...)`
        // (a table-valued function), so the plain walk would record only the
        // bare "UNNEST" name and miss the real input column.
        assert!(!lineage_is_provably_complete(
            "SELECT x FROM UNNEST(ARRAY[1, 2, 3]) AS t(x)",
            ParseDialect::UNTARGETED
        ));
        // The realistic lateral-over-a-source form: the source `main.events`
        // IS enumerable, but the UNNEST table function still disqualifies the
        // whole model (fail-safe over partial enumeration).
        assert!(!lineage_is_provably_complete(
            "SELECT id, e FROM main.events CROSS JOIN UNNEST(items) AS t(e)",
            ParseDialect::UNTARGETED
        ));
    }

    #[test]
    fn table_valued_function_is_incomplete() {
        // Any table-valued function in FROM (`generate_series`, a UDF) parses
        // as `Table { args: Some(...) }` — reject it; its inputs aren't a
        // surfaced source.
        assert!(!lineage_is_provably_complete(
            "SELECT v FROM generate_series(1, 10) AS t(v)",
            ParseDialect::UNTARGETED
        ));
    }

    #[test]
    fn in_subquery_is_incomplete() {
        // The hidden source `facts` lives only inside the IN sub-query, which
        // the lineage walk never descends into.
        assert!(!lineage_is_provably_complete(
            "SELECT id FROM cat.sch.dim WHERE id IN (SELECT dim_id FROM cat.sch.facts)",
            ParseDialect::UNTARGETED
        ));
    }

    #[test]
    fn exists_subquery_is_incomplete() {
        assert!(!lineage_is_provably_complete(
            "SELECT id FROM cat.sch.dim d \
             WHERE EXISTS (SELECT 1 FROM cat.sch.facts f WHERE f.dim_id = d.id)",
            ParseDialect::UNTARGETED
        ));
    }

    #[test]
    fn scalar_subquery_in_projection_is_incomplete() {
        assert!(!lineage_is_provably_complete(
            "SELECT id, (SELECT MAX(v) FROM cat.sch.facts) AS m FROM cat.sch.dim",
            ParseDialect::UNTARGETED
        ));
    }

    #[test]
    fn subquery_in_function_argument_is_incomplete() {
        // `FunctionArguments::Subquery` is NOT an `Expr::Subquery`/`InSubquery`/
        // `Exists`, so an Expr-variant blacklist would miss it — but it adds a
        // Query node, so the structural count rejects it.
        assert!(!lineage_is_provably_complete(
            "SELECT ARRAY(SELECT v FROM cat.sch.facts) AS vs FROM cat.sch.dim",
            ParseDialect::UNTARGETED
        ));
    }

    #[test]
    fn cte_is_incomplete() {
        // CTE bodies are never walked by the lineage extractor.
        assert!(!lineage_is_provably_complete(
            "WITH c AS (SELECT id FROM cat.sch.facts) SELECT id FROM c",
            ParseDialect::UNTARGETED
        ));
    }

    #[test]
    fn set_operation_is_incomplete() {
        // A top-level UNION's branches are not enumerated by the plain walk and
        // do not add a nested Query node — the body-shape check rejects them.
        assert!(!lineage_is_provably_complete(
            "SELECT id FROM cat.sch.a UNION ALL SELECT id FROM cat.sch.b",
            ParseDialect::UNTARGETED
        ));
    }

    #[test]
    fn unparseable_or_non_select_is_incomplete() {
        assert!(!lineage_is_provably_complete(
            "SELCT FROM",
            ParseDialect::UNTARGETED
        ));
        assert!(!lineage_is_provably_complete("", ParseDialect::UNTARGETED));
        assert!(!lineage_is_provably_complete(
            "CREATE TABLE t (id INT)",
            ParseDialect::UNTARGETED
        ));
    }

    fn reads(sql: &str) -> Option<Vec<String>> {
        containment_read_set(sql, ParseDialect::UNTARGETED).map(all)
    }

    /// Sure and unsure reads together.
    fn all(reads: ContainmentReads) -> Vec<String> {
        let mut all = [reads.tables, reads.unsure].concat();
        all.sort();
        all
    }

    fn list(names: &[&str]) -> Option<Vec<String>> {
        Some(names.iter().map(|n| (*n).to_string()).collect())
    }

    /// #2737: the containment read set lists the reads inside CTE bodies,
    /// derived tables, set-operation branches and expression sub-queries.
    #[test]
    fn the_read_set_lists_every_nested_read() {
        assert_eq!(reads("SELECT id FROM main.src"), list(&["main.src"]));
        assert_eq!(
            reads("WITH t AS (SELECT id FROM raw.y) SELECT id FROM t"),
            list(&["raw.y"])
        );
        assert_eq!(
            reads("SELECT id FROM (SELECT id FROM raw.y) AS d JOIN raw.z ON true"),
            list(&["raw.y", "raw.z"])
        );
        assert_eq!(
            reads("SELECT id FROM (SELECT id FROM raw.y)"),
            list(&["raw.y"])
        );
        assert_eq!(
            reads("SELECT id FROM raw.a UNION ALL SELECT id FROM raw.b"),
            list(&["raw.a", "raw.b"])
        );
        assert_eq!(
            reads("SELECT id FROM raw.a WHERE id IN (SELECT id FROM raw.b)"),
            list(&["raw.a", "raw.b"])
        );
        assert_eq!(
            reads(
                "SELECT (SELECT max(id) FROM raw.b) AS m FROM raw.a ORDER BY (SELECT 1 FROM raw.c)"
            ),
            list(&["raw.a", "raw.b", "raw.c"])
        );
        assert_eq!(
            reads("SELECT * FROM (raw.a JOIN raw.b ON true)"),
            list(&["raw.a", "raw.b"])
        );
        assert_eq!(reads("SELECT 1"), list(&[]));
        assert_eq!(
            reads("SELECT id FROM Main.SRC"),
            list(&["Main.SRC"]),
            "as the SQL spells it (#3230)"
        );
    }

    /// A CTE name is a CTE only where SQL scopes it: a body sees the CTEs
    /// before it, not itself. A CTE that shadows a produced table never hides
    /// a real read.
    #[test]
    fn a_cte_name_hides_a_read_only_in_its_scope() {
        // The CTE shadows `orders`; the model reads only the CTE.
        assert_eq!(
            reads("WITH orders AS (SELECT 1 AS id) SELECT id FROM orders"),
            list(&[])
        );
        assert_eq!(
            reads("WITH Orders AS (SELECT 1 AS id) SELECT id FROM ORDERS"),
            list(&[])
        );
        // A body reading its own name reads the table.
        assert_eq!(
            reads("WITH orders AS (SELECT id FROM orders) SELECT id FROM orders"),
            list(&["orders"])
        );
        // A body reading a later CTE's name reads the table.
        assert_eq!(
            reads("WITH a AS (SELECT id FROM b), b AS (SELECT 1 AS id) SELECT id FROM a"),
            list(&["b"])
        );
        // An earlier CTE is the CTE.
        assert_eq!(
            reads("WITH b AS (SELECT id FROM raw.x), a AS (SELECT id FROM b) SELECT id FROM a"),
            list(&["raw.x"])
        );
        // A qualified read is never the CTE.
        assert_eq!(
            reads("WITH orders AS (SELECT 1 AS id) SELECT id FROM main.orders"),
            list(&["main.orders"])
        );
        // Quoted on either side: DuckDB ignores case and quotes (#2696).
        assert_eq!(
            reads("WITH \"orders\" AS (SELECT 1 AS id) SELECT id FROM orders"),
            list(&[])
        );
        assert_eq!(
            reads("WITH orders AS (SELECT 1 AS id) SELECT id FROM \"Orders\""),
            list(&[])
        );
        // A CTE of a sub-query is not in scope outside it.
        assert_eq!(
            reads("SELECT id FROM (WITH t AS (SELECT 1 AS id) SELECT id FROM t) AS d, t"),
            list(&["t"])
        );
        // The CTE is in scope inside a derived table and a sub-query.
        assert_eq!(
            reads(
                "WITH t AS (SELECT id FROM raw.x) SELECT id FROM (SELECT id FROM t) AS d \
                 WHERE id IN (SELECT id FROM t)"
            ),
            list(&["raw.x"])
        );
    }

    /// Anything the walk cannot list fails closed.
    #[test]
    fn an_unlistable_read_set_is_none() {
        for sql in [
            "SELCT FROM",
            "",
            "CREATE TABLE t (id INT)",
            "SELECT * FROM generate_series(1, 3)",
            "SELECT * FROM read_parquet('x.parquet')",
            "SELECT * FROM raw.a PIVOT (sum(v) FOR k IN ('x'))",
            "SELECT * FROM UNNEST([1, 2])",
            "SELECT id FROM raw.a UNION ALL TABLE raw.b",
            "TABLE raw.b",
            "WITH t AS (SELECT * FROM generate_series(1, 3)) SELECT * FROM t",
            "SELECT id FROM raw.a WHERE id IN (SELECT * FROM generate_series(1, 3))",
            // A single-quoted name is a table read in DuckDB.
            "SELECT v FROM 'bad'",
            "SELECT v FROM 'c'.t",
            "SELECT id FROM raw.a WHERE id IN (SELECT v FROM 'bad')",
            "SELECT v FROM (SELECT v FROM 'bad') AS d",
            "SELECT v FROM raw.a UNION ALL SELECT v FROM 'bad'",
            // Any recursive clause fails closed, whatever its body reads.
            "WITH RECURSIVE r AS (SELECT 1 AS n UNION ALL SELECT n + 1 FROM r WHERE n < 3) \
             SELECT n FROM r",
            "WITH RECURSIVE bad AS (SELECT v + 100 AS v FROM bad) SELECT v FROM bad",
            "SELECT v FROM (WITH RECURSIVE r AS (SELECT 1 AS v) SELECT v FROM r) AS d",
            "SELECT v FROM raw.a WHERE v IN (WITH RECURSIVE r AS (SELECT 1 AS v) SELECT v FROM r)",
            "WITH t AS (WITH RECURSIVE r AS (SELECT 1 AS v) SELECT v FROM r) SELECT v FROM t",
            "SELECT v FROM raw.a UNION ALL (WITH RECURSIVE r AS (SELECT 1 AS v) SELECT v FROM r)",
        ] {
            assert_eq!(reads(sql), None, "{sql}");
        }
    }

    /// #2696: a read that is the CTE on only some of the warehouses the model
    /// can meet stays a read, so a failed producer of that table withholds
    /// the model.
    #[test]
    fn a_read_that_may_be_a_table_stays_a_read() {
        use crate::with_names::{NameRule, NameRules};
        let on = |rules: NameRules, sql: &str| {
            containment_read_set(
                sql,
                ParseDialect {
                    with_names: rules,
                    ..ParseDialect::UNTARGETED
                },
            )
            .map(all)
        };
        let snowflake = NameRules::IGNORE_CASE.with(NameRule::UnquotedUpper);
        let clickhouse = NameRules::only(NameRule::AsSpelled);
        // Snowflake: the CTE or the table, by a session setting.
        assert_eq!(
            on(
                snowflake,
                "WITH orders AS (SELECT 1 AS id) SELECT id FROM \"orders\""
            ),
            list(&["\"orders\""])
        );
        assert_eq!(
            on(
                snowflake,
                "WITH \"Orders\" AS (SELECT 1 AS id) SELECT id FROM orders"
            ),
            list(&["orders"])
        );
        // One name under every Snowflake reading.
        assert_eq!(
            on(
                snowflake,
                "WITH orders AS (SELECT 1 AS id) SELECT id FROM \"ORDERS\""
            ),
            list(&[])
        );
        // ClickHouse: case always matters, quoted or not.
        assert_eq!(
            on(
                clickhouse,
                "WITH Orders AS (SELECT 1 AS id) SELECT id FROM orders"
            ),
            list(&["orders"])
        );
        assert_eq!(
            on(
                clickhouse,
                "WITH orders AS (SELECT 1 AS id) SELECT id FROM \"orders\""
            ),
            list(&[])
        );
        // A rule Rocky does not know: only an exact spelling is the CTE.
        assert_eq!(
            on(
                NameRules::ANY,
                "WITH orders AS (SELECT 1 AS id) SELECT id FROM ORDERS"
            ),
            list(&["ORDERS"])
        );
    }

    /// #3038: a read that may be a `WITH` name is listed apart from the sure
    /// reads, and one that is a `WITH` name under every rule is not listed.
    #[test]
    fn a_read_that_may_be_a_with_name_is_listed_as_unsure() {
        use crate::with_names::{NameRule, NameRules};
        let snowflake = ParseDialect {
            with_names: NameRules::IGNORE_CASE.with(NameRule::UnquotedUpper),
            ..ParseDialect::UNTARGETED
        };
        let split = |sql: &str| containment_read_set(sql, snowflake).unwrap();
        assert_eq!(
            split("WITH \"Orders\" AS (SELECT 1 AS id) SELECT id FROM orders JOIN raw.y ON true"),
            ContainmentReads {
                tables: vec!["raw.y".to_string()],
                unsure: vec!["orders".to_string()],
            }
        );
        // The outer `orders` matches under every rule, so the inner read is
        // one `WITH` name or the other.
        assert_eq!(
            split(
                "WITH orders AS (SELECT 1 AS id) SELECT id FROM \
                 (WITH \"Orders\" AS (SELECT 2 AS id) SELECT id FROM orders) AS d"
            ),
            ContainmentReads::default()
        );
    }

    /// #3387: each of the first queries reads `orders`, most in a form that
    /// `containment_read_set` refuses. A `WITH` name is never a read.
    #[test]
    fn possible_read_set_lists_a_read_in_every_place() {
        let reads = |sql: &str| {
            let dialect = ParseDialect::UNTARGETED;
            let Statement::Query(query) = parse_single_statement_with(sql, dialect).unwrap() else {
                panic!("{sql}");
            };
            possible_read_set(&query, dialect.with_names).tables
        };
        for sql in [
            "SELECT * FROM orders PIVOT (SUM(a) FOR m IN ('x'))",
            "SELECT * FROM orders UNPIVOT (a FOR m IN (x, y))",
            "SELECT * FROM (SELECT * FROM orders) PIVOT (SUM(a) FOR m IN ('x'))",
            "SELECT 1 LIMIT (SELECT a FROM orders)",
            "SELECT 1 LIMIT 1 OFFSET (SELECT a FROM orders)",
            "VALUES ((SELECT a FROM orders))",
            "WITH x AS (TABLE orders) SELECT * FROM x",
            "WITH RECURSIVE x(a) AS (VALUES (0) UNION ALL SELECT a FROM orders) SELECT * FROM x",
            "SELECT * FROM TABLE(FLATTEN(input => (SELECT a FROM orders)))",
            "SELECT * FROM TABLE(my_function(TABLE(orders)))",
            "SELECT * FROM TABLE(IDENTIFIER('orders'))",
            "SELECT * FROM TABLE('orders')",
            "SELECT * FROM IDENTIFIER('orders')",
            "SELECT * FROM query_table('orders')",
            "SELECT * FROM query_table(orders)",
            "SELECT * FROM table_changes('orders', 1)",
            "SELECT * FROM 'orders'",
            // DuckDB reads the table in the first branch, or in a body that
            // does not repeat itself.
            "WITH RECURSIVE orders AS (SELECT a FROM orders UNION ALL \
             SELECT a + 1 FROM orders WHERE a < 3) SELECT * FROM orders",
            "WITH RECURSIVE orders AS (SELECT a FROM orders) SELECT * FROM orders",
            "WITH RECURSIVE orders AS (WITH RECURSIVE orders AS (SELECT a FROM orders \
             UNION ALL SELECT a + 1 FROM orders WHERE a < 3) SELECT a FROM orders \
             UNION ALL SELECT a FROM orders WHERE false) SELECT * FROM orders",
        ] {
            assert!(
                reads(sql).contains(&"orders".to_string()),
                "{sql}: {:?}",
                reads(sql)
            );
        }
        for sql in [
            "WITH orders AS (SELECT 1 AS a) SELECT * FROM orders PIVOT (SUM(a) FOR a IN (1))",
            "WITH orders AS (SELECT 1 AS a) SELECT 1 LIMIT (SELECT a FROM orders)",
            "WITH orders AS (SELECT 1 AS a) SELECT * FROM 'orders'",
            "WITH RECURSIVE orders AS (SELECT 1 AS a UNION ALL \
             SELECT a + 1 FROM orders WHERE a < 3) SELECT * FROM orders",
            // A string that is not the name of a table to read.
            "SELECT * FROM TABLE(FLATTEN(input => PARSE_JSON('{}'), path => 'orders'))",
            "SELECT * FROM TABLE(FLATTEN(input => (SELECT a FROM t WHERE kind = 'orders')))",
        ] {
            assert!(
                !reads(sql).contains(&"orders".to_string()),
                "{sql}: {:?}",
                reads(sql)
            );
        }
    }

    /// #3387: a recursive body is walked twice, and one nested in it is not
    /// walked twice again. Otherwise 24 levels are 16 million walks.
    #[test]
    fn nested_recursive_bodies_do_not_multiply_the_walk() {
        let mut sql = "SELECT a FROM orders".to_string();
        for level in 0..24 {
            sql = format!("WITH RECURSIVE c{level} AS ({sql}) SELECT a FROM c{level}");
        }
        let statement = parse_single_statement_with(&sql, ParseDialect::UNTARGETED);
        // Deep enough to matter, and still inside the parser's own limit.
        let Ok(Statement::Query(query)) = statement else {
            panic!("the query must parse");
        };
        let reads = possible_read_set(&query, NameRules::IGNORE_CASE);
        assert_eq!(reads.tables, ["orders"]);
    }
}
