//! DuckDB's dot-call form of a function: `email.upper()` for `upper(email)`
//! (#3372).
//!
//! The parser gives `email.upper()` the shape of a schema-qualified call: a
//! function named `email.upper` with no argument. Read that way, the column
//! `email` is not read at all. This module turns the call into the form it
//! stands for before lineage and column reads are taken from the SQL.
//!
//! # Which calls are dot calls
//!
//! DuckDB looks for a function `f` in a schema `q` first, and reads `q` as a
//! column only when there is none. Rocky cannot see the catalog, so it decides
//! from the SQL (each row run on DuckDB 2.0.1):
//!
//! | Written | Read as |
//! |---|---|
//! | `c.email.f()`, `c` a relation of the statement | `f(c.email)` |
//! | `email.f()`, `f` a built-in function | `f(email)` |
//! | `s.name.f()`, `f` a built-in function (`s` a struct) | `f(s.name)` |
//! | `main.f(x)`, `system.f(x)`, `db.main.f(x)` | a schema-qualified call |
//! | anything else, as `my_schema.my_function(x)` | not known |
//!
//! A chain, as `email.trim().upper()`, is not one of these: the parser gives it
//! a shape that holds `email` as an expression of its own, so it is read.
//!
//! The last row can be a function in a schema or a dot call of a macro. Those
//! calls stay as written, and [`DotCalls::unsure`] lists what they may read,
//! so a caller that needs a complete set of reads can add it.

use std::collections::{BTreeSet, HashSet};
use std::ops::ControlFlow;
use std::sync::LazyLock;

use sqlparser::ast::{
    Expr, Function, FunctionArg, FunctionArgExpr, FunctionArgumentList, FunctionArguments, Ident,
    ObjectName, ObjectNamePart, Statement, TableFactor, Visit, Visitor, visit_expressions,
    visit_expressions_mut,
};

use crate::dialect::ParseDialect;

/// The names of DuckDB's functions, one per line, lower case. A line that
/// starts with `#` is a comment.
pub const DUCKDB_FUNCTIONS_TEXT: &str = include_str!("data/duckdb_functions.txt");

static DUCKDB_FUNCTIONS: LazyLock<HashSet<&'static str>> = LazyLock::new(|| {
    DUCKDB_FUNCTIONS_TEXT
        .lines()
        .map(str::trim)
        .filter(|line| !line.is_empty() && !line.starts_with('#'))
        .collect()
});

/// What [`expand_dot_calls`] could not settle.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub(crate) struct DotCalls {
    /// The columns that calls left as written may read, lower-cased: `q` for
    /// `q.f(x)`, which is a column or a schema.
    pub(crate) unsure: BTreeSet<String>,
    /// A call left as written has no column among its arguments, as
    /// `email.my_macro()`. If it is a dot call, the read has no other trace.
    pub(crate) unsure_read_untraced: bool,
    /// The receiver of a call is the name of a relation, as in `c.to_json()`.
    /// DuckDB then passes the whole row, unless a column has that name.
    pub(crate) reads_relation: bool,
}

/// Rewrites each dot call in `statement` to the call it stands for.
///
/// Does nothing when no warehouse of `dialect` has the form
/// ([`ParseDialect::dot_calls`]). The result is for reading only: Rocky never
/// prints it or sends it to a warehouse.
pub(crate) fn expand_dot_calls(statement: &mut Statement, dialect: ParseDialect) -> DotCalls {
    let mut found = DotCalls::default();
    if !dialect.dot_calls {
        return found;
    }
    let mut relations = Relations::default();
    let _: ControlFlow<()> = statement.visit(&mut relations);
    let _ = visit_expressions_mut(statement, |expr| {
        if let Expr::Function(function) = expr {
            expand_call(function, &relations.0, &mut found);
        }
        ControlFlow::<()>::Continue(())
    });
    found
}

fn expand_call(function: &mut Function, relations: &HashSet<String>, found: &mut DotCalls) {
    let Some(mut parts) = function
        .name
        .0
        .iter()
        .map(|part| part.as_ident().cloned())
        .collect::<Option<Vec<Ident>>>()
    else {
        return;
    };
    let Some(name) = parts.pop() else { return };
    let Some(head) = parts.first().map(|part| part.value.to_lowercase()) else {
        // `f(x)`: a plain call.
        return;
    };
    let on_relation = relations.contains(&head);
    if on_relation && parts.len() == 1 {
        found.reads_relation = true;
    }
    let built_in = DUCKDB_FUNCTIONS.contains(name.value.to_lowercase().as_str());
    let on_relation_column = on_relation && parts.len() > 1;
    if !on_relation_column && built_in && names_built_in(&parts) {
        // `main.upper(x)`: a schema-qualified call.
        return;
    }
    if !on_relation_column && !built_in {
        found.unsure_read_untraced |= !reads_a_column(&function.args);
        found.unsure.insert(head);
        return;
    }
    let receiver = match parts.len() {
        1 => Expr::Identifier(parts.remove(0)),
        _ => Expr::CompoundIdentifier(parts),
    };
    let receiver = FunctionArg::Unnamed(FunctionArgExpr::Expr(receiver));
    match &mut function.args {
        FunctionArguments::List(list) => list.args.insert(0, receiver),
        args => {
            let mut list = vec![receiver];
            if let FunctionArguments::Subquery(query) =
                std::mem::replace(args, FunctionArguments::None)
            {
                list.push(FunctionArg::Unnamed(FunctionArgExpr::Expr(Expr::Subquery(
                    query,
                ))));
            }
            *args = FunctionArguments::List(FunctionArgumentList {
                duplicate_treatment: None,
                args: list,
                clauses: Vec::new(),
            });
        }
    }
    function.name = ObjectName(vec![ObjectNamePart::Identifier(name)]);
}

/// Whether `qualifier` names a schema that holds the built-in functions:
/// `main`, `system` or `<database>.main`. DuckDB finds the function there, so
/// it never reads such a qualifier as a column.
fn names_built_in(qualifier: &[Ident]) -> bool {
    let is = |ident: &Ident, name: &str| ident.value.eq_ignore_ascii_case(name);
    match qualifier {
        [schema] => is(schema, "main") || is(schema, "system"),
        [_, schema] => is(schema, "main"),
        _ => false,
    }
}

fn reads_a_column(args: &FunctionArguments) -> bool {
    visit_expressions(args, |expr| match expr {
        Expr::Identifier(_) | Expr::CompoundIdentifier(_) => ControlFlow::Break(()),
        _ => ControlFlow::Continue(()),
    })
    .is_break()
}

/// The names a column qualifier can use anywhere in a statement, lower-cased:
/// each alias, and the last part of each table name without one. Scope is not
/// followed: a schema that has the name of a relation in another query of the
/// statement is read as that relation, which adds a read and drops none.
#[derive(Default)]
struct Relations(HashSet<String>);

impl Visitor for Relations {
    type Break = ();

    fn pre_visit_table_factor(&mut self, factor: &TableFactor) -> ControlFlow<()> {
        let name = match factor {
            TableFactor::Table { name, alias, .. } => alias
                .as_ref()
                .map(|alias| &alias.name)
                .or_else(|| name.0.last().and_then(ObjectNamePart::as_ident)),
            TableFactor::Derived { alias, .. }
            | TableFactor::TableFunction { alias, .. }
            | TableFactor::Function { alias, .. }
            | TableFactor::UNNEST { alias, .. }
            | TableFactor::NestedJoin { alias, .. }
            | TableFactor::Pivot { alias, .. }
            | TableFactor::Unpivot { alias, .. } => alias.as_ref().map(|alias| &alias.name),
            _ => None,
        };
        if let Some(name) = name {
            self.0.insert(name.value.to_lowercase());
        }
        ControlFlow::Continue(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::parser::parse_single_statement_with;

    fn expand(sql: &str) -> (String, DotCalls) {
        let mut statement = parse_single_statement_with(sql, ParseDialect::UNTARGETED).unwrap();
        let found = expand_dot_calls(&mut statement, ParseDialect::UNTARGETED);
        (statement.to_string(), found)
    }

    #[test]
    fn a_dot_call_becomes_the_call_it_stands_for() {
        for (written, meant) in [
            ("SELECT email.upper() FROM t", "SELECT upper(email) FROM t"),
            (
                "SELECT \"email\".UPPER() FROM t",
                "SELECT UPPER(\"email\") FROM t",
            ),
            (
                "SELECT c.email.upper() FROM t AS c",
                "SELECT upper(c.email) FROM t AS c",
            ),
            (
                "SELECT t.email.my_macro() FROM s.t",
                "SELECT my_macro(t.email) FROM s.t",
            ),
            (
                "SELECT s.name.upper() FROM t",
                "SELECT upper(s.name) FROM t",
            ),
            (
                "SELECT id FROM t WHERE email.substr(1, n.abs()) = 'a'",
                "SELECT id FROM t WHERE substr(email, 1, abs(n)) = 'a'",
            ),
            (
                "SELECT n.sum() FILTER (WHERE id = 1) FROM t",
                "SELECT sum(n) FILTER (WHERE id = 1) FROM t",
            ),
            (
                "SELECT (SELECT max(id.abs()) FROM u) FROM t",
                "SELECT (SELECT max(abs(id)) FROM u) FROM t",
            ),
        ] {
            assert_eq!(expand(written), (meant.to_string(), DotCalls::default()));
        }
    }

    #[test]
    fn a_schema_qualified_call_stays_as_written() {
        for (sql, unsure, untraced) in [
            (
                "SELECT my_schema.my_function(email) FROM t",
                Some("my_schema"),
                false,
            ),
            (
                "SELECT db.my_schema.my_function(email) FROM t",
                Some("db"),
                false,
            ),
            // DuckDB finds the built-in function in these schemas.
            ("SELECT main.upper(email) FROM t", None, false),
            ("SELECT system.main.upper(email) FROM t", None, false),
            ("SELECT main.random() FROM t", None, false),
            // A dot call of a macro, or a function with no column argument.
            ("SELECT email.my_macro(3) FROM t", Some("email"), true),
        ] {
            let (printed, found) = expand(sql);
            assert_eq!(printed, sql);
            assert_eq!(
                found,
                DotCalls {
                    unsure: unsure.map(str::to_string).into_iter().collect(),
                    unsure_read_untraced: untraced,
                    reads_relation: false,
                },
                "{sql}"
            );
        }
    }

    #[test]
    fn a_receiver_that_names_a_relation_is_flagged() {
        assert!(expand("SELECT c.to_json() FROM t AS c").1.reads_relation);
        assert!(expand("SELECT c.my_macro() FROM t AS c").1.reads_relation);
        assert!(
            !expand("SELECT c.email.upper() FROM t AS c")
                .1
                .reads_relation
        );
    }

    #[test]
    fn a_warehouse_without_the_form_changes_nothing() {
        let sql = "SELECT email.upper() FROM t";
        let dialect = ParseDialect {
            dot_calls: false,
            ..ParseDialect::UNTARGETED
        };
        let mut statement = parse_single_statement_with(sql, dialect).unwrap();
        let found = expand_dot_calls(&mut statement, dialect);
        assert_eq!(
            (statement.to_string().as_str(), found),
            (sql, DotCalls::default())
        );
    }
}
