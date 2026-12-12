//! Which `WITH` name a `FROM` name reads, as the target warehouse binds it.
//!
//! Warehouses compare names differently when one is quoted (#2696):
//!
//! ```text
//! WITH "Orders" AS (...) SELECT ... FROM orders
//!   DuckDB      ignores case            -> the CTE
//!   PostgreSQL  keeps the quoted case   -> the table `orders`
//!   Snowflake   depends on a setting    -> not known
//! ```
//!
//! So a lookup has three answers, not two. When the target's rules disagree,
//! the read is [`WithRead::Unsure`] and its columns are not known: naming
//! either relation could give a column the wrong type.

use sqlparser::ast;

use crate::operand_check::{OperandDialect, OperandTarget};

/// One rule a warehouse can compare two names by.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum NameRule {
    /// Case never matters, quoted or not.
    IgnoreCase,
    /// An unquoted name folds to upper case; a quoted one stays as spelled.
    UnquotedUpper,
    /// An unquoted name folds to lower case; a quoted one stays as spelled.
    UnquotedLower,
    /// Case always matters, quoted or not.
    AsSpelled,
}

/// Every rule a warehouse Rocky does not know can have.
const ANY_RULE: &[NameRule] = &[
    NameRule::IgnoreCase,
    NameRule::UnquotedUpper,
    NameRule::UnquotedLower,
    NameRule::AsSpelled,
];

impl NameRule {
    /// The rules `dialect` can apply to a `WITH` name. More than one when the
    /// rule depends on a setting Rocky does not read.
    ///
    /// Exhaustive on purpose: a new dialect must decide how it compares names.
    ///
    /// | Warehouse | Rule | Source |
    /// |---|---|---|
    /// | DuckDB | ignores case | run on DuckDB 2.0 |
    /// | Databricks, Trino | ignores case | the identifier docs |
    /// | BigQuery | ignores case | GoogleSQL's resolver keeps `WITH` names in a case-insensitive map; the docs do not say |
    /// | SQL Server | ignores case | the default collations; a `_CS_` or `_BIN2` database does not |
    /// | PostgreSQL | unquoted folds to lower case | the lexical structure docs |
    /// | Snowflake | unquoted folds to upper case; a quoted name does too with `QUOTED_IDENTIFIERS_IGNORE_CASE` | the identifier docs |
    /// | Redshift | ignores case; with `enable_case_sensitive_identifier`, as PostgreSQL | the names docs |
    fn of(dialect: OperandDialect) -> &'static [Self] {
        match dialect {
            OperandDialect::DuckDb
            | OperandDialect::Databricks
            | OperandDialect::BigQuery
            | OperandDialect::Trino
            | OperandDialect::SqlServer => &[Self::IgnoreCase],
            OperandDialect::Postgres => &[Self::UnquotedLower],
            OperandDialect::Snowflake => &[Self::UnquotedUpper, Self::IgnoreCase],
            OperandDialect::Redshift => &[Self::IgnoreCase, Self::UnquotedLower],
        }
    }

    /// The rules of an adapter `type` with no [`OperandDialect`].
    fn of_unruled(adapter_type: &str) -> &'static [Self] {
        match adapter_type.to_ascii_lowercase().as_str() {
            // Names are case-sensitive, quoted or not, and no setting changes
            // it: clickhouse.com/docs/sql-reference/syntax#identifiers
            "clickhouse" => &[Self::AsSpelled],
            // `spark.sql.caseSensitive` is off by default.
            "spark" => &[Self::IgnoreCase],
            _ => ANY_RULE,
        }
    }

    /// Every rule a model that runs on `target` can meet. With no target, the
    /// DuckDB rule (#2696).
    fn of_target(target: &OperandTarget) -> Vec<Self> {
        let mut rules = Vec::new();
        match target {
            OperandTarget::Unconfigured => rules.extend(Self::of(OperandDialect::DuckDb)),
            OperandTarget::Targets { dialects, unruled } => {
                rules.extend(dialects.iter().flat_map(|d| Self::of(*d)));
                rules.extend(unruled.iter().flat_map(|a| Self::of_unruled(a)));
            }
        }
        rules
    }

    /// Whether `a` and `b` are one name under this rule. `None` when it
    /// depends on how the warehouse folds a letter outside ASCII: DuckDB
    /// leaves `É` and `é` apart, others may not.
    fn same(self, a: &Name, b: &Name) -> Option<bool> {
        let folded = |unicode: bool| {
            let fold = |name: &Name| {
                let keep = match self {
                    Self::IgnoreCase => false,
                    Self::UnquotedUpper | Self::UnquotedLower => name.quoted,
                    Self::AsSpelled => true,
                };
                match (keep, self, unicode) {
                    (true, ..) => name.value.clone(),
                    (false, Self::UnquotedUpper, false) => name.value.to_ascii_uppercase(),
                    (false, Self::UnquotedUpper, true) => name.value.to_uppercase(),
                    (false, _, false) => name.value.to_ascii_lowercase(),
                    (false, _, true) => name.value.to_lowercase(),
                }
            };
            fold(a) == fold(b)
        };
        let ascii = folded(false);
        (ascii == folded(true)).then_some(ascii)
    }
}

/// One identifier as written: its text without the quotes, and whether it
/// had them.
#[derive(Debug, Clone, PartialEq, Eq)]
struct Name {
    value: String,
    quoted: bool,
}

impl Name {
    /// The single identifier `read` spells, as `sqlparser` prints a relation
    /// name. `None` for a name of several parts (`raw.orders`), which never
    /// reads a `WITH` name.
    fn parse(read: &str) -> Option<Self> {
        let close = match read.chars().next()? {
            '[' => ']',
            quote @ ('"' | '`') => quote,
            _ => {
                return (!read.contains('.')).then(|| Self {
                    value: read.to_string(),
                    quoted: false,
                });
            }
        };
        let inner = read[1..].strip_suffix(close)?;
        let doubled = format!("{close}{close}");
        // A closing quote that is not doubled ends a first part of several.
        (!inner.replace(&doubled, "").contains(close)).then(|| Self {
            value: inner.replace(&doubled, &close.to_string()),
            quoted: true,
        })
    }
}

/// What a read reaches among the `WITH` names in scope.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum WithRead<T> {
    /// This `WITH` name, on every warehouse the model runs on.
    Cte(T),
    /// None of them, on any of those warehouses.
    NotACte,
    /// It depends on the warehouse, or on a setting Rocky does not read.
    Unsure,
}

/// The `WITH` names in scope of one query, and what each holds (#2674).
pub(crate) struct WithNames<V> {
    rules: Vec<NameRule>,
    entries: Vec<(Name, V)>,
}

impl<V> WithNames<V> {
    /// No names yet, for a query that runs on `target`.
    pub(crate) fn new(target: &OperandTarget) -> Self {
        Self {
            rules: NameRule::of_target(target),
            entries: Vec::new(),
        }
    }

    /// Bring the `WITH` name `alias` into scope; a later one of the same
    /// name hides an earlier one.
    pub(crate) fn insert(&mut self, alias: &ast::Ident, value: V) {
        let name = Name {
            value: alias.value.clone(),
            quoted: alias.quote_style.is_some(),
        };
        self.entries.push((name, value));
    }

    /// What the read spelled `read` (as SQL text) reaches: `cte` of the
    /// `WITH` name it reads, or `outer` when it reads none of these names.
    ///
    /// `None`, without asking `outer`, when Rocky cannot tell which of the two
    /// it is.
    pub(crate) fn resolve<'v, R>(
        &'v self,
        read: &str,
        cte: impl FnOnce(&'v V) -> R,
        outer: impl FnOnce() -> Option<R>,
    ) -> Option<R> {
        match self.get(read) {
            WithRead::Cte(value) => Some(cte(value)),
            WithRead::NotACte => outer(),
            WithRead::Unsure => None,
        }
    }

    fn get(&self, read: &str) -> WithRead<&V> {
        if self.entries.is_empty() {
            return WithRead::NotACte;
        }
        let Some(read) = Name::parse(read) else {
            return WithRead::NotACte;
        };
        // Newest first. The first name that is not a clear miss decides: past
        // an unsure one, an older name or a table is only a guess.
        for (name, value) in self.entries.iter().rev() {
            let mut answers = self.rules.iter().map(|rule| rule.same(name, &read));
            let Some(first) = answers.next() else {
                return WithRead::Unsure;
            };
            match first {
                Some(same) if answers.all(|answer| answer == first) => {
                    if same {
                        return WithRead::Cte(value);
                    }
                }
                _ => return WithRead::Unsure,
            }
        }
        WithRead::NotACte
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use OperandDialect as D;
    use WithRead::{Cte, NotACte, Unsure};
    use sqlparser::ast::{Statement, TableFactor};

    fn on(dialects: &[D], unruled: &[&str]) -> OperandTarget {
        OperandTarget::Targets {
            dialects: dialects.to_vec(),
            unruled: unruled.iter().map(ToString::to_string).collect(),
        }
    }

    /// What `FROM <read>` reaches under `WITH <with> AS (...)`, with both
    /// names parsed and printed as the walkers see them.
    fn read(target: &OperandTarget, with: &str, read: &str) -> WithRead<()> {
        let sql = format!("WITH {with} AS (SELECT 1 AS x) SELECT x FROM {read}");
        let statements = target.parse_dialect().parse(&sql).expect(&sql);
        let Statement::Query(query) = &statements[0] else {
            panic!("{sql}");
        };
        let mut names = WithNames::new(target);
        names.insert(&query.with.as_ref().unwrap().cte_tables[0].alias.name, ());
        let TableFactor::Table { name, .. } = &query.body.as_select().unwrap().from[0].relation
        else {
            panic!("{sql}");
        };
        match names.get(&name.to_string()) {
            Cte(()) => Cte(()),
            NotACte => NotACte,
            Unsure => Unsure,
        }
    }

    /// #2696: one row per pair of spellings, one column per warehouse.
    #[test]
    fn each_warehouse_reads_the_with_name_its_own_way() {
        let targets = [
            on(&[D::DuckDb], &[]),
            on(&[D::Databricks], &[]),
            on(&[D::BigQuery], &[]),
            on(&[D::Trino], &[]),
            on(&[D::SqlServer], &[]),
            on(&[], &["spark"]),
            OperandTarget::Unconfigured,
            on(&[D::Postgres], &[]),
            on(&[D::Snowflake], &[]),
            on(&[D::Redshift], &[]),
            on(&[], &["clickhouse"]),
            on(&[], &["custom"]),
            on(&[D::DuckDb, D::Snowflake], &[]),
            on(&[D::DuckDb], &["clickhouse"]),
        ];
        let (c, t, u) = (Cte(()), NotACte, Unsure);
        // `i` is every warehouse that ignores case, and no target: the first seven.
        let row = |i, rest: [WithRead<()>; 7]| {
            let mut all = vec![i; 7];
            all.extend(rest);
            all
        };
        //                                 PG Sn RS CH ?? D+S D+C
        let cases = [
            ("orders", "orders", row(c, [c, c, c, c, c, c, c])),
            ("Orders", "orders", row(c, [c, c, c, t, u, c, u])),
            ("orders", "ORDERS", row(c, [c, c, c, t, u, c, u])),
            // Quoted in the `WITH`.
            ("\"orders\"", "orders", row(c, [c, u, c, c, u, u, c])),
            ("\"orders\"", "ORDERS", row(c, [c, u, c, t, u, u, u])),
            ("\"ORDERS\"", "orders", row(c, [t, c, u, t, u, c, u])),
            ("\"Orders\"", "orders", row(c, [t, u, u, t, u, u, u])),
            ("\"Orders\"", "Orders", row(c, [t, u, u, c, u, u, c])),
            // Quoted in the read.
            ("orders", "\"orders\"", row(c, [c, u, c, c, u, u, c])),
            ("orders", "\"ORDERS\"", row(c, [t, c, u, t, u, c, u])),
            ("Orders", "\"Orders\"", row(c, [t, u, u, c, u, u, c])),
            // Quoted in both.
            ("\"Orders\"", "\"Orders\"", row(c, [c, c, c, c, c, c, c])),
            ("\"Orders\"", "\"orders\"", row(c, [t, u, u, t, u, u, u])),
            // Another name, or a qualified one, is never the CTE.
            ("orders", "orders2", row(t, [t, t, t, t, t, t, t])),
            ("orders", "raw.orders", row(t, [t, t, t, t, t, t, t])),
            (
                "orders",
                "\"raw\".\"orders\"",
                row(t, [t, t, t, t, t, t, t]),
            ),
        ];
        for (with, name, expected) in cases {
            assert_eq!(expected.len(), targets.len());
            for (target, expected) in targets.iter().zip(expected) {
                assert_eq!(
                    read(target, with, name),
                    expected,
                    "WITH {with} ... FROM {name} on {target:?}"
                );
            }
        }
    }

    /// Whether `É` and `é` are one letter depends on the warehouse (DuckDB:
    /// no), so a match that rests on it is not claimed.
    #[test]
    fn a_case_difference_outside_ascii_is_not_claimed() {
        let duckdb = on(&[D::DuckDb], &[]);
        assert_eq!(read(&duckdb, "\"École\"", "\"école\""), Unsure);
        assert_eq!(read(&duckdb, "\"École\"", "\"ÉCOLE\""), Cte(()));
        assert_eq!(read(&duckdb, "\"École\"", "\"Lycée\""), NotACte);
    }

    #[test]
    fn a_quoted_name_may_hold_a_dot_or_its_own_quote() {
        let duckdb = on(&[D::DuckDb], &[]);
        assert_eq!(read(&duckdb, "\"a.b\"", "\"A.B\""), Cte(()));
        assert_eq!(read(&duckdb, "\"a.b\"", "a.b"), NotACte);
        assert_eq!(read(&duckdb, "\"a\"\"b\"", "\"A\"\"B\""), Cte(()));
        assert_eq!(read(&duckdb, "`orders`", "`Orders`"), Cte(()));
    }

    /// The newest name that is not a clear miss decides. An unsure one ends
    /// the search: no older name and no table stands in for it.
    #[test]
    fn an_unsure_name_ends_the_search() {
        let ident = ast::Ident::new;
        let quoted = |name| ast::Ident::with_quote('"', name);
        let find = |target: &OperandTarget, names: [ast::Ident; 2]| {
            let mut with = WithNames::new(target);
            for (at, name) in names.iter().enumerate() {
                with.insert(name, at + 1);
            }
            with.resolve("orders", |at| *at, || Some(0))
        };
        let snowflake = on(&[D::Snowflake], &[]);
        let postgres = on(&[D::Postgres], &[]);
        let newest_unsure = [ident("orders"), quoted("Orders")];
        assert_eq!(find(&snowflake, newest_unsure.clone()), None);
        assert_eq!(find(&postgres, newest_unsure), Some(1));
        let oldest_unsure = [quoted("Orders"), ident("orders")];
        assert_eq!(find(&snowflake, oldest_unsure), Some(2));
        let both_miss = [quoted("Orders"), ident("other")];
        assert_eq!(find(&postgres, both_miss.clone()), Some(0));
        assert_eq!(find(&snowflake, both_miss), None);
    }
}
