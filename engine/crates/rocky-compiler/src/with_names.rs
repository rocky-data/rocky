//! How each warehouse compares a `FROM` name with a `WITH` name (#2696).
//!
//! The matcher is [`rocky_sql::with_names`]; this is the table it works from.

use rocky_sql::with_names::{NameRule, NameRules};

use crate::operand_check::OperandDialect;

/// The rules `dialect` can apply to a `WITH` name. More than one when the rule
/// depends on a setting Rocky does not read.
///
/// Exhaustive on purpose: a new dialect must decide how it compares names.
///
/// | Warehouse | Rule | Source |
/// |---|---|---|
/// | DuckDB | ignores ASCII case only | run on DuckDB 2.0 |
/// | Databricks, Trino | ignores case | the identifier docs |
/// | BigQuery | ignores case | GoogleSQL's resolver keeps `WITH` names in a case-insensitive map; the docs do not say |
/// | SQL Server | ignores case | the default collations; a `_CS_` or `_BIN2` database does not |
/// | PostgreSQL | unquoted folds to lower case | the lexical structure docs |
/// | Snowflake | unquoted folds to upper case; a quoted name does too with `QUOTED_IDENTIFIERS_IGNORE_CASE` | the identifier docs |
/// | Redshift | ignores case; with `enable_case_sensitive_identifier`, as PostgreSQL | the names docs |
pub(crate) fn rules_of(dialect: OperandDialect) -> NameRules {
    match dialect {
        OperandDialect::DuckDb => NameRules::only(NameRule::IgnoreAsciiCase),
        OperandDialect::Databricks
        | OperandDialect::BigQuery
        | OperandDialect::Trino
        | OperandDialect::SqlServer => NameRules::IGNORE_CASE,
        OperandDialect::Postgres => NameRules::only(NameRule::UnquotedLower),
        OperandDialect::Snowflake => NameRules::IGNORE_CASE.with(NameRule::UnquotedUpper),
        OperandDialect::Redshift => NameRules::IGNORE_CASE.with(NameRule::UnquotedLower),
    }
}

/// The rules of an adapter `type` with no [`OperandDialect`].
pub(crate) fn rules_of_unruled(adapter_type: &str) -> NameRules {
    match adapter_type.to_ascii_lowercase().as_str() {
        // Names are case-sensitive, quoted or not, and no setting changes
        // it: clickhouse.com/docs/sql-reference/syntax#identifiers
        "clickhouse" => NameRules::only(NameRule::AsSpelled),
        // `spark.sql.caseSensitive` is off by default.
        "spark" => NameRules::IGNORE_CASE,
        _ => NameRules::ANY,
    }
}

/// How the checks of this crate compare two column names of one model.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum ColumnNames {
    /// Ignoring case.
    Folded,
    /// As spelled: every target of the model does (ClickHouse, #3271). A
    /// model that can also run elsewhere stays [`Self::Folded`].
    AsSpelled,
}

impl ColumnNames {
    pub(crate) fn of(rules: NameRules) -> Self {
        if rules == NameRules::only(NameRule::AsSpelled) {
            Self::AsSpelled
        } else {
            Self::Folded
        }
    }

    /// The form of `name` that is equal for two spellings of one column.
    pub(crate) fn key(self, name: &str) -> String {
        match self {
            Self::Folded => name.to_lowercase(),
            Self::AsSpelled => name.to_string(),
        }
    }

    /// Whether `a` and `b` name one column.
    pub(crate) fn same(self, a: &str, b: &str) -> bool {
        match self {
            Self::Folded => a.eq_ignore_ascii_case(b),
            Self::AsSpelled => a == b,
        }
    }
}

#[cfg(test)]
mod tests {
    use crate::operand_check::OperandDialect as D;
    use crate::operand_check::OperandTarget;
    use rocky_sql::with_names::{
        NameRules, WithNames,
        WithRead::{self, Cte, NotACte, SomeCte, Unsure},
    };
    use sqlparser::ast::{self, Statement, TableFactor};

    fn on(dialects: &[D], unruled: &[&str]) -> OperandTarget {
        OperandTarget::Targets {
            dialects: dialects.to_vec(),
            unruled: unruled.iter().map(ToString::to_string).collect(),
        }
    }

    /// #3271: only a model whose every target is ClickHouse compares column
    /// names as spelled.
    #[test]
    fn column_names_count_case_only_where_every_target_is_clickhouse() {
        use super::ColumnNames::{self, AsSpelled, Folded};
        let of = |target| ColumnNames::of(rules(&target));
        assert_eq!(of(on(&[], &["clickhouse"])), AsSpelled);
        assert_eq!(of(on(&[D::DuckDb], &["clickhouse"])), Folded);
        assert_eq!(of(on(&[], &["clickhouse", "spark"])), Folded);
        assert_eq!(of(on(&[], &["custom"])), Folded);
        assert_eq!(of(OperandTarget::Unconfigured), Folded);
    }

    fn rules(target: &OperandTarget) -> NameRules {
        target.parse_dialect().with_names
    }

    /// What `FROM <read>` reaches under `WITH <with> AS (...)`, with both
    /// names parsed and printed as the walkers see them.
    fn read(target: &OperandTarget, with: &str, read: &str) -> WithRead<()> {
        let sql = format!("WITH {with} AS (SELECT 1 AS x) SELECT x FROM {read}");
        let statements = target.parse_dialect().parse(&sql).expect(&sql);
        let Statement::Query(query) = &statements[0] else {
            panic!("{sql}");
        };
        let mut names = WithNames::new(rules(target));
        names.insert(&query.with.as_ref().unwrap().cte_tables[0].alias.name, ());
        let TableFactor::Table { name, .. } = &query.body.as_select().unwrap().from[0].relation
        else {
            panic!("{sql}");
        };
        match names.get(&name.to_string()) {
            Cte(()) => Cte(()),
            NotACte => NotACte,
            SomeCte => SomeCte,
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

    /// Whether `É` and `é` are one letter depends on the warehouse. DuckDB
    /// keeps them apart; elsewhere a match that rests on it is not claimed.
    #[test]
    fn a_case_difference_outside_ascii_follows_the_warehouse() {
        let duckdb = on(&[D::DuckDb], &[]);
        assert_eq!(read(&duckdb, "\"École\"", "\"école\""), NotACte);
        assert_eq!(read(&duckdb, "\"École\"", "\"ÉCOLE\""), Cte(()));
        assert_eq!(read(&duckdb, "\"École\"", "\"Lycée\""), NotACte);
        for target in [
            on(&[D::Databricks], &[]),
            on(&[D::DuckDb, D::Databricks], &[]),
            OperandTarget::Unconfigured,
        ] {
            assert_eq!(read(&target, "\"École\"", "\"école\""), Unsure);
        }
    }

    #[test]
    fn a_quoted_name_may_hold_a_dot_or_its_own_quote() {
        let duckdb = on(&[D::DuckDb], &[]);
        assert_eq!(read(&duckdb, "\"a.b\"", "\"A.B\""), Cte(()));
        assert_eq!(read(&duckdb, "\"a.b\"", "a.b"), NotACte);
        assert_eq!(read(&duckdb, "\"a\"\"b\"", "\"A\"\"B\""), Cte(()));
        assert_eq!(read(&duckdb, "`orders`", "`Orders`"), Cte(()));
        // DuckDB reads `FROM 'orders'` as the name `orders`.
        assert_eq!(read(&duckdb, "orders", "'orders'"), Cte(()));
    }

    /// A newer name the warehouses disagree on leaves the value unknown: no
    /// older name and no table stands in for it.
    #[test]
    fn an_unsure_name_ends_the_search() {
        let ident = ast::Ident::new;
        let quoted = |name| ast::Ident::with_quote('"', name);
        let find = |target: &OperandTarget, names: [ast::Ident; 2]| {
            let mut with = WithNames::new(rules(target));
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

    /// #3038: a newer name that only some rules match, over an older one that
    /// all of them match, is a `WITH` name under every rule, never a table.
    #[test]
    fn a_shadowed_name_that_always_matches_is_never_a_table() {
        let ident = ast::Ident::new;
        let quoted = |name| ast::Ident::with_quote('"', name);
        let mut with = WithNames::new(rules(&on(&[D::Snowflake], &[])));
        with.insert(&ident("orders"), 1);
        with.insert(&quoted("Orders"), 2);
        assert_eq!(with.get("orders"), SomeCte);
        // No rule needs the older name: the newest one is read either way.
        assert_eq!(with.get("\"Orders\""), Cte(&2));
        // A table under one rule: still unsure.
        let mut alone = WithNames::new(rules(&on(&[D::Snowflake], &[])));
        alone.insert(&quoted("Orders"), 1);
        assert_eq!(alone.get("orders"), Unsure);
    }
}
