//! Repeated output column names (`E061`, `W002`, `E075`).
//!
//! `SELECT a.id, b.id FROM a JOIN b ON …` gives the model two output columns
//! called `id`. A strategy that writes into the model's existing table cannot
//! tell them apart: DuckDB inserts by name and refuses the statement
//! (`Duplicate column name "id" in INSERT`) from the second run on, because
//! the first run's `CREATE TABLE AS` renamed the repeat to `id_1`. Those
//! strategies get the `E061` error. Every other strategy gets the `W002`
//! warning: the warehouse may rename the repeat or refuse the table.
//!
//! # Only fire when certain
//!
//! An error breaks a build, so the pass reads only names it can prove:
//!
//! - It reads the outermost projection only (the first branch of a `UNION`,
//!   which names the output). Sub-queries and CTEs are not checked.
//! - A projection item has a provable name only when it is aliased
//!   (`x AS id`) or is a bare or qualified column (`id`, `b.id`). Any other
//!   expression is named by the warehouse's own rules and is ignored.
//! - A star (`*`, `b.*`) is ignored: the columns it expands to are not known
//!   for certain here, and `JOIN … USING` changes them.
//! - Names match by the rules of the warehouse the model runs on
//!   ([`NameFold`]). DuckDB, Databricks, BigQuery and Trino compare every
//!   name ignoring case, quoted or not. Snowflake folds an unquoted name to
//!   upper case and keeps a quoted one as spelled. PostgreSQL and Redshift
//!   fold an unquoted name to lower case and keep a quoted one as spelled.
//!   With no known target, or on SQL Server, two unquoted names match
//!   ignoring case, two quoted names match only when spelled the same, and a
//!   quoted name never matches an unquoted one. ClickHouse compares every name
//!   as spelled, quoted or not. A model that runs on several warehouses is
//!   checked under each rule. "Ignoring case" folds ASCII letters only; a
//!   non-ASCII letter compares exactly.

use rocky_sql::dialect::ParseDialect;
use rocky_sql::with_names::{NameRule, NameRules, same_name};
use std::collections::HashMap;

use rocky_core::models::{Model, StrategyConfig};
use sqlparser::ast::{Expr, Ident, Query, SelectItem, SetExpr, Statement};

use crate::contracts::ContractNameCase;
use crate::diagnostic::{Diagnostic, E061, E075, W002};
use crate::operand_check::{OperandDialect, OperandTarget};

/// How a repeated output name is reported for a strategy.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Severity {
    /// The strategy writes into the model's existing table, so the repeat
    /// breaks the write (`E061`).
    Error,
    /// The strategy rebuilds or defines the relation (`W002`).
    Warning,
}

/// The severity for a strategy. The match is exhaustive on purpose: a new
/// strategy must decide whether it writes into an existing table.
fn severity_for(strategy: &StrategyConfig) -> Severity {
    match strategy {
        // `microbatch` is an alias of `time_interval`; the loader rewrites it
        // before the compiler sees it.
        StrategyConfig::Incremental { .. }
        | StrategyConfig::DeleteInsert { .. }
        | StrategyConfig::TimeInterval { .. }
        | StrategyConfig::Microbatch { .. }
        | StrategyConfig::Merge { .. } => Severity::Error,
        StrategyConfig::FullRefresh
        | StrategyConfig::Ephemeral
        | StrategyConfig::View
        | StrategyConfig::MaterializedView
        | StrategyConfig::DynamicTable { .. }
        | StrategyConfig::ContentAddressed { .. }
        | StrategyConfig::Snapshot { .. } => Severity::Warning,
    }
}

/// How a warehouse decides that two output names are the same column.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum NameFold {
    /// Every name, quoted or not, compares ignoring case: DuckDB, Databricks,
    /// BigQuery, Trino.
    AllIgnoreCase,
    /// An unquoted name folds to upper case; a quoted one stays as spelled:
    /// Snowflake. With `QUOTED_IDENTIFIERS_IGNORE_CASE = TRUE` more names
    /// collide, never fewer, so this rule never reports a false repeat.
    UnquotedUpper,
    /// An unquoted name folds to lower case; a quoted one stays as spelled:
    /// PostgreSQL, and Redshift. Redshift by default folds quoted names too
    /// (`enable_case_sensitive_identifier = false`), so this rule can miss a
    /// Redshift repeat but never reports a false one.
    UnquotedLower,
    /// Every name, quoted or not, compares as spelled: ClickHouse.
    AsSpelled,
    /// No known rule: unquoted names compare ignoring case, quoted names by
    /// spelling, and a quoted name never matches an unquoted one.
    Conservative,
}

impl NameFold {
    /// The rule for a dialect. Exhaustive on purpose: a new dialect must
    /// decide how it compares names.
    fn for_dialect(dialect: OperandDialect) -> Self {
        match dialect {
            OperandDialect::DuckDb
            | OperandDialect::Databricks
            | OperandDialect::BigQuery
            | OperandDialect::Trino => Self::AllIgnoreCase,
            OperandDialect::Snowflake => Self::UnquotedUpper,
            OperandDialect::Postgres | OperandDialect::Redshift => Self::UnquotedLower,
            // Name comparison follows the database collation.
            OperandDialect::SqlServer => Self::Conservative,
        }
    }

    /// The rules to check a model under: one per target dialect, plus
    /// [`Self::AsSpelled`] for a ClickHouse target. With no ruled dialect,
    /// the conservative rule applies when no target is ClickHouse, and beside
    /// [`Self::AsSpelled`] when another unruled adapter is a target too.
    fn for_target(target: &OperandTarget) -> Vec<Self> {
        let mut folds: Vec<Self> = Vec::new();
        match target {
            OperandTarget::Targets { dialects, unruled } => {
                let as_spelled = |adapter: &String| {
                    crate::with_names::rules_of_unruled(adapter)
                        == NameRules::only(NameRule::AsSpelled)
                };
                let spelled = unruled.iter().any(as_spelled);
                // ClickHouse's rule must not stand in for Spark or an unknown
                // adapter.
                let other = dialects.is_empty() && !unruled.iter().all(as_spelled);
                // `AsSpelled` last, so a repeat another rule sees keeps its
                // count.
                for fold in dialects
                    .iter()
                    .copied()
                    .map(Self::for_dialect)
                    .chain(other.then_some(Self::Conservative))
                    .chain(spelled.then_some(Self::AsSpelled))
                {
                    if !folds.contains(&fold) {
                        folds.push(fold);
                    }
                }
            }
            OperandTarget::Unconfigured => {}
        }
        if folds.is_empty() {
            folds.push(Self::Conservative);
        }
        folds
    }

    /// The identity of a name under this rule: (in the separate quoted
    /// namespace, folded name).
    ///
    /// Case folds only ASCII letters. A warehouse's fold of a non-ASCII
    /// letter can differ from Unicode's (`ß` upper-cases to `SS`, the
    /// Kelvin sign U+212A lower-cases to `k`), so a
    /// full Unicode fold could invent a repeat. Comparing non-ASCII letters
    /// exactly can miss a repeat but never reports a false one.
    fn key(self, ident: &Ident) -> (bool, String) {
        let quoted = ident.quote_style.is_some();
        let value = &ident.value;
        match self {
            Self::AllIgnoreCase => (false, value.to_ascii_lowercase()),
            Self::UnquotedUpper if quoted => (false, value.clone()),
            Self::UnquotedUpper => (false, value.to_ascii_uppercase()),
            Self::UnquotedLower if quoted => (false, value.clone()),
            Self::UnquotedLower => (false, value.to_ascii_lowercase()),
            Self::AsSpelled => (false, value.clone()),
            Self::Conservative if quoted => (true, value.clone()),
            Self::Conservative => (false, value.to_ascii_lowercase()),
        }
    }
}

/// One diagnostic per output name the model's projection repeats: `E061` for
/// a strategy that writes into the existing table, `W002` otherwise. Names
/// match by the rules of each warehouse in `target`.
pub fn check_duplicate_output_names(model: &Model, target: &OperandTarget) -> Vec<Diagnostic> {
    let repeated = repeated_output_names(
        &model.sql,
        &NameFold::for_target(target),
        target.parse_dialect(),
    );
    if repeated.is_empty() {
        return Vec::new();
    }
    let strategy = &model.config.strategy;
    let kind = rocky_core::selector::strategy_kind(strategy);
    let model_name = model.config.name.as_str();
    repeated
        .into_iter()
        .map(|(name, count)| {
            let suggestion = format!(
                "give each '{name}' column its own name with an alias, for example \
                 'b.{name} AS b_{name}'"
            );
            match severity_for(strategy) {
                Severity::Error => Diagnostic::error(
                    E061,
                    model_name,
                    format!(
                        "the model's output has {count} columns called '{name}'. A '{kind}' \
                         model writes into its existing table, and that write cannot tell the \
                         columns apart"
                    ),
                ),
                Severity::Warning => Diagnostic::warning(
                    W002,
                    model_name,
                    format!(
                        "the model's output has {count} columns called '{name}'. The warehouse \
                         may rename the repeat or refuse the table"
                    ),
                ),
            }
            .with_suggestion(suggestion)
        })
        .collect()
}

/// `E075`: one diagnostic per `[[surrogate_key]]` name that matches a column
/// the model selects, or an earlier key, by the rules of each warehouse in
/// `target`. A warehouse with no [`NameFold`] (ClickHouse, Spark) compares by
/// [`crate::with_names::rules_of_unruled`], and only a certain match counts:
/// ClickHouse keeps `sk` and `SK` apart, so that pair is accepted there.
///
/// `star_repeats` are the columns the semantic graph found a key to repeat,
/// ignoring ASCII case. It is the only source for a column a `SELECT *`
/// expands to. Where `quoting` ([`written_quoting`]) records how the column
/// was written, it matches like a selected one. Where it does not, it is read
/// only if every ruled warehouse in `target` ignores case. Keys that cannot be
/// read are not reported here.
///
/// Also returns the key names reported against a selected column. A repeat of
/// an earlier key is not among them.
pub(crate) fn check_surrogate_key_names(
    model: &Model,
    target: &OperandTarget,
    star_repeats: &[String],
    quoting: &HashMap<String, bool>,
) -> (Vec<Diagnostic>, Vec<String>) {
    // An ephemeral model is inlined into its readers without the key wrap.
    if matches!(model.config.strategy, StrategyConfig::Ephemeral) {
        return (Vec::new(), Vec::new());
    }
    let Ok(Some((_, specs))) = rocky_core::models::surrogate_keys_for_model_file(&model.file_path)
    else {
        return (Vec::new(), Vec::new());
    };
    // With no ruled warehouse, `for_target` guesses that case never matters.
    // That guess would refuse a model ClickHouse builds.
    let mut folds = if target.only_unruled().is_empty() {
        NameFold::for_target(target)
    } else {
        Vec::new()
    };
    // The unruled rules below cover ClickHouse. Left in `folds`, its rule
    // would stop `ignores_case` for a ruled warehouse that does ignore case.
    folds.retain(|fold| *fold != NameFold::AsSpelled);
    let unruled: &[String] = match target {
        OperandTarget::Targets { unruled, .. } => unruled,
        OperandTarget::Unconfigured => &[],
    };
    let statements = target.parse_dialect().parse(&model.sql).unwrap_or_default();
    let selected: Vec<&Ident> = match statements.as_slice() {
        [Statement::Query(query)] => output_projection(query)
            .map(|projection| projection.iter().flat_map(provable_names).collect())
            .unwrap_or_default(),
        _ => Vec::new(),
    };
    let ignores_case =
        !folds.is_empty() && folds.iter().all(|fold| *fold == NameFold::AllIgnoreCase);
    // The run writes the key name unquoted.
    let keys: Vec<Ident> = specs.iter().map(|spec| Ident::new(&spec.name)).collect();
    let same = |a: &Ident, b: &Ident| {
        folds.iter().any(|fold| fold.key(a) == fold.key(b))
            || unruled.iter().any(|adapter| {
                same_name(crate::with_names::rules_of_unruled(adapter), a, b) == Some(true)
            })
    };
    let model_name = model.config.name.as_str();
    let mut column_clashes = Vec::new();

    let diagnostics = keys
        .iter()
        .enumerate()
        .filter_map(|(index, key)| {
            let name = key.value.as_str();
            let column = selected
                .iter()
                .find(|column| same(column, key))
                .map(|column| column.value.as_str())
                .or_else(|| {
                    star_repeats
                        .iter()
                        .find(|column| match quoting.get(column.as_str()) {
                            Some(quoted) => same(&written_ident(column, *quoted), key),
                            None => ignores_case && column.eq_ignore_ascii_case(name),
                        })
                        .map(String::as_str)
                });
            let (other, drop_one) = if let Some(column) = column {
                column_clashes.push(key.value.clone());
                (
                    format!("the selected column '{column}'"),
                    format!(
                        "drop one of them: the [[surrogate_key]] block '{name}', or the column \
                         '{column}' from the SELECT"
                    ),
                )
            } else {
                let earlier = keys[..index].iter().find(|earlier| same(earlier, key))?;
                (
                    format!("the earlier [[surrogate_key]] '{}'", earlier.value),
                    format!("drop one of the two [[surrogate_key]] blocks, or rename '{name}'"),
                )
            };
            Some(
                Diagnostic::error(
                    E075,
                    model_name,
                    format!(
                        "[[surrogate_key]] '{name}' has the same name as {other}. The run adds \
                         the key as a new column, so the output would hold the name twice"
                    ),
                )
                .with_suggestion(drop_one),
            )
        })
        .collect();
    (diagnostics, column_clashes)
}

/// Each provable output name of `sql`'s outermost projection, with whether it
/// was written quoted. A name written both ways is left out, and unparsable SQL
/// records nothing.
pub(crate) fn written_quoting(sql: &str, dialect: ParseDialect) -> HashMap<String, bool> {
    let Ok(statements) = dialect.parse(sql) else {
        return HashMap::new();
    };
    let [Statement::Query(query)] = statements.as_slice() else {
        return HashMap::new();
    };
    let mut quoting: HashMap<String, Option<bool>> = HashMap::new();
    for ident in output_projection(query)
        .into_iter()
        .flatten()
        .flat_map(provable_names)
    {
        let quoted = ident.quote_style.is_some();
        quoting
            .entry(ident.value.clone())
            .and_modify(|seen| {
                if *seen != Some(quoted) {
                    *seen = None;
                }
            })
            .or_insert(Some(quoted));
    }
    quoting
        .into_iter()
        .filter_map(|(name, quoted)| Some((name, quoted?)))
        .collect()
}

/// An identifier as written: quoted or not.
fn written_ident(name: &str, quoted: bool) -> Ident {
    if quoted {
        Ident::with_quote('"', name)
    } else {
        Ident::new(name)
    }
}

/// Whether a warehouse `dialect` stands for can read `a` and `b`, both written
/// unquoted, as one column. `true` when it is not known.
pub(crate) fn can_be_one_unquoted_name(dialect: ParseDialect, a: &str, b: &str) -> bool {
    same_name(dialect.with_names, &Ident::new(a), &Ident::new(b)) != Some(false)
}

/// Whether `model`'s outermost projection names `column`, whatever the quoting
/// ([`can_be_one_unquoted_name`]).
pub(crate) fn projects_name(model: &Model, dialect: ParseDialect, column: &str) -> bool {
    let Ok(statements) = dialect.parse(&model.sql) else {
        return false;
    };
    let [Statement::Query(query)] = statements.as_slice() else {
        return false;
    };
    output_projection(query).is_some_and(|projection| {
        projection
            .iter()
            .flat_map(provable_names)
            .any(|name| can_be_one_unquoted_name(dialect, &name.value, column))
    })
}

/// The provable output names `model`'s outermost projection repeats, with how
/// often each appears, matched by the rules of each warehouse in `target`.
/// The contract check reads these (`E062`, #2613).
pub(crate) fn repeated_names_for(model: &Model, target: &OperandTarget) -> Vec<(String, usize)> {
    repeated_output_names(
        &model.sql,
        &NameFold::for_target(target),
        target.parse_dialect(),
    )
}

/// How the names of a contract on a model that runs on `target` compare with
/// the model's output names (`E062`, `E063`).
pub(crate) fn contract_name_case(target: &OperandTarget) -> ContractNameCase {
    let folds = NameFold::for_target(target);
    if !folds.contains(&NameFold::AsSpelled) {
        ContractNameCase::Ignored
    } else if folds.len() == 1 {
        ContractNameCase::AsSpelled
    } else {
        ContractNameCase::Mixed
    }
}

/// The provable output names the outermost projection repeats under any of
/// `folds`, with how often each appears, in projection order. Unparsable SQL
/// repeats nothing.
fn repeated_output_names(
    sql: &str,
    folds: &[NameFold],
    dialect: ParseDialect,
) -> Vec<(String, usize)> {
    let Ok(statements) = dialect.parse(sql) else {
        return Vec::new();
    };
    let [Statement::Query(query)] = statements.as_slice() else {
        return Vec::new();
    };
    let Some(projection) = output_projection(query) else {
        return Vec::new();
    };
    let names: Vec<&Ident> = projection.iter().flat_map(provable_names).collect();

    // One entry per repeat, merged across the rules by the case-blind name so
    // a repeat that several rules see is reported once. Two repeats one rule
    // tells apart (`id, id, ID, ID` on ClickHouse) both stay, unless they are
    // spelled the same (`id, id, "id", "id"` on Snowflake).
    let mut repeated: Vec<(String, usize)> = Vec::new();
    for fold in folds {
        let earlier = repeated.len();
        for (name, count) in repeated_under(&names, *fold) {
            let at = repeated.iter().position(|(s, _)| *s == name).or_else(|| {
                repeated[..earlier]
                    .iter()
                    .position(|(s, _)| s.eq_ignore_ascii_case(&name))
            });
            match at.map(|at| &mut repeated[at]) {
                Some(entry) => entry.1 = entry.1.max(count),
                None => repeated.push((name, count)),
            }
        }
    }
    repeated
}

/// The names that repeat under one rule, with their counts, in order.
fn repeated_under(names: &[&Ident], fold: NameFold) -> Vec<(String, usize)> {
    // Key: the rule's identity. Value: (first spelling, count).
    let mut counts: HashMap<(bool, String), (String, usize)> = HashMap::new();
    let mut order: Vec<(bool, String)> = Vec::new();
    for ident in names {
        let key = fold.key(ident);
        let entry = counts.entry(key.clone()).or_insert_with(|| {
            order.push(key);
            (ident.value.clone(), 0)
        });
        entry.1 += 1;
    }
    order
        .into_iter()
        .filter_map(|key| counts.remove(&key))
        .filter(|(_, count)| *count > 1)
        .collect()
}

/// The projection that names the query's output: the outermost `SELECT`, or
/// the first branch of a set operation.
fn output_projection(query: &Query) -> Option<&[SelectItem]> {
    let mut body = query.body.as_ref();
    loop {
        match body {
            SetExpr::Select(select) => return Some(&select.projection),
            SetExpr::Query(inner) => body = inner.body.as_ref(),
            SetExpr::SetOperation { left, .. } => body = left.as_ref(),
            SetExpr::Values(_)
            | SetExpr::Insert(_)
            | SetExpr::Update(_)
            | SetExpr::Delete(_)
            | SetExpr::Merge(_)
            | SetExpr::Table(_) => return None,
        }
    }
}

/// The output names of one projection item that do not depend on the
/// warehouse's naming rules.
fn provable_names(item: &SelectItem) -> Vec<&Ident> {
    match item {
        SelectItem::ExprWithAlias { alias, .. } => vec![alias],
        SelectItem::ExprWithAliases { aliases, .. } => aliases.iter().collect(),
        SelectItem::UnnamedExpr(Expr::Identifier(ident)) => vec![ident],
        SelectItem::UnnamedExpr(Expr::CompoundIdentifier(parts)) => {
            parts.last().into_iter().collect()
        }
        SelectItem::UnnamedExpr(_)
        | SelectItem::QualifiedWildcard(..)
        | SelectItem::Wildcard(_) => Vec::new(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Repeats with no known target dialect.
    fn repeated(sql: &str) -> Vec<(String, usize)> {
        repeated_output_names(
            sql,
            &NameFold::for_target(&OperandTarget::Unconfigured),
            ParseDialect::UNTARGETED,
        )
    }

    /// Repeats for a model that runs on `dialect`.
    fn repeated_on(dialect: OperandDialect, sql: &str) -> Vec<(String, usize)> {
        repeated_output_names(
            sql,
            &NameFold::for_target(&Some(dialect).into()),
            ParseDialect::UNTARGETED,
        )
    }

    #[test]
    fn qualified_columns_with_one_name_repeat() {
        assert_eq!(
            repeated("SELECT a.id, b.id FROM a JOIN b ON a.k = b.k"),
            [("id".to_string(), 2)]
        );
    }

    #[test]
    fn an_alias_and_a_column_with_one_name_repeat() {
        assert_eq!(
            repeated("SELECT id, other AS ID, x FROM t"),
            [("id".to_string(), 2)]
        );
    }

    #[test]
    fn distinct_names_do_not_repeat() {
        assert!(repeated("SELECT a.id, b.id AS b_id FROM a JOIN b ON a.k = b.k").is_empty());
    }

    #[test]
    fn stars_and_unnamed_expressions_are_ignored() {
        assert!(repeated("SELECT *, id FROM t").is_empty());
        assert!(repeated("SELECT a.*, b.* FROM a JOIN b ON a.id = b.id").is_empty());
        assert!(repeated("SELECT a, CAST(a AS INT), UPPER(a) FROM t").is_empty());
    }

    #[test]
    fn with_no_known_dialect_a_quoted_name_matches_only_its_own_spelling() {
        assert!(repeated(r#"SELECT "id", ID FROM t"#).is_empty());
        assert!(repeated(r#"SELECT "Id", "id" FROM t"#).is_empty());
        assert_eq!(
            repeated(r#"SELECT "id" AS "id", t."id" FROM t"#),
            [("id".to_string(), 2)]
        );
    }

    #[test]
    fn duckdb_databricks_bigquery_and_trino_ignore_case_even_when_quoted() {
        for dialect in [
            OperandDialect::DuckDb,
            OperandDialect::Databricks,
            OperandDialect::BigQuery,
            OperandDialect::Trino,
        ] {
            assert_eq!(
                repeated_on(dialect, r#"SELECT a.id, b."ID" FROM a JOIN b ON a.k = b.k"#),
                [("id".to_string(), 2)],
                "{dialect:?}"
            );
            assert_eq!(
                repeated_on(dialect, r#"SELECT "Id", "id" FROM t"#),
                [("Id".to_string(), 2)],
                "{dialect:?}"
            );
        }
    }

    #[test]
    fn snowflake_folds_unquoted_names_to_upper_case() {
        let snowflake = OperandDialect::Snowflake;
        assert_eq!(
            repeated_on(snowflake, r#"SELECT "ID", id FROM t"#),
            [("ID".to_string(), 2)]
        );
        assert!(repeated_on(snowflake, r#"SELECT "id", ID FROM t"#).is_empty());
        assert!(repeated_on(snowflake, r#"SELECT "Id", "id" FROM t"#).is_empty());
    }

    #[test]
    fn postgres_and_redshift_fold_unquoted_names_to_lower_case() {
        for dialect in [OperandDialect::Postgres, OperandDialect::Redshift] {
            assert_eq!(
                repeated_on(dialect, r#"SELECT "id", ID FROM t"#),
                [("id".to_string(), 2)],
                "{dialect:?}"
            );
            assert!(
                repeated_on(dialect, r#"SELECT "ID", id FROM t"#).is_empty(),
                "{dialect:?}"
            );
        }
    }

    #[test]
    fn sql_server_keeps_the_conservative_rule() {
        let sql_server = OperandDialect::SqlServer;
        assert!(repeated_on(sql_server, r#"SELECT "ID", id FROM t"#).is_empty());
        assert_eq!(
            repeated_on(sql_server, "SELECT ID, id FROM t"),
            [("ID".to_string(), 2)]
        );
    }

    #[test]
    fn case_folds_only_ascii_letters() {
        // Unicode lower-cases the Kelvin sign (U+212A) to `k`; a warehouse
        // need not. Comparing non-ASCII letters exactly keeps this from a
        // false repeat.
        for dialect in [
            OperandDialect::DuckDb,
            OperandDialect::Databricks,
            OperandDialect::BigQuery,
            OperandDialect::Trino,
        ] {
            assert!(
                repeated_on(dialect, "SELECT k, \"\u{212A}\" FROM t").is_empty(),
                "{dialect:?}"
            );
        }
        // ASCII letters still fold.
        assert_eq!(
            repeated_on(OperandDialect::DuckDb, r#"SELECT id, "ID" FROM t"#),
            [("id".to_string(), 2)]
        );
    }

    #[test]
    fn unquoted_folds_touch_only_ascii_letters() {
        // The SQL parser refuses a non-ASCII letter in an unquoted name
        // today, so these folds see only ASCII. Checked on the key directly,
        // so a wider parser cannot bring the Unicode fold back: Unicode
        // upper-cases `ß` to `SS`, which would make Snowflake's unquoted
        // `straße` match a quoted `"STRASSE"`.
        let snowflake = NameFold::UnquotedUpper;
        assert_ne!(
            snowflake.key(&Ident::new("straße")),
            snowflake.key(&Ident::with_quote('"', "STRASSE"))
        );
        for fold in [NameFold::UnquotedLower, NameFold::Conservative] {
            assert_eq!(
                fold.key(&Ident::new("\u{212A}")),
                (false, "\u{212A}".to_string()),
                "{fold:?}"
            );
        }
        assert_eq!(snowflake.key(&Ident::new("id")), (false, "ID".to_string()));
    }

    /// ClickHouse keeps names that differ only by case apart, quoted or not
    /// (#3264).
    #[test]
    fn clickhouse_compares_names_as_spelled() {
        let on = |dialects: &[OperandDialect], unruled: &str, sql: &str| {
            let target = OperandTarget::Targets {
                dialects: dialects.to_vec(),
                unruled: vec![unruled.to_string()],
            };
            repeated_output_names(
                sql,
                &NameFold::for_target(&target),
                ParseDialect::UNTARGETED,
            )
        };
        let id = |count| ("id".to_string(), count);
        assert!(on(&[], "clickhouse", "SELECT id, sk AS ID FROM up").is_empty());
        assert!(on(&[], "ClickHouse", r#"SELECT "id", "ID" FROM up"#).is_empty());
        assert_eq!(on(&[], "clickhouse", "SELECT id, id FROM up"), [id(2)]);
        assert_eq!(on(&[], "clickhouse", r#"SELECT "id", id FROM up"#), [id(2)]);
        assert_eq!(
            on(&[], "clickhouse", "SELECT id, ID, id, ID FROM up"),
            [id(2), ("ID".to_string(), 2)]
        );
        // The model also runs on a warehouse that ignores case.
        let duckdb = [OperandDialect::DuckDb];
        assert_eq!(on(&duckdb, "clickhouse", "SELECT id, ID FROM up"), [id(2)]);
        // Snowflake keeps `"id"` and `id` apart; ClickHouse does not.
        let snowflake = [OperandDialect::Snowflake];
        assert_eq!(
            on(&snowflake, "clickhouse", r#"SELECT "id", id FROM up"#),
            [id(2)]
        );
        // One rule tells the two pairs apart, but both are spelled `id`.
        let pairs = r#"SELECT id, id, "id", "id" FROM up"#;
        assert_eq!(on(&snowflake, "custom", pairs), [id(2)]);
        assert_eq!(on(&snowflake, "clickhouse", pairs), [id(4)]);
        // A warehouse Rocky does not know keeps the conservative rule.
        assert_eq!(on(&[], "custom", "SELECT id, ID FROM up"), [id(2)]);
        // Postgres and ClickHouse count each spelling on its own.
        assert_eq!(
            on(
                &[OperandDialect::Postgres],
                "clickhouse",
                r#"SELECT "id", "id", "ID", "ID", "ID" FROM up"#
            ),
            [id(2), ("ID".to_string(), 3)]
        );
    }

    #[test]
    fn contract_names_count_case_where_clickhouse_is_a_target() {
        let on = |dialects: &[OperandDialect], unruled: &[&str]| {
            contract_name_case(&OperandTarget::Targets {
                dialects: dialects.to_vec(),
                unruled: unruled.iter().map(ToString::to_string).collect(),
            })
        };
        let duckdb = [OperandDialect::DuckDb];
        assert_eq!(on(&[], &["clickhouse"]), ContractNameCase::AsSpelled);
        assert_eq!(on(&duckdb, &["clickhouse"]), ContractNameCase::Mixed);
        assert_eq!(on(&[], &["clickhouse", "spark"]), ContractNameCase::Mixed);
        assert_eq!(on(&duckdb, &[]), ContractNameCase::Ignored);
        assert_eq!(on(&[], &["custom"]), ContractNameCase::Ignored);
        assert_eq!(
            contract_name_case(&OperandTarget::Unconfigured),
            ContractNameCase::Ignored
        );
    }

    #[test]
    fn clickhouse_beside_another_unruled_warehouse_keeps_the_conservative_rule() {
        for other in ["spark", "custom"] {
            let target = OperandTarget::Targets {
                dialects: Vec::new(),
                unruled: vec!["clickhouse".to_string(), other.to_string()],
            };
            assert_eq!(
                repeated_output_names(
                    "SELECT id, ID FROM up",
                    &NameFold::for_target(&target),
                    ParseDialect::UNTARGETED,
                ),
                [("id".to_string(), 2)],
                "{other}"
            );
        }
    }

    #[test]
    fn a_model_on_several_warehouses_is_checked_under_each_rule() {
        let target = OperandTarget::Targets {
            dialects: vec![OperandDialect::Snowflake, OperandDialect::DuckDb],
            unruled: Vec::new(),
        };
        assert_eq!(
            repeated_output_names(
                r#"SELECT "id", ID FROM t"#,
                &NameFold::for_target(&target),
                ParseDialect::UNTARGETED
            ),
            [("id".to_string(), 2)]
        );
    }

    #[test]
    fn only_the_outermost_projection_counts() {
        assert!(
            repeated("WITH c AS (SELECT a.id, b.id FROM a JOIN b ON a.k = b.k) SELECT 1 AS id")
                .is_empty()
        );
        assert!(repeated("SELECT x FROM (SELECT id, id FROM t) AS s").is_empty());
        assert_eq!(
            repeated("SELECT id, id FROM t UNION ALL SELECT a, b FROM u"),
            [("id".to_string(), 2)]
        );
    }

    fn key_diagnostics(dialect: OperandDialect, sql: &str, star_repeats: &[&str]) -> usize {
        key_diagnostics_on(&Some(dialect).into(), &["sk"], sql, star_repeats)
    }

    /// How many `E075` a model with one key block per name in `keys` gets.
    fn key_diagnostics_on(
        target: &OperandTarget,
        keys: &[&str],
        sql: &str,
        star_repeats: &[&str],
    ) -> usize {
        let sidecar: String = keys
            .iter()
            .map(|key| format!("[[surrogate_key]]\nname = \"{key}\"\ncolumns = [\"id\"]\n"))
            .collect();
        let dir = tempfile::tempdir().unwrap();
        std::fs::write(dir.path().join("m.toml"), sidecar).unwrap();
        let model = Model {
            config: toml::from_str(
                "name = \"m\"\n[target]\ncatalog = \"c\"\nschema = \"s\"\ntable = \"m\"\n",
            )
            .unwrap(),
            drop_existing_kind: None,
            sql: sql.to_string(),
            file_path: dir.path().join("m.sql"),
            contract_path: None,
        };
        let repeats: Vec<String> = star_repeats.iter().map(ToString::to_string).collect();
        check_surrogate_key_names(&model, target, &repeats, &HashMap::new())
            .0
            .len()
    }

    #[test]
    fn a_surrogate_key_name_compares_as_the_warehouse_compares_it() {
        use OperandDialect::{DuckDb, Postgres, Snowflake};
        // The run writes the key unquoted.
        assert_eq!(key_diagnostics(Snowflake, r#"SELECT "SK" FROM t"#, &[]), 1);
        assert_eq!(key_diagnostics(Snowflake, r#"SELECT "sk" FROM t"#, &[]), 0);
        assert_eq!(key_diagnostics(Postgres, r#"SELECT "sk" FROM t"#, &[]), 1);
        assert_eq!(key_diagnostics(Postgres, r#"SELECT "SK" FROM t"#, &[]), 0);
        assert_eq!(key_diagnostics(DuckDb, r#"SELECT "Sk" FROM t"#, &[]), 1);
        // With no recorded quoting, only a warehouse that ignores case is
        // certain.
        assert_eq!(key_diagnostics(DuckDb, "SELECT * FROM up", &["sk"]), 1);
        assert_eq!(key_diagnostics(Snowflake, "SELECT * FROM up", &["sk"]), 0);
    }

    /// A name written both ways, or not provable, has no recorded quoting.
    #[test]
    fn written_quoting_records_only_certain_names() {
        let quoting = written_quoting(
            r#"SELECT a, "B", t."c" AS d, e AS "F", upper(g), x, "x" FROM t"#,
            ParseDialect::UNTARGETED,
        );
        let mut found: Vec<(&str, bool)> = quoting
            .iter()
            .map(|(name, quoted)| (name.as_str(), *quoted))
            .collect();
        found.sort_unstable();
        assert_eq!(
            found,
            [("B", true), ("F", true), ("a", false), ("d", false)]
        );
    }

    /// ClickHouse compares names as spelled, quoted or not, so it builds a
    /// table with both `sk` and `SK`.
    #[test]
    fn a_surrogate_key_in_another_case_is_accepted_on_clickhouse_alone() {
        let on = |dialects: &[OperandDialect], unruled: &str| OperandTarget::Targets {
            dialects: dialects.to_vec(),
            unruled: vec![unruled.to_string()],
        };
        let clickhouse = on(&[], "clickhouse");
        let count = |target: &OperandTarget, keys: &[&str], sql: &str| {
            key_diagnostics_on(target, keys, sql, &[])
        };
        assert_eq!(count(&clickhouse, &["SK"], "SELECT id, sk FROM up"), 0);
        assert_eq!(count(&clickhouse, &["sk", "SK"], "SELECT id FROM up"), 0);
        assert_eq!(
            key_diagnostics_on(&clickhouse, &["SK"], "SELECT * FROM up", &["sk"]),
            0
        );
        // Spelled the same, they are one column there too.
        assert_eq!(count(&clickhouse, &["sk"], "SELECT id, sk FROM up"), 1);
        assert_eq!(count(&clickhouse, &["sk"], "SELECT \"sk\" FROM up"), 1);
        assert_eq!(count(&clickhouse, &["sk", "sk"], "SELECT id FROM up"), 1);
        // The model also runs on DuckDB, which ignores case.
        let both = on(&[OperandDialect::DuckDb], "clickhouse");
        assert_eq!(count(&both, &["SK"], "SELECT id, sk FROM up"), 1);
        assert_eq!(
            key_diagnostics_on(&both, &["sk"], "SELECT * FROM up", &["sk"]),
            1
        );
        // A warehouse Rocky does not know: only a certain match counts.
        let custom = on(&[], "custom");
        assert_eq!(count(&custom, &["SK"], "SELECT id, sk FROM up"), 0);
        assert_eq!(count(&custom, &["sk"], "SELECT id, sk FROM up"), 1);
        // Spark ignores case by default.
        let spark = on(&[], "spark");
        assert_eq!(count(&spark, &["SK"], "SELECT id, sk FROM up"), 1);
    }
}
