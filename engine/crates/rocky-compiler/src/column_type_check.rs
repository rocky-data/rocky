//! Calls and branch lists DuckDB refuses for the type of a source column
//! (E069 / W069, E070 / W070; #2686).
//!
//! - **E069**: a column argument no DuckDB overload takes, `lower(qty)`.
//! - **E070**: `CASE` / `COALESCE` branches with no common type,
//!   `coalesce(qty, status)`.
//!
//! # The rule: a column is judged only when its source is proven
//!
//! A wrong type here refuses a model DuckDB runs. So this is an allow-list
//! that stands apart from Rocky's type inference, which may guess. A column
//! is judged only when every step from the expression to one column of one
//! source schema is one of these:
//!
//! - A relation in `FROM` is a plain table name that names a source with a
//!   known schema, or a CTE or derived table whose every output name is
//!   known. Everything else is *opaque*: a table function, `UNNEST`,
//!   `PIVOT`, a set operation, `VALUES`, a name Rocky does not resolve, a
//!   column-list alias, time travel, a sample, a recursive CTE.
//! - A project model is opaque, by its name and by its target table.
//! - `alias.column` is judged when one relation has that alias and that
//!   column. A longer name (`o.payload.qty`) is not judged.
//! - A bare `column` is judged when no relation in scope is opaque, exactly
//!   one has the column, no `USING`, `NATURAL` or semi-like join merges or
//!   hides columns, and no select-list alias reuses the name.
//! - A CTE or derived table passes a column on only as a plain column or a
//!   plain `*`.
//!
//! Only the select list, `WHERE` and a plain join's `ON` are read. `HAVING`,
//! `QUALIFY`, `GROUP BY` and `ORDER BY` can read an alias in place of the
//! column. An expression that holds a lambda, `->`, a dot-call chain or a
//! `COLUMNS(...)`-like expansion is not read at all.
//!
//! # Severity
//!
//! An error when DuckDB is shown to bind the expression
//! ([`crate::set_operation::bound_exprs`]) and the source schema is a seed or
//! a live read. Otherwise a warning. Not bound includes every CTE body, every
//! ephemeral model, and an argument of another call.
//!
//! A schema-cache entry always gives a warning, even inside `[cache.schemas]
//! trusted_max_age_seconds`. The cache drops the catalog from its key and does
//! not record the warehouse that wrote the entry. So an entry may describe a
//! table in another catalog or warehouse than the one the model reads (#2954).
//!
//! It is also a warning when the seed's text has a statement that may change
//! the DuckDB session ([`SeedFunctions::session_change`]). `SET
//! old_implicit_casting = true` makes DuckDB accept what these checks refuse,
//! and `SET search_path` makes a bare name read another table. (`rocky test`
//! and `rocky ci` set their own search path before each model, so there the
//! second only costs an error DuckDB then gives.)

use crate::operand_check::TargetDialects;
use rocky_sql::dialect::ParseDialect;
use std::collections::{HashMap, HashSet};
use std::ops::ControlFlow;

use indexmap::IndexMap;
use sqlparser::ast::{
    self, Expr, Ident, JoinConstraint, JoinOperator, ObjectName, ObjectNamePart, Query, Select,
    SelectItem, SetExpr, Spanned, Statement, TableAlias, TableFactor, TableWithJoins, Visit,
    Visitor,
};

use rocky_sql::with_names::{WithNames, WithRead};

use crate::diagnostic::{Diagnostic, E069, E070, SourceSpan, W069, W070};
use crate::duckdb_signatures::{self, ArgClass};
use crate::function_check::{SeedFunctions, seed_name_key};
use crate::operand_check::{OperandDialect, OperandTarget};
use crate::source_refs::{SourceProvenance, SourceSchemaOrigin};
use crate::types::{RockyType, TypedColumn};
use crate::udf::FunctionRegistry;

/// Report E069 / W069 and E070 / W070 for every model that runs on DuckDB.
///
/// `typed_models` holds the source schemas beside the models; `provenance`
/// says which keys are sources and where each schema came from. A key with
/// no origin there is never judged. `seeds` and `registry` name the project's
/// own functions, which are not judged against DuckDB's built-ins.
/// `written_for` is the dialect `[portability] target_dialect` names: a
/// project written for another dialect is not judged.
#[allow(clippy::too_many_arguments)]
pub fn check_column_types(
    models: &[rocky_core::models::Model],
    typed_models: &IndexMap<String, Vec<TypedColumn>>,
    provenance: &SourceProvenance,
    registry: &FunctionRegistry,
    seeds: &SeedFunctions,
    target_for: &dyn Fn(&str) -> OperandTarget,
    written_for: Option<OperandDialect>,
    dialects: &TargetDialects,
) -> Vec<Diagnostic> {
    if written_for.is_some_and(|w| w != OperandDialect::DuckDb) {
        return Vec::new();
    }
    let sources = Sources::new(models, typed_models, provenance);
    if sources.by_key.is_empty() {
        return Vec::new();
    }
    let mut out = Vec::new();
    for model in models {
        let on_duckdb = matches!(
            target_for(&model.config.name),
            OperandTarget::Targets { dialects, .. } if dialects.contains(&OperandDialect::DuckDb)
        );
        if on_duckdb {
            check_model(
                model,
                &sources,
                registry,
                seeds,
                &mut out,
                dialects.parse_dialect(&model.config.name),
            );
        }
    }
    out
}

/// A column proven to be one column of one source schema.
#[derive(Debug, Clone)]
struct Proven {
    class: ArgClass,
    ty: RockyType,
    origin: Origin,
}

/// Where a source schema came from.
#[derive(Debug, Clone, Copy)]
struct Origin {
    /// Current enough for an error.
    current: bool,
    /// Read from the seed file, not from the warehouse.
    seed: bool,
}

/// What a relation's columns are known to be: every output name, lower-cased,
/// and for a proven column its type.
type Columns = HashMap<String, Option<Proven>>;

/// A relation in scope. `columns` is `None` when it is opaque.
struct Rel {
    binding: Option<String>,
    columns: Option<Columns>,
}

/// The CTEs in scope, matched by DuckDB's rules (#3038); `None`
/// is opaque.
type Ctes = WithNames<Option<Columns>>;

struct Sources<'a> {
    by_key: HashMap<String, (&'a [TypedColumn], Origin)>,
    /// Lower-cased model names and target tables.
    model_tables: HashSet<String>,
    /// Lower-cased target schemas, and DuckDB's default schema.
    model_schemas: HashSet<String>,
}

impl<'a> Sources<'a> {
    fn new(
        models: &[rocky_core::models::Model],
        typed_models: &'a IndexMap<String, Vec<TypedColumn>>,
        provenance: &SourceProvenance,
    ) -> Self {
        let mut by_key = HashMap::new();
        let mut collided = HashSet::new();
        for (key, origin) in &provenance.origins {
            let Some(columns) = typed_models.get(key).filter(|c| !c.is_empty()) else {
                continue;
            };
            let (current, seed) = match origin {
                SourceSchemaOrigin::Seed => (true, true),
                SourceSchemaOrigin::Live => (true, false),
                // Never current: the entry is not tied to one catalog or
                // warehouse (#2954).
                SourceSchemaOrigin::Cache { .. } => (false, false),
            };
            let origin = Origin { current, seed };
            let lower = key.to_lowercase();
            if by_key
                .insert(lower.clone(), (columns.as_slice(), origin))
                .is_some()
            {
                collided.insert(lower);
            }
        }
        for key in collided {
            by_key.remove(&key);
        }
        let mut model_tables = HashSet::new();
        let mut model_schemas = HashSet::from(["main".to_string()]);
        for model in models {
            model_tables.insert(model.config.name.to_lowercase());
            model_tables.insert(model.config.target.table.to_lowercase());
            model_schemas.insert(model.config.target.schema.to_lowercase());
        }
        Self {
            by_key,
            model_tables,
            model_schemas,
        }
    }

    /// The columns of the source a table name reads, or `None`: a project
    /// model, or no source schema.
    fn columns(&self, parts: &[String]) -> Option<Columns> {
        let (table, qualifiers) = parts.split_last()?;
        let may_be_model = self.model_tables.contains(table)
            && qualifiers
                .last()
                .is_none_or(|schema| self.model_schemas.contains(schema));
        if may_be_model {
            return None;
        }
        let (columns, origin) = self.by_key.get(&parts.join("."))?;
        let mut out = Columns::new();
        for column in *columns {
            let proven = ArgClass::of(&column.data_type).map(|class| Proven {
                class,
                ty: column.data_type.clone(),
                origin: *origin,
            });
            if out.insert(column.name.to_lowercase(), proven).is_some() {
                return None;
            }
        }
        Some(out)
    }
}

/// The lower-cased parts of a name made only of identifiers.
fn name_parts(name: &ObjectName) -> Option<Vec<String>> {
    name.0
        .iter()
        .map(|part| match part {
            ObjectNamePart::Identifier(ident) => Some(ident.value.to_lowercase()),
            ObjectNamePart::Function(_) => None,
        })
        .collect()
}

/// A single-quoted name is a file or a string to DuckDB, not a table.
fn is_table_name(name: &ObjectName) -> bool {
    name.0.iter().all(
        |part| matches!(part, ObjectNamePart::Identifier(ident) if ident.quote_style != Some('\'')),
    )
}

fn check_model(
    model: &rocky_core::models::Model,
    sources: &Sources<'_>,
    registry: &FunctionRegistry,
    seeds: &SeedFunctions,
    out: &mut Vec<Diagnostic>,
    dialect: ParseDialect,
) {
    let Ok(statements) = dialect.parse(&model.sql) else {
        return;
    };
    let [Statement::Query(query)] = statements.as_slice() else {
        return;
    };
    // An ephemeral model only reaches DuckDB as a CTE, a warning place.
    let bound = if matches!(
        model.config.strategy,
        rocky_core::models::StrategyConfig::Ephemeral
    ) {
        HashSet::new()
    } else {
        crate::set_operation::bound_exprs(query)
    };
    let mut check = Check {
        model,
        sources,
        registry,
        seeds,
        bound,
        out,
    };
    // The checks judge what DuckDB binds, and DuckDB reads the CTE whatever
    // else the model runs on: its rule, not the target's.
    check.query(
        query,
        &Ctes::new(crate::with_names::rules_of(OperandDialect::DuckDb)),
    );
}

struct Check<'m, 'a> {
    model: &'m rocky_core::models::Model,
    sources: &'m Sources<'a>,
    registry: &'m FunctionRegistry,
    seeds: &'m SeedFunctions,
    /// The expressions DuckDB is shown to bind.
    bound: HashSet<*const Expr>,
    out: &'m mut Vec<Diagnostic>,
}

/// The relations one expression can read.
struct Scope<'s> {
    rels: &'s [Rel],
    /// Joins that merge or hide no column.
    plain_joins: bool,
    /// Lower-cased select-list aliases.
    aliases: &'s HashSet<String>,
}

impl Scope<'_> {
    fn proven(&self, expr: &Expr) -> Option<&Proven> {
        let mut inner = expr;
        while let Expr::Nested(e) = inner {
            inner = e;
        }
        match inner {
            Expr::Identifier(column) => {
                let name = column.value.to_lowercase();
                if !self.plain_joins || self.aliases.contains(&name) {
                    return None;
                }
                let mut found = None;
                for rel in self.rels {
                    let columns = rel.columns.as_ref()?;
                    if let Some(column) = columns.get(&name) {
                        if found.is_some() {
                            return None;
                        }
                        found = Some(column);
                    }
                }
                found?.as_ref()
            }
            Expr::CompoundIdentifier(parts) => {
                let [qualifier, column] = parts.as_slice() else {
                    return None;
                };
                self.relation(qualifier)?
                    .columns
                    .as_ref()?
                    .get(&column.value.to_lowercase())?
                    .as_ref()
            }
            _ => None,
        }
    }

    /// The one relation bound to `qualifier`. None when a relation in scope
    /// binds names that are not listed.
    fn relation(&self, qualifier: &Ident) -> Option<&Rel> {
        if self
            .rels
            .iter()
            .any(|rel| rel.binding.is_none() && rel.columns.is_none())
        {
            return None;
        }
        let name = qualifier.value.to_lowercase();
        let mut named = self
            .rels
            .iter()
            .filter(|rel| rel.binding.as_deref() == Some(name.as_str()));
        let first = named.next()?;
        named.next().is_none().then_some(first)
    }
}

impl Check<'_, '_> {
    /// Check `query` and return its output columns when every one is known.
    fn query(&mut self, query: &Query, ctes: &Ctes) -> Option<Columns> {
        if !query.pipe_operators.is_empty() {
            return None;
        }
        let mut ctes = ctes.clone();
        if let Some(with) = &query.with {
            if with.recursive {
                // A body that reads its own name reads the CTE, not a table.
                for cte in &with.cte_tables {
                    ctes.insert(&cte.alias.name, None);
                }
            }
            for cte in &with.cte_tables {
                let columns = self.query(&cte.query, &ctes);
                let known = !with.recursive && cte.alias.columns.is_empty();
                ctes.insert(&cte.alias.name, columns.filter(|_| known));
            }
        }
        self.body(&query.body, &ctes)
    }

    fn body(&mut self, body: &SetExpr, ctes: &Ctes) -> Option<Columns> {
        match body {
            SetExpr::Select(select) => self.select(select, ctes),
            SetExpr::Query(query) => self.query(query, ctes),
            SetExpr::SetOperation { left, right, .. } => {
                self.body(left, ctes);
                self.body(right, ctes);
                None
            }
            _ => None,
        }
    }

    fn select(&mut self, select: &Select, ctes: &Ctes) -> Option<Columns> {
        if !select.lateral_views.is_empty()
            || !select.connect_by.is_empty()
            || select.exclude.is_some()
            || select.value_table_mode.is_some()
            || !matches!(select.flavor, ast::SelectFlavor::Standard)
        {
            return None;
        }
        let aliases: HashSet<String> = select
            .projection
            .iter()
            .filter_map(|item| match item {
                SelectItem::ExprWithAlias { expr, alias }
                    if !matches!(expr, Expr::Identifier(i)
                        if i.value.to_lowercase() == alias.value.to_lowercase()) =>
                {
                    Some(alias.value.to_lowercase())
                }
                _ => None,
            })
            .collect();
        let mut rels = Vec::new();
        let mut plain_joins = true;
        for from in &select.from {
            self.from(from, ctes, &aliases, &mut rels, &mut plain_joins);
        }
        let scope = Scope {
            rels: &rels,
            plain_joins,
            aliases: &aliases,
        };
        for item in &select.projection {
            if let SelectItem::UnnamedExpr(expr) | SelectItem::ExprWithAlias { expr, .. } = item {
                self.expr(expr, &scope, ctes);
            }
        }
        if let Some(selection) = &select.selection {
            self.expr(selection, &scope, ctes);
        }
        output_columns(select, &scope)
    }

    fn from(
        &mut self,
        from: &TableWithJoins,
        ctes: &Ctes,
        aliases: &HashSet<String>,
        rels: &mut Vec<Rel>,
        plain_joins: &mut bool,
    ) {
        let start = rels.len();
        let mut plain = true;
        rels.push(self.factor(&from.relation, ctes));
        for join in &from.joins {
            rels.push(self.factor(&join.relation, ctes));
            let constraint = match &join.join_operator {
                JoinOperator::Join(c)
                | JoinOperator::Inner(c)
                | JoinOperator::Left(c)
                | JoinOperator::LeftOuter(c)
                | JoinOperator::Right(c)
                | JoinOperator::RightOuter(c)
                | JoinOperator::FullOuter(c) => Some(c),
                JoinOperator::CrossJoin(JoinConstraint::None) => None,
                _ => {
                    plain = false;
                    continue;
                }
            };
            match constraint {
                Some(JoinConstraint::On(on)) => {
                    // `ON` reads only the relations joined so far.
                    let scope = Scope {
                        rels: &rels[start..],
                        plain_joins: plain,
                        aliases,
                    };
                    self.expr(on, &scope, ctes);
                }
                Some(JoinConstraint::None) | None => {}
                Some(
                    JoinConstraint::Using(_)
                    | JoinConstraint::UsingAlias(..)
                    | JoinConstraint::Natural,
                ) => plain = false,
            }
        }
        *plain_joins &= plain;
    }

    fn factor(&mut self, factor: &TableFactor, ctes: &Ctes) -> Rel {
        match factor {
            TableFactor::Table {
                name,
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
            } if with_hints.is_empty()
                && partitions.is_empty()
                && index_directives.is_empty()
                && is_table_name(name) =>
            {
                let parts = name_parts(name).unwrap_or_default();
                let with_read = if parts.len() == 1 {
                    ctes.get(&name.to_string())
                } else {
                    WithRead::NotACte
                };
                let columns = match with_read {
                    WithRead::Cte(cte) => cte.clone(),
                    // The warehouse, or a setting Rocky cannot read, decides
                    // which one this reads: name neither.
                    WithRead::SomeCte | WithRead::Unsure => None,
                    WithRead::NotACte => self.sources.columns(&parts),
                };
                Rel {
                    binding: binding(alias.as_ref()).or_else(|| parts.last().cloned()),
                    columns: columns.filter(|_| plain_alias(alias.as_ref())),
                }
            }
            TableFactor::Derived {
                subquery,
                alias,
                sample: None,
                ..
            } => {
                let columns = self.query(subquery, ctes);
                Rel {
                    binding: binding(alias.as_ref()),
                    columns: columns.filter(|_| plain_alias(alias.as_ref())),
                }
            }
            // A parenthesised join binds names this scope does not list, and
            // the rest are not plain relations. Their alias, when they have
            // one, is not read, so an opaque relation without a binding
            // stands for them: nothing is judged beside one.
            _ => Rel {
                binding: None,
                columns: None,
            },
        }
    }

    /// Check one expression of a `SELECT`, then the subqueries in it.
    fn expr(&mut self, expr: &Expr, scope: &Scope<'_>, ctes: &Ctes) {
        if hides_names(expr) {
            return;
        }
        let _ = expr.visit(&mut Nodes {
            check: self,
            scope,
            ctes,
            depth: 0,
        });
    }

    fn node(&mut self, expr: &Expr, scope: &Scope<'_>) {
        match expr {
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
                self.branches(expr, "CASE", &branches, scope);
            }
            Expr::Function(function) => self.call(expr, function, scope),
            _ => {}
        }
    }

    /// E069 / W069, and E070 / W070 for `COALESCE`.
    fn call(&mut self, at: &Expr, function: &ast::Function, scope: &Scope<'_>) {
        let [ObjectNamePart::Identifier(ident)] = function.name.0.as_slice() else {
            return;
        };
        if ident.quote_style.is_some() {
            return;
        }
        let Some(count) = crate::function_check::plain_argument_count(function) else {
            return;
        };
        let ast::FunctionArguments::List(list) = &function.args else {
            return;
        };
        let args: Vec<&Expr> = list
            .args
            .iter()
            .filter_map(|arg| match arg {
                ast::FunctionArg::Unnamed(ast::FunctionArgExpr::Expr(e)) => Some(e),
                _ => None,
            })
            .collect();
        let name = &ident.value;
        let lower = name.to_ascii_lowercase();
        if lower == "coalesce" {
            self.branches(at, "COALESCE", &args, scope);
            return;
        }
        // Not a DuckDB built-in, the project's own, or another check's:
        // E042 judges its aggregates, E068 a wrong argument count.
        if crate::function_check::is_special_form(&lower)
            || self.registry.declares(&lower)
            || self.seeds.names.contains(&seed_name_key(name))
            || crate::operand_check::judges_aggregate(&lower.to_ascii_uppercase())
            || duckdb_signatures::refuses_count(&lower, count)
        {
            return;
        }
        let refused = args.iter().enumerate().find_map(|(position, arg)| {
            let proven = scope.proven(arg)?;
            duckdb_signatures::refuses_argument(&lower, count, position, proven.class)
                .then_some((position, *arg, proven))
        });
        let Some((position, arg, proven)) = refused else {
            return;
        };
        let bound = self.is_bound(at);
        if let Some(seed) = self.unreadable_seed(bound, proven.origin.current, false) {
            // The call may be a macro of the seed that could not be read.
            let file = self.model.file_path.display().to_string();
            let (line, col) = self.position(at);
            self.out
                .push(crate::function_check::unreadable_seed_diagnostic(
                    self.model, name, seed, &file, line, col,
                ));
            return;
        }
        let accepted: Vec<&str> = duckdb_signatures::accepted_classes(&lower, count, position)
            .into_iter()
            .map(class_name)
            .collect();
        let takes = if accepted.is_empty() {
            String::new()
        } else {
            format!(" That argument can be: {}.", accepted.join(", "))
        };
        let message = format!(
            "DuckDB has no `{name}` that takes {} as argument {} of {count}: `{arg}` is {}{}.{takes}",
            class_name(proven.class),
            position + 1,
            proven.ty,
            from_seed(proven),
        );
        let suggestion = format!(
            "cast `{arg}` to a type `{name}` takes, or pass another column. If `{name}` is a \
             macro created outside Rocky, call it schema-qualified (`main.{name}(...)`), which \
             Rocky does not check"
        );
        let current = proven.origin.current;
        let suggestion = suggestion + seed_hint(proven.origin.seed);
        self.emit(at, E069, W069, bound, current, &message, &suggestion);
    }

    /// E070 / W070. Every branch must be a proven column or `NULL`: any other
    /// branch (a literal, a computed value, a JSON column) can change the
    /// type DuckDB settles on.
    fn branches(&mut self, at: &Expr, construct: &str, branches: &[&Expr], scope: &Scope<'_>) {
        let mut columns: Vec<(&Expr, &Proven)> = Vec::new();
        for &branch in branches {
            if matches!(branch, Expr::Value(v) if v.value == ast::Value::Null) {
                continue;
            }
            let Some(proven) = scope.proven(branch) else {
                return;
            };
            columns.push((branch, proven));
        }
        let Some((first, a)) = columns.first() else {
            return;
        };
        let Some((other, b)) = columns
            .iter()
            .find(|(_, p)| branch_group(p.class) != branch_group(a.class))
        else {
            return;
        };
        let message = format!(
            "{construct} mixes `{first}` ({}{}) and `{other}` ({}{}). DuckDB has no common type \
             for them.",
            a.ty,
            from_seed(a),
            b.ty,
            from_seed(b),
        );
        let suggestion = "cast the branches to one type, or return another column".to_string()
            + seed_hint(a.origin.seed || b.origin.seed);
        let current = columns.iter().all(|(_, p)| p.origin.current);
        let bound = self.is_bound(at);
        if let Some(seed) = self.unreadable_seed(bound, current, true) {
            // The seed that could not be read may change the DuckDB session.
            let file = self.model.file_path.display().to_string();
            let (line, col) = self.position(at);
            self.out
                .push(crate::function_check::unreadable_seed_branches_diagnostic(
                    self.model, construct, seed, &file, line, col,
                ));
            return;
        }
        self.emit(at, E070, W070, bound, current, &message, &suggestion);
    }

    /// The seed that could not be read, when E069 or E070 would be an error
    /// at this place. Rocky cannot tell what that seed creates or whether it
    /// changes the DuckDB session, so the check fails closed with E073
    /// (#2753, #2906). A warning stays a warning. `session` is true for
    /// E070, which only a seed file can change: a DuckDB adapter's database
    /// file that could not be opened (#2751) may hold a macro, but it does
    /// not change the session.
    fn unreadable_seed(
        &self,
        bound: bool,
        current: bool,
        session: bool,
    ) -> Option<&crate::function_check::UnreadableSeed> {
        if bound && current && self.seeds.session_change.is_none() {
            if session {
                self.seeds.unreadable_session()
            } else {
                self.seeds.unreadable_names()
            }
        } else {
            None
        }
    }

    fn is_bound(&self, expr: &Expr) -> bool {
        self.bound.contains(&std::ptr::from_ref(expr))
    }

    /// Where `at` starts. Line numbers only mean something when the SQL is
    /// the file's own text; a `.rocky` model reaches here as lowered SQL.
    fn position(&self, at: &Expr) -> (usize, usize) {
        let start = at.span().start;
        let is_sql = self
            .model
            .file_path
            .extension()
            .is_some_and(|ext| ext.eq_ignore_ascii_case("sql"));
        if is_sql && start.line > 0 {
            (start.line as usize, start.column as usize)
        } else {
            (1, 1)
        }
    }

    #[allow(clippy::too_many_arguments)]
    fn emit(
        &mut self,
        at: &Expr,
        error: &str,
        warning: &str,
        bound: bool,
        current: bool,
        message: &str,
        suggestion: &str,
    ) {
        let model = &self.model.config.name;
        let diagnostic = if bound && current && self.seeds.session_change.is_none() {
            Diagnostic::error(
                error,
                model,
                format!("{message} DuckDB refuses the query before it reads any data."),
            )
        } else {
            let why = if !current {
                "This is a warning because Rocky cannot confirm the source's schema is current."
                    .to_string()
            } else if let Some(statement) = self.seeds.session_change.filter(|_| bound) {
                format!(
                    "This is a warning because `data/seed.sql` may run `{statement}`, which can \
                     change the types or the tables DuckDB reads."
                )
            } else {
                "This is a warning because Rocky cannot confirm that DuckDB checks this place, \
                 such as a CTE or an argument of another call."
                    .to_string()
            };
            Diagnostic::warning(warning, model, format!("{message} {why}"))
        };
        let (line, col) = self.position(at);
        self.out.push(
            diagnostic
                .with_suggestion(suggestion)
                .with_span(SourceSpan {
                    file: self.model.file_path.display().to_string(),
                    line,
                    col,
                }),
        );
    }
}

/// Walks one expression: judges each node outside a subquery, and hands each
/// outermost subquery to [`Check::query`] with its own scope.
struct Nodes<'n, 'm, 'a, 's> {
    check: &'n mut Check<'m, 'a>,
    scope: &'n Scope<'s>,
    ctes: &'n Ctes,
    depth: usize,
}

impl Visitor for Nodes<'_, '_, '_, '_> {
    type Break = ();

    fn pre_visit_query(&mut self, query: &Query) -> ControlFlow<()> {
        if self.depth == 0 {
            self.check.query(query, self.ctes);
        }
        self.depth += 1;
        ControlFlow::Continue(())
    }

    fn post_visit_query(&mut self, _query: &Query) -> ControlFlow<()> {
        self.depth -= 1;
        ControlFlow::Continue(())
    }

    fn pre_visit_expr(&mut self, expr: &Expr) -> ControlFlow<()> {
        if self.depth == 0 {
            self.check.node(expr, self.scope);
        }
        ControlFlow::Continue(())
    }
}

/// The output columns of a `SELECT`, or `None` when a name is not known.
/// DuckDB renames a repeated output name, so a repeat makes it unknown too.
fn output_columns(select: &Select, scope: &Scope<'_>) -> Option<Columns> {
    let mut out = Columns::new();
    let mut add = |name: String, column: Option<Proven>| out.insert(name, column).is_none();
    for item in &select.projection {
        let known = match item {
            SelectItem::UnnamedExpr(expr) => {
                let name = match expr {
                    Expr::Identifier(column) => column,
                    Expr::CompoundIdentifier(parts) if parts.len() == 2 => &parts[1],
                    _ => return None,
                };
                add(name.value.to_lowercase(), scope.proven(expr).cloned())
            }
            SelectItem::ExprWithAlias { expr, alias } => {
                if crate::set_operation::expands_to_columns(expr) {
                    return None;
                }
                add(alias.value.to_lowercase(), scope.proven(expr).cloned())
            }
            SelectItem::Wildcard(options) => {
                if *options != ast::WildcardAdditionalOptions::default() || !scope.plain_joins {
                    return None;
                }
                let mut all_new = true;
                for rel in scope.rels {
                    for (name, column) in rel.columns.as_ref()? {
                        all_new &= add(name.clone(), column.clone());
                    }
                }
                all_new
            }
            SelectItem::QualifiedWildcard(
                ast::SelectItemQualifiedWildcardKind::ObjectName(name),
                options,
            ) => {
                let [ObjectNamePart::Identifier(qualifier)] = name.0.as_slice() else {
                    return None;
                };
                if *options != ast::WildcardAdditionalOptions::default() {
                    return None;
                }
                let mut all_new = true;
                for (name, column) in scope.relation(qualifier)?.columns.as_ref()? {
                    all_new &= add(name.clone(), column.clone());
                }
                all_new
            }
            _ => return None,
        };
        if !known {
            return None;
        }
    }
    Some(out)
}

fn binding(alias: Option<&TableAlias>) -> Option<String> {
    alias.map(|alias| alias.name.value.to_lowercase())
}

/// No alias, or one that renames no column. A join keyword Rocky's parser
/// read as an alias (`a SEMI JOIN b`) is not one.
fn plain_alias(alias: Option<&TableAlias>) -> bool {
    alias.is_none_or(|alias| {
        alias.columns.is_empty()
            && alias.at.is_none()
            && !["semi", "anti", "asof", "positional"]
                .contains(&alias.name.value.to_lowercase().as_str())
    })
}

/// Whether `expr` holds a form whose names need not be columns in scope: a
/// lambda (`->` may start one whose body the parser split), a dot-call chain,
/// or a call that expands to several columns.
fn hides_names(expr: &Expr) -> bool {
    struct Finder;
    impl Visitor for Finder {
        type Break = ();
        fn pre_visit_expr(&mut self, expr: &Expr) -> ControlFlow<()> {
            match expr {
                Expr::Lambda(_)
                | Expr::CompoundFieldAccess { .. }
                | Expr::JsonAccess { .. }
                | Expr::BinaryOp {
                    op: ast::BinaryOperator::Arrow | ast::BinaryOperator::Assignment,
                    ..
                } => ControlFlow::Break(()),
                _ => ControlFlow::Continue(()),
            }
        }
    }
    crate::set_operation::expands_to_columns(expr) || expr.visit(&mut Finder).is_break()
}

/// Says in a message that a column's type is the seed file's.
fn from_seed(column: &Proven) -> &'static str {
    if column.origin.seed {
        " in the seed file `data/seed.sql`"
    } else {
        ""
    }
}

/// The rest of a suggestion when a type is the seed file's.
fn seed_hint(seed: bool) -> &'static str {
    if seed {
        ". If the real table has another type, correct the seed file"
    } else {
        ""
    }
}

fn class_name(class: ArgClass) -> &'static str {
    match class {
        ArgClass::Numeric => "a number",
        ArgClass::Text => "text",
        ArgClass::Boolean => "a boolean",
        ArgClass::Date => "a date",
        ArgClass::Timestamp => "a timestamp",
    }
}

/// The groups of [`ArgClass`] DuckDB can give one common type in `CASE` and
/// `COALESCE`. Branches from two groups never bind. Within a group the result
/// can depend on the branch order, so that is not judged.
fn branch_group(class: ArgClass) -> u8 {
    match class {
        ArgClass::Numeric | ArgClass::Boolean => 0,
        ArgClass::Text => 1,
        ArgClass::Date | ArgClass::Timestamp => 2,
    }
}

#[cfg(test)]
mod tests;
