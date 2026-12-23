//! Missing-column checks against external source schemas (E041 / W041) and
//! complete in-project upstream models (E039), and missing-table checks
//! against the schemas they live in (E045 / W045, see
//! [`check_source_table_refs`]).
//!
//! The type checker treats a reference it cannot resolve as
//! [`crate::types::RockyType::Unknown`]. This module proves a reference
//! absent instead, against two kinds of relation:
//!
//! - **External sources** — the `FROM raw.orders` tables Rocky knows only
//!   through [`crate::compile::CompilerConfig::source_schemas`]
//!   ([`check_source_column_refs`], E041 / W041).
//! - **Upstream models** whose output names are complete
//!   ([`check_upstream_model_column_refs`], E039, called by the type checker
//!   per model). The model's own SQL decides its output, so absence is always
//!   an error.
//!
//! The rest of this page describes sources; models follow the same binding
//! rules, with the model's output columns in place of a schema.
//!
//! Absence is only a fact when two things hold:
//!
//! 1. **The schema is trustworthy.** Every source schema carries a
//!    [`SourceSchemaOrigin`]: introspected live in this invocation, read from
//!    the schema cache (with its timestamp), or derived from a seed file. A
//!    source with no recorded origin is never checked. Live and
//!    trusted-fresh cache schemas yield the `E041` error; seed and aged cache
//!    schemas yield the `W041` warning, because the warehouse may already
//!    carry the column. [`SourceProvenance::strict`] escalates every `W041`
//!    to `E041`.
//! 2. **The reference binds unambiguously.** A small binder walks each
//!    `SELECT` scope. A name is reported only when every relation it could
//!    resolve against — in its own scope and every enclosing scope, for
//!    correlated and implicitly-lateral subqueries — is a known source, and
//!    none of them, no `SELECT` alias, and no relation binding matches it. A
//!    CTE, derived table, in-project model, table function or any other
//!    relation whose columns Rocky cannot enumerate makes the name
//!    unprovable, and it stays `Unknown`. A qualified `a.b` is reported only
//!    when `a` names exactly one source binding and cannot also be a column
//!    (a struct field access such as `payload.field`). A qualified star
//!    `a.* EXCLUDE (..)` follows the same rule, asked of the star's own
//!    scope only (#2653).
//!
//! Quoted names are never reported: this dialect parses `"shipped"` as an
//! identifier, but BigQuery (and Databricks by default) read it as a string.
//! Neither are `_`-prefixed names, the warehouses' metadata-column convention.
//!
//! Anything the binder does not model — set-operation `ORDER BY`, window
//! specs, lambdas, `LATERAL VIEW`, 3-part references, function arguments that
//! may be keywords (`DATEADD(day, …)`) — is skipped, never guessed.

use crate::operand_check::TargetDialects;
use rocky_sql::dialect::ParseDialect;
use rocky_sql::with_names::{NameRules, WithNames, WithRead, same_name};
use std::collections::{HashMap, HashSet};

use chrono::{DateTime, Utc};
use sqlparser::ast::{
    self, Expr, FunctionArg, FunctionArgExpr, FunctionArguments, GroupByExpr, Ident, InTarget,
    JoinConstraint, JoinOperator, Query, Select, SelectItem, SetExpr, Statement, TableFactor,
    TableWithJoins,
};

use crate::diagnostic::{Diagnostic, E039, E041, E045, SourceSpan, W041, W045};
use crate::types::TypedColumn;

/// Where a source schema handed to the compiler came from.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SourceSchemaOrigin {
    /// Introspected from the warehouse during this invocation.
    Live,
    /// Read from the persisted schema cache.
    Cache {
        /// When the entry was written.
        cached_at: DateTime<Utc>,
        /// Whether the entry is younger than
        /// `[cache.schemas] trusted_max_age_seconds`. The loader decides this
        /// against its own clock so the check itself stays deterministic.
        trusted: bool,
    },
    /// Derived from a seed file (`rocky compile --with-seed`).
    Seed,
}

impl SourceSchemaOrigin {
    fn describe(&self) -> String {
        match self {
            Self::Live => "schema introspected from the warehouse during this run".to_string(),
            Self::Cache { cached_at, .. } => format!(
                "schema from the schema cache, written {}",
                cached_at.to_rfc3339_opts(chrono::SecondsFormat::Secs, true)
            ),
            Self::Seed => "schema from the seed file".to_string(),
        }
    }

    fn is_current(&self) -> bool {
        match self {
            Self::Live => true,
            Self::Cache { trusted, .. } => *trusted,
            Self::Seed => false,
        }
    }
}

/// Provenance of the source schemas in a compile, keyed like
/// [`crate::compile::CompilerConfig::source_schemas`].
///
/// The default — no origins, not strict — disables the check entirely, which
/// is what every caller that does not know where its schemas came from gets.
#[derive(Debug, Clone, Default)]
pub struct SourceProvenance {
    /// Origin of each source schema. A source schema with no entry here is
    /// never used to prove a column absent.
    pub origins: HashMap<String, SourceSchemaOrigin>,
    /// Escalate findings against seed and untrusted cache schemas from `W041`
    /// to `E041` (`--strict-sources` / `[cache.schemas] strict_sources`).
    pub strict: bool,
}

impl SourceProvenance {
    /// Record the same origin for every key.
    pub fn uniform<'a>(
        keys: impl IntoIterator<Item = &'a String>,
        origin: &SourceSchemaOrigin,
    ) -> Self {
        Self {
            origins: keys.into_iter().map(|key| (key.clone(), *origin)).collect(),
            strict: false,
        }
    }

    /// Builder: set [`Self::strict`].
    #[must_use]
    pub fn with_strict(mut self, strict: bool) -> Self {
        self.strict = strict;
        self
    }
}

/// Where a known relation's column list came from.
#[derive(Clone, Copy)]
enum Provenance<'a> {
    /// An external source schema.
    Source(&'a SourceSchemaOrigin),
    /// An in-project upstream model whose output names are complete.
    Model,
}

impl Provenance<'_> {
    fn is_current(&self) -> bool {
        match self {
            Self::Source(origin) => origin.is_current(),
            Self::Model => true,
        }
    }

    fn describe(&self) -> String {
        match self {
            Self::Source(origin) => origin.describe(),
            Self::Model => "in-project model with a complete output".to_string(),
        }
    }
}

/// A relation whose column set is known well enough to prove absence: a
/// source schema, or a complete upstream model.
struct KnownSource<'a> {
    key: &'a str,
    /// The name a bare read spells to reach this relation, as written. Read
    /// only for a relation in [`Binder::bare`].
    read_as: &'a str,
    columns: HashSet<String>,
    display_columns: Vec<&'a str>,
    origin: Provenance<'a>,
    /// An upstream `merge` model: its table can still hold a column its SQL
    /// no longer selects (#2707). Always `false` for a source schema.
    merge_table: bool,
}

impl KnownSource<'_> {
    fn has(&self, lower: &str) -> bool {
        self.columns.contains(lower)
    }
}

#[derive(Clone)]
enum RelKind<'s, 'a> {
    Source(&'s KnownSource<'a>),
    /// A relation whose column set Rocky cannot enumerate.
    Opaque,
}

#[derive(Clone)]
struct Rel<'s, 'a> {
    /// Name the relation is addressable by (alias, or the last part of a
    /// table name), with its quotes. `None` when the relation has no usable
    /// name.
    binding: Option<Ident>,
    kind: RelKind<'s, 'a>,
}

#[derive(Clone, Default)]
struct Scope<'s, 'a> {
    rels: Vec<Rel<'s, 'a>>,
    /// Lower-cased `SELECT` aliases. Treated as visible everywhere in the
    /// scope: DuckDB resolves lateral aliases in the projection, `WHERE`,
    /// `GROUP BY` and `HAVING`.
    aliases: HashSet<String>,
}

enum Resolution<'s, 'a> {
    Resolved,
    /// Cannot tell — stay `Unknown`.
    Unprovable,
    Missing(Vec<&'s KnownSource<'a>>),
}

struct Finding<'s, 'a> {
    column: String,
    sources: Vec<&'s KnownSource<'a>>,
    line: u64,
    col: u64,
}

struct Binder<'s, 'a> {
    /// Known relations a qualified read (`schema.table`, ...) binds to, keyed
    /// by the lower-cased dotted name.
    sources: &'s HashMap<String, KnownSource<'a>>,
    /// Known relations a bare read (`FROM orders`) binds to, keyed by the
    /// lower-cased name. Only upstream models are here.
    bare: &'s HashMap<String, KnownSource<'a>>,
    /// How the target compares a qualifier or a `FROM` name with a name in
    /// scope.
    rules: NameRules,
    findings: Vec<Finding<'s, 'a>>,
}

/// Check every model for direct references to columns absent from a source
/// schema with known provenance. See the module docs for when it fires.
pub fn check_source_column_refs(
    models: &[rocky_core::models::Model],
    source_schemas: &HashMap<String, Vec<TypedColumn>>,
    provenance: &SourceProvenance,
    dialects: &TargetDialects,
) -> Vec<Diagnostic> {
    if provenance.origins.is_empty() {
        return Vec::new();
    }
    let sources = known_sources(source_schemas, provenance);
    if sources.is_empty() {
        return Vec::new();
    }
    let bare = HashMap::new();
    let mut diagnostics = Vec::new();
    for model in models {
        diagnostics.extend(check_model(
            model,
            &sources,
            &bare,
            provenance.strict,
            dialects.parse_dialect(&model.config.name),
        ));
    }
    diagnostics
}

/// One upstream model of a reader, with its complete output column names.
pub(crate) struct UpstreamModelColumns<'a> {
    /// The model's name, as the message shows it.
    pub(crate) name: &'a str,
    /// Whether a bare read of [`Self::name`] reaches this model.
    pub(crate) bare_binding: bool,
    /// The name a bare read spells to reach this model, as written: its target
    /// table, or its own name when it is ephemeral.
    pub(crate) read_as: &'a str,
    /// Every output column name, including columns the model's strategy adds
    /// (snapshot metadata).
    pub(crate) columns: Vec<&'a str>,
    /// Whether the model's strategy is `merge`. Its table keeps a column the
    /// SQL stopped selecting, so E039 says the column may still be there.
    pub(crate) merge: bool,
}

/// E039 for every direct reference in `model` to a column that a complete
/// upstream model does not output. Same binder and rules as the source check;
/// only `upstreams` read by their bare name are known relations, so a read of
/// anything else (a qualified target name included) keeps the name
/// unprovable. `rocky run --defer` relies on this: it rewrites exactly the
/// bare reads to external tables and then drops E039.
pub(crate) fn check_upstream_model_column_refs(
    model: &rocky_core::models::Model,
    upstreams: &[UpstreamModelColumns<'_>],
    dialect: ParseDialect,
) -> Vec<Diagnostic> {
    if upstreams.is_empty() {
        return Vec::new();
    }
    fn known<'a>(up: &UpstreamModelColumns<'a>) -> KnownSource<'a> {
        KnownSource {
            key: up.name,
            read_as: up.read_as,
            columns: up.columns.iter().map(|c| c.to_lowercase()).collect(),
            display_columns: up.columns.clone(),
            origin: Provenance::Model,
            merge_table: up.merge,
        }
    }
    let bare: HashMap<String, KnownSource<'_>> = upstreams
        .iter()
        .filter(|up| up.bare_binding)
        .map(|up| (up.name.to_lowercase(), known(up)))
        .collect();
    if bare.is_empty() {
        return Vec::new();
    }
    check_model(model, &HashMap::new(), &bare, false, dialect)
}

/// Index source schemas by lower-cased key. Keys that collide
/// case-insensitively are dropped: Rocky cannot tell which one a reference
/// reads.
fn known_sources<'a>(
    source_schemas: &'a HashMap<String, Vec<TypedColumn>>,
    provenance: &'a SourceProvenance,
) -> HashMap<String, KnownSource<'a>> {
    let mut out: HashMap<String, KnownSource<'a>> = HashMap::new();
    let mut collided: HashSet<String> = HashSet::new();
    for (key, columns) in source_schemas {
        let Some(origin) = provenance.origins.get(key) else {
            continue;
        };
        // An empty column list is not a schema; it proves nothing.
        if columns.is_empty() {
            continue;
        }
        let lower = key.to_lowercase();
        if out.contains_key(&lower) {
            collided.insert(lower);
            continue;
        }
        out.insert(
            lower,
            KnownSource {
                key,
                read_as: key,
                columns: columns.iter().map(|c| c.name.to_lowercase()).collect(),
                display_columns: columns.iter().map(|c| c.name.as_str()).collect(),
                origin: Provenance::Source(origin),
                merge_table: false,
            },
        );
    }
    for key in collided {
        out.remove(&key);
    }
    out
}

fn check_model(
    model: &rocky_core::models::Model,
    sources: &HashMap<String, KnownSource<'_>>,
    bare: &HashMap<String, KnownSource<'_>>,
    strict: bool,
    dialect: ParseDialect,
) -> Vec<Diagnostic> {
    let Ok(statements) = dialect.parse(&model.sql) else {
        return Vec::new();
    };
    let [Statement::Query(query)] = statements.as_slice() else {
        return Vec::new();
    };
    let mut binder = Binder {
        sources,
        bare,
        rules: dialect.with_names,
        findings: Vec::new(),
    };
    binder.check_query(query, &[], &WithNames::new(dialect.with_names));

    let model_name = model.config.name.as_str();
    let file = model.file_path.display().to_string();
    let sql_offset = sql_position_in_file(model);

    let mut seen: HashSet<(String, Vec<&str>)> = HashSet::new();
    let mut diagnostics = Vec::new();
    for finding in binder.findings {
        let mut keys: Vec<&str> = finding.sources.iter().map(|s| s.key).collect();
        keys.sort_unstable();
        keys.dedup();
        if !seen.insert((finding.column.to_lowercase(), keys)) {
            continue;
        }
        let mut diagnostic = build_diagnostic(model_name, &finding, strict);
        let (line, col) = match sql_offset {
            Some((line_offset, col_offset)) if finding.line > 0 => {
                let line = finding.line as usize;
                let col = finding.col.max(1) as usize;
                if line == 1 {
                    (line + line_offset, col + col_offset)
                } else {
                    (line + line_offset, col)
                }
            }
            _ => (1, 1),
        };
        diagnostic = diagnostic.with_span(SourceSpan {
            file: file.clone(),
            line,
            col,
        });
        diagnostics.push(diagnostic);
    }
    diagnostics
}

/// Where the model SQL the binder parsed starts in its `.sql` file, as
/// `(lines before, columns before on that line)`.
///
/// `None` when the parsed text is not a verbatim slice of the file: a `.rocky`
/// model's lowered SQL, or SQL rewritten by `@var()` substitution. Frontmatter
/// (`---toml`) before the body is accounted for by the offset.
fn sql_position_in_file(model: &rocky_core::models::Model) -> Option<(usize, usize)> {
    if !model
        .file_path
        .extension()
        .is_some_and(|ext| ext.eq_ignore_ascii_case("sql"))
    {
        return None;
    }
    let text = std::fs::read_to_string(&model.file_path).ok()?;
    let start = text.find(model.sql.as_str())?;
    let before = &text[..start];
    let line_start = before.rfind('\n').map_or(0, |i| i + 1);
    Some((
        before.matches('\n').count(),
        before[line_start..].chars().count(),
    ))
}

fn build_diagnostic(model_name: &str, finding: &Finding<'_, '_>, strict: bool) -> Diagnostic {
    let column = finding.column.as_str();
    let mut sources = finding.sources.clone();
    sources.sort_by_key(|s| s.key);
    sources.dedup_by_key(|s| s.key);
    if sources
        .iter()
        .all(|s| matches!(s.origin, Provenance::Model))
    {
        let message = match sources.as_slice() {
            [single] => format!(
                "column '{column}' does not exist in complete upstream model '{}'",
                single.key
            ),
            many => format!(
                "column '{column}' does not exist in any complete upstream model in scope: {}",
                many.iter()
                    .map(|s| format!("'{}'", s.key))
                    .collect::<Vec<_>>()
                    .join(", ")
            ),
        };
        let mut suggestion = format!(
            "{}. Use a column the upstream model produces, or add the intended derivation \
             upstream",
            close_names_hint(column, &sources)
        );
        let merges: Vec<String> = sources
            .iter()
            .filter(|s| s.merge_table)
            .map(|s| format!("'{}'", s.key))
            .collect();
        if !merges.is_empty() {
            // A merge never drops a column, so the table can still hold one
            // the SQL used to select (#2707). The compiler reads the SQL.
            let subject = match merges.as_slice() {
                [one] => format!("{one} is a merge model: its table"),
                many => format!("{} are merge models: their tables", many.join(", ")),
            };
            suggestion.push_str(&format!(
                ". {subject} may still hold '{column}' if the model's SQL used to select it, \
                 because a merge does not drop columns. The column is not in the model's \
                 output, so a read of it is refused"
            ));
        }
        return Diagnostic::error(E039, model_name, message).with_suggestion(suggestion);
    }
    let current = sources.iter().all(|s| s.origin.is_current());
    let is_error = current || strict;

    let where_ = match sources.as_slice() {
        [single] => format!("source '{}' ({})", single.key, single.origin.describe()),
        many => format!(
            "any source in scope: {}",
            many.iter()
                .map(|s| format!("'{}' ({})", s.key, s.origin.describe()))
                .collect::<Vec<_>>()
                .join(", ")
        ),
    };

    let mut suggestion = close_names_hint(column, &sources);
    if is_error {
        let message = if current {
            format!("column '{column}' does not exist in {where_}")
        } else {
            format!(
                "column '{column}' does not exist in {where_}; strict sources are on, so a \
                 possibly out-of-date schema is treated as authoritative"
            )
        };
        if !current {
            suggestion.push_str(
                ". If the warehouse has this column, refresh the schema: fix the seed file, or \
                 re-warm the cache with `rocky discover --with-schemas`",
            );
        }
        Diagnostic::error(E041, model_name, message).with_suggestion(suggestion)
    } else {
        suggestion.push_str(
            ". If the warehouse has this column, refresh the schema: fix the seed file, or \
             re-warm the cache with `rocky discover --with-schemas`. To make this an error, \
             pass `--strict-sources` or set `[cache.schemas] strict_sources = true`",
        );
        Diagnostic::warning(
            W041,
            model_name,
            format!("column '{column}' was not found in {where_}; the schema may be out of date"),
        )
        .with_suggestion(suggestion)
    }
}

/// "did you mean …" from edit distance, else the available column list.
fn close_names_hint(column: &str, sources: &[&KnownSource<'_>]) -> String {
    let wanted = column.to_lowercase();
    let threshold = (wanted.chars().count() / 3).max(1);
    let mut scored: Vec<(usize, &str)> = sources
        .iter()
        .flat_map(|s| s.display_columns.iter().copied())
        .map(|name| (strsim::levenshtein(&wanted, &name.to_lowercase()), name))
        .filter(|(distance, _)| *distance <= threshold)
        .collect();
    scored.sort_unstable();
    scored.dedup_by(|a, b| a.1.eq_ignore_ascii_case(b.1));
    if !scored.is_empty() {
        let names: Vec<String> = scored
            .iter()
            .take(3)
            .map(|(_, name)| format!("'{name}'"))
            .collect();
        return format!("did you mean {}?", names.join(" or "));
    }
    const MAX_LISTED: usize = 12;
    let mut all: Vec<&str> = sources
        .iter()
        .flat_map(|s| s.display_columns.iter().copied())
        .collect();
    let total = all.len();
    all.truncate(MAX_LISTED);
    let mut listed = all.join(", ");
    if total > MAX_LISTED {
        listed.push_str(&format!(", … ({} more)", total - MAX_LISTED));
    }
    format!("available columns: {listed}")
}

/// Names the warehouse resolves without any relation: niladic keywords and
/// pseudo-columns.
fn is_relation_free_name(lower: &str) -> bool {
    matches!(
        lower,
        "current_date"
            | "current_time"
            | "current_timestamp"
            | "current_user"
            | "current_role"
            | "current_catalog"
            | "current_schema"
            | "current_database"
            | "session_user"
            | "user"
            | "localtime"
            | "localtimestamp"
            | "sysdate"
            | "systimestamp"
            | "current_datetime"
            | "current_timezone"
            | "null"
            | "true"
            | "false"
    ) || crate::typecheck::is_warehouse_pseudo_column(lower)
        // Warehouse metadata columns are conventionally underscore-prefixed
        // and absent from introspected schemas (BigQuery `_FILE_NAME`,
        // `_TABLE_SUFFIX`; Databricks change-feed `_change_type`, …).
        || lower.starts_with('_')
}

/// Functions whose bare-identifier arguments are always column values.
///
/// Elsewhere a bare identifier argument can be a keyword the parser leaves as
/// an identifier (`DATEADD(day, 1, ts)`, `DATE_TRUNC(month, ts)` on
/// Snowflake), so it is not checked.
fn args_are_values(function: &str) -> bool {
    matches!(
        function,
        "count"
            | "sum"
            | "avg"
            | "min"
            | "max"
            | "any_value"
            | "first"
            | "last"
            | "median"
            | "stddev"
            | "stddev_pop"
            | "stddev_samp"
            | "variance"
            | "var_pop"
            | "var_samp"
            | "count_if"
            | "bool_and"
            | "bool_or"
            | "array_agg"
            | "list"
            | "string_agg"
            | "listagg"
            | "approx_count_distinct"
            | "coalesce"
            | "nullif"
            | "ifnull"
            | "nvl"
            | "greatest"
            | "least"
            | "abs"
            | "round"
            | "floor"
            | "ceil"
            | "ceiling"
            | "upper"
            | "lower"
            | "trim"
            | "ltrim"
            | "rtrim"
            | "length"
            | "concat"
            | "md5"
            | "sha256"
            | "hash"
    )
}

/// Whether `expr` contains a lambda. A lambda's parameters are not columns,
/// and `(v, i) -> v > i` parses as `((v, i) -> v) > i`, so an argument that
/// contains one anywhere is skipped whole.
fn contains_lambda(expr: &Expr) -> bool {
    use std::ops::ControlFlow;
    ast::visit_expressions(expr, |e| match e {
        Expr::Lambda(_)
        | Expr::BinaryOp {
            op: ast::BinaryOperator::Arrow,
            ..
        } => ControlFlow::Break(()),
        _ => ControlFlow::Continue(()),
    })
    .is_break()
}

fn is_value_operator(op: &ast::BinaryOperator) -> bool {
    use ast::BinaryOperator as Op;
    matches!(
        op,
        Op::Plus
            | Op::Minus
            | Op::Multiply
            | Op::Divide
            | Op::Modulo
            | Op::StringConcat
            | Op::Gt
            | Op::Lt
            | Op::GtEq
            | Op::LtEq
            | Op::Spaceship
            | Op::Eq
            | Op::NotEq
            | Op::And
            | Op::Or
            | Op::Xor
            | Op::BitwiseOr
            | Op::BitwiseAnd
            | Op::BitwiseXor
            | Op::DuckIntegerDivide
            | Op::MyIntegerDivide
    )
}

impl<'s, 'a> Binder<'s, 'a> {
    fn check_query(&mut self, query: &Query, chain: &[Scope<'s, 'a>], ctes: &WithNames<()>) {
        if !query.pipe_operators.is_empty() {
            return;
        }
        let mut visible_ctes = ctes.clone();
        if let Some(with) = &query.with {
            for cte in &with.cte_tables {
                visible_ctes.insert(&cte.alias.name, ());
            }
            for cte in &with.cte_tables {
                self.check_query(&cte.query, chain, &visible_ctes);
            }
        }
        // `ORDER BY` / `LIMIT` resolve against output names (and, for a set
        // operation, only those), so they are not checked.
        self.check_set_expr(&query.body, chain, &visible_ctes);
    }

    fn check_set_expr(&mut self, body: &SetExpr, chain: &[Scope<'s, 'a>], ctes: &WithNames<()>) {
        match body {
            SetExpr::Select(select) => self.check_select(select, chain, ctes),
            SetExpr::Query(query) => self.check_query(query, chain, ctes),
            SetExpr::SetOperation { left, right, .. } => {
                self.check_set_expr(left, chain, ctes);
                self.check_set_expr(right, chain, ctes);
            }
            _ => {}
        }
    }

    fn check_select(&mut self, select: &Select, chain: &[Scope<'s, 'a>], ctes: &WithNames<()>) {
        if !select.lateral_views.is_empty()
            || !select.connect_by.is_empty()
            || select.value_table_mode.is_some()
            || select.into.is_some()
            || select.flavor != ast::SelectFlavor::Standard
        {
            return;
        }

        let mut scope = Scope::default();
        let mut join_conditions: Vec<&Expr> = Vec::new();
        for table in &select.from {
            self.add_table_with_joins(table, &mut scope, chain, ctes, &mut join_conditions);
        }
        for item in &select.projection {
            match item {
                SelectItem::ExprWithAlias { alias, .. } => {
                    scope.aliases.insert(alias.value.to_lowercase());
                }
                SelectItem::ExprWithAliases { aliases, .. } => {
                    scope
                        .aliases
                        .extend(aliases.iter().map(|alias| alias.value.to_lowercase()));
                }
                // DuckDB's prefix alias `total: amount` parses as JSON access
                // on `total`; treat `total` as the alias it is.
                SelectItem::UnnamedExpr(Expr::JsonAccess { value, .. }) => {
                    if let Expr::Identifier(alias) = value.as_ref() {
                        scope.aliases.insert(alias.value.to_lowercase());
                    }
                }
                _ => {}
            }
        }

        let mut full = chain.to_vec();
        full.push(scope);
        // A top-level `USING` or `NATURAL` join merges key columns, which the
        // binder does not model; a star over such a scope is not checked. (A
        // join nested in parentheses is checked: merging never removes a
        // name, so presence is still provable.)
        let merged_join = select.from.iter().flat_map(|t| &t.joins).any(|join| {
            matches!(
                join_constraint(&join.join_operator),
                Some(
                    JoinConstraint::Using(_)
                        | JoinConstraint::UsingAlias(..)
                        | JoinConstraint::Natural
                )
            )
        });

        for condition in join_conditions {
            self.check_expr(condition, &full, ctes);
        }
        for item in &select.projection {
            match item {
                // `r'\d+'` / `E'\t'`: this dialect reads the string prefix as
                // an identifier and the literal as its alias.
                SelectItem::ExprWithAlias { alias, .. } if alias.quote_style == Some('\'') => {}
                SelectItem::UnnamedExpr(expr)
                | SelectItem::ExprWithAlias { expr, .. }
                | SelectItem::ExprWithAliases { expr, .. } => self.check_expr(expr, &full, ctes),
                SelectItem::Wildcard(options) => {
                    if let Some(scope) = full.last().filter(|_| !merged_join) {
                        self.check_star_options(options, &scope.rels.iter().collect::<Vec<_>>());
                    }
                    for (_, expr) in star_replace_exprs(options) {
                        self.check_expr(expr, &full, ctes);
                    }
                }
                SelectItem::QualifiedWildcard(
                    ast::SelectItemQualifiedWildcardKind::ObjectName(name),
                    options,
                ) => {
                    // `t.*` with a one-part qualifier names one relation of
                    // this scope; anything else is not checked.
                    if let (Some(scope), [part]) =
                        (full.last().filter(|_| !merged_join), name.0.as_slice())
                        && let Some(qualifier) = part.as_ident()
                        && qualifier.quote_style.is_none()
                    {
                        let lower = qualifier.value.to_lowercase();
                        // `payload.*` over a struct column `payload` expands
                        // the struct, on a warehouse that reads it so (#2653).
                        // Only the star's own scope is asked: a relation bound
                        // there shadows an outer column of the same name.
                        if !qualifier_may_be_a_column(std::slice::from_ref(scope), &lower)
                            && let Named::One(rel) = relation_named(scope, qualifier, self.rules)
                        {
                            self.check_star_options(options, &[rel]);
                        }
                    }
                    for (_, expr) in star_replace_exprs(options) {
                        self.check_expr(expr, &full, ctes);
                    }
                }
                _ => {}
            }
        }
        if let Some(selection) = &select.selection {
            self.check_expr(selection, &full, ctes);
        }
        if let GroupByExpr::Expressions(exprs, _) = &select.group_by {
            for expr in exprs {
                self.check_expr(expr, &full, ctes);
            }
        }
        if let Some(having) = &select.having {
            self.check_expr(having, &full, ctes);
        }
        if let Some(qualify) = &select.qualify {
            self.check_expr(qualify, &full, ctes);
        }
    }

    fn add_table_with_joins<'q>(
        &mut self,
        table: &'q TableWithJoins,
        scope: &mut Scope<'s, 'a>,
        chain: &[Scope<'s, 'a>],
        ctes: &WithNames<()>,
        join_conditions: &mut Vec<&'q Expr>,
    ) {
        self.add_factor(&table.relation, scope, chain, ctes, join_conditions);
        for join in &table.joins {
            self.add_factor(&join.relation, scope, chain, ctes, join_conditions);
            let constraint = join_constraint(&join.join_operator);
            if let Some(JoinConstraint::On(expr)) = constraint {
                join_conditions.push(expr);
            }
        }
    }

    fn add_factor<'q>(
        &mut self,
        factor: &'q TableFactor,
        scope: &mut Scope<'s, 'a>,
        chain: &[Scope<'s, 'a>],
        ctes: &WithNames<()>,
        join_conditions: &mut Vec<&'q Expr>,
    ) {
        match factor {
            TableFactor::Table {
                name,
                alias,
                args,
                with_hints,
                version,
                with_ordinality,
                partitions,
                json_path,
                sample,
                index_directives,
                inheritance: _,
            } => {
                let written = name.to_string();
                let last = name.0.last().and_then(|part| part.as_ident()).cloned();
                let parts: Option<Vec<&str>> = name
                    .0
                    .iter()
                    .map(|part| part.as_ident().map(|ident| ident.value.as_str()))
                    .collect();
                let binding = match alias {
                    Some(alias) => Some(alias.name.clone()),
                    None => parts.as_ref().and(last.clone()),
                };
                let plain = args.is_none()
                    && with_hints.is_empty()
                    && version.is_none()
                    && !*with_ordinality
                    && partitions.is_empty()
                    && json_path.is_none()
                    && sample.is_none()
                    && index_directives.is_empty()
                    && alias.as_ref().is_none_or(|alias| alias.columns.is_empty());
                let source = parts.filter(|_| plain).and_then(|parts| {
                    let dotted = parts.join(".").to_lowercase();
                    // A CTE shadows a single-part name, and a quoted
                    // dotted CTE name must still win over a source. A read
                    // that may be the CTE is not judged against the table.
                    let shadowed = |read: &str| ctes.get(read) != WithRead::NotACte;
                    if shadowed(&written) || (parts.len() > 1 && shadowed(&format!("\"{dotted}\"")))
                    {
                        None
                    } else if parts.len() == 1 {
                        // `"Orders"` is not the model `orders` where the
                        // target keeps a quoted name's case (#3183).
                        // The comparison is with the name as written, not the
                        // lower-cased key: ClickHouse keeps case (#3221).
                        self.bare.get(&dotted).filter(|known| {
                            last.as_ref().is_none_or(|read| {
                                same_name(self.rules, &Ident::new(known.read_as), read)
                                    != Some(false)
                            })
                        })
                    } else {
                        self.sources.get(&dotted)
                    }
                });
                scope.rels.push(Rel {
                    binding,
                    kind: source.map_or(RelKind::Opaque, RelKind::Source),
                });
            }
            TableFactor::Derived {
                subquery, alias, ..
            } => {
                // DuckDB plans a FROM-clause subquery as an implicit lateral
                // join, so it may read the relations listed before it.
                let mut inner_chain = chain.to_vec();
                inner_chain.push(Scope {
                    rels: scope.rels.clone(),
                    aliases: HashSet::new(),
                });
                self.check_query(subquery, &inner_chain, ctes);
                scope.rels.push(Rel {
                    binding: alias.as_ref().map(|a| a.name.clone()),
                    kind: RelKind::Opaque,
                });
            }
            TableFactor::NestedJoin {
                table_with_joins,
                alias: None,
            } => {
                self.add_table_with_joins(table_with_joins, scope, chain, ctes, join_conditions);
            }
            TableFactor::NestedJoin {
                alias: Some(alias), ..
            } => scope.rels.push(Rel {
                binding: Some(alias.name.clone()),
                kind: RelKind::Opaque,
            }),
            _ => scope.rels.push(Rel {
                binding: None,
                kind: RelKind::Opaque,
            }),
        }
    }

    fn check_expr(&mut self, expr: &Expr, chain: &[Scope<'s, 'a>], ctes: &WithNames<()>) {
        match expr {
            Expr::Identifier(ident) => self.check_unqualified(ident, chain),
            Expr::CompoundIdentifier(parts) => {
                if let [qualifier, column] = parts.as_slice() {
                    self.check_qualified(qualifier, column, chain);
                }
            }
            // Only ordinary operators: `x -> x + 1` (a lambda) and the JSON
            // arrows parse as `BinaryOp` too, and their left side is not a
            // column reference.
            Expr::BinaryOp { left, op, right } if is_value_operator(op) => {
                self.check_expr(left, chain, ctes);
                self.check_expr(right, chain, ctes);
            }
            Expr::IsDistinctFrom(left, right) | Expr::IsNotDistinctFrom(left, right) => {
                self.check_expr(left, chain, ctes);
                self.check_expr(right, chain, ctes);
            }
            Expr::UnaryOp { expr, .. }
            | Expr::Nested(expr)
            | Expr::IsNull(expr)
            | Expr::IsNotNull(expr)
            | Expr::IsTrue(expr)
            | Expr::IsNotTrue(expr)
            | Expr::IsFalse(expr)
            | Expr::IsNotFalse(expr)
            | Expr::Cast { expr, .. }
            | Expr::Extract { expr, .. } => self.check_expr(expr, chain, ctes),
            Expr::In {
                expr,
                target: InTarget::List(list),
                ..
            } => {
                self.check_expr(expr, chain, ctes);
                for item in list {
                    self.check_expr(item, chain, ctes);
                }
            }
            Expr::Between {
                expr, low, high, ..
            } => {
                self.check_expr(expr, chain, ctes);
                self.check_expr(low, chain, ctes);
                self.check_expr(high, chain, ctes);
            }
            Expr::Like { expr, pattern, .. } | Expr::ILike { expr, pattern, .. } => {
                self.check_expr(expr, chain, ctes);
                self.check_expr(pattern, chain, ctes);
            }
            Expr::Case {
                operand,
                conditions,
                else_result,
                ..
            } => {
                if let Some(operand) = operand {
                    self.check_expr(operand, chain, ctes);
                }
                for when in conditions {
                    self.check_expr(&when.condition, chain, ctes);
                    self.check_expr(&when.result, chain, ctes);
                }
                if let Some(else_result) = else_result {
                    self.check_expr(else_result, chain, ctes);
                }
            }
            Expr::Tuple(items) => {
                for item in items {
                    self.check_expr(item, chain, ctes);
                }
            }
            Expr::Function(function) => self.check_function(function, chain, ctes),
            Expr::Subquery(query)
            | Expr::Exists {
                subquery: query, ..
            } => {
                self.check_query(query, chain, ctes);
            }
            Expr::In {
                expr,
                target: InTarget::Subquery(subquery),
                ..
            } => {
                self.check_expr(expr, chain, ctes);
                self.check_query(subquery, chain, ctes);
            }
            // Lambdas bind their own parameters; struct, map, JSON and
            // subscript access, window specs and the rest are not modelled.
            _ => {}
        }
    }

    fn check_function(
        &mut self,
        function: &ast::Function,
        chain: &[Scope<'s, 'a>],
        ctes: &WithNames<()>,
    ) {
        let name = function
            .name
            .0
            .last()
            .and_then(|part| part.as_ident())
            .map(|ident| ident.value.to_lowercase())
            .unwrap_or_default();
        let bare_args_are_values = function.name.0.len() == 1 && args_are_values(&name);
        match &function.args {
            FunctionArguments::List(list) => {
                for arg in &list.args {
                    let arg_expr = match arg {
                        FunctionArg::Unnamed(arg)
                        | FunctionArg::Named { arg, .. }
                        | FunctionArg::ExprNamed { arg, .. } => arg,
                    };
                    let FunctionArgExpr::Expr(expr) = arg_expr else {
                        continue;
                    };
                    if (matches!(expr, Expr::Identifier(_)) && !bare_args_are_values)
                        || contains_lambda(expr)
                    {
                        continue;
                    }
                    self.check_expr(expr, chain, ctes);
                }
            }
            FunctionArguments::Subquery(query) => self.check_query(query, chain, ctes),
            FunctionArguments::None => {}
        }
        if let Some(filter) = &function.filter {
            self.check_expr(filter, chain, ctes);
        }
    }

    fn check_unqualified(&mut self, ident: &Ident, chain: &[Scope<'s, 'a>]) {
        // A quoted name is not provably a column: BigQuery, and Databricks by
        // default, read `"shipped"` as a string literal, while this dialect
        // parses it as an identifier.
        if ident.quote_style.is_some() {
            return;
        }
        if let Resolution::Missing(sources) = resolve_unqualified(chain, &ident.value) {
            self.record(ident, &ident.value, sources);
        }
    }

    fn check_qualified(&mut self, qualifier: &Ident, column: &Ident, chain: &[Scope<'s, 'a>]) {
        if qualifier.quote_style.is_some() || column.quote_style.is_some() {
            return;
        }
        if let Resolution::Missing(sources) =
            resolve_qualified(chain, qualifier, &column.value, self.rules)
        {
            self.record(column, &column.value, sources);
        }
    }

    /// A star's `EXCEPT`, `EXCLUDE` and `REPLACE` names must be columns of the
    /// relations the star expands: the warehouse rejects the query otherwise.
    /// A name is reported only when every one of `rels` is a known relation
    /// and none has it. An opaque relation, a quoted name or a qualified
    /// `EXCLUDE` name is never reported. A lateral alias or an outer scope
    /// does not satisfy a star name: the star reads only its own relations.
    fn check_star_options(
        &mut self,
        options: &ast::WildcardAdditionalOptions,
        rels: &[&Rel<'s, 'a>],
    ) {
        // `ILIKE` and `RENAME` change what the star expands to; not modelled.
        if options.opt_ilike.is_some() || options.opt_rename.is_some() {
            return;
        }
        let mut known = Vec::with_capacity(rels.len());
        for rel in rels {
            match rel.kind {
                RelKind::Source(source) => known.push(source),
                RelKind::Opaque => return,
            }
        }
        if known.is_empty() {
            return;
        }
        for ident in star_option_names(options) {
            // Quoted and `_`-prefixed names are never reported, as elsewhere.
            if ident.quote_style.is_some() || ident.value.starts_with('_') {
                continue;
            }
            let lower = ident.value.to_lowercase();
            if !known.iter().any(|source| source.has(&lower)) {
                self.record(ident, &ident.value, known.clone());
            }
        }
    }

    fn record(&mut self, at: &Ident, column: &str, sources: Vec<&'s KnownSource<'a>>) {
        self.findings.push(Finding {
            column: column.to_string(),
            sources,
            line: at.span.start.line,
            col: at.span.start.column,
        });
    }
}

/// The constraint of a join that has one.
fn join_constraint(operator: &JoinOperator) -> Option<&JoinConstraint> {
    match operator {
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
        | JoinOperator::StraightJoin(c) => Some(c),
        _ => None,
    }
}

/// The column names a star's options name: `EXCEPT`, one-part `EXCLUDE` and
/// `REPLACE` targets. A qualified `EXCLUDE` name is left out.
fn star_option_names(options: &ast::WildcardAdditionalOptions) -> Vec<&Ident> {
    let mut names = Vec::new();
    if let Some(exclude) = &options.opt_exclude {
        let items = match exclude {
            ast::ExcludeSelectItem::Single(name) => std::slice::from_ref(name),
            ast::ExcludeSelectItem::Multiple(names) => names.as_slice(),
        };
        for item in items {
            if let [part] = item.0.as_slice()
                && let Some(ident) = part.as_ident()
            {
                names.push(ident);
            }
        }
    }
    if let Some(except) = &options.opt_except {
        names.push(&except.first_element);
        names.extend(except.additional_elements.iter());
    }
    if let Some(replace) = &options.opt_replace {
        names.extend(replace.items.iter().map(|item| &item.column_name));
    }
    names
}

/// The `REPLACE (expr AS col)` expressions of a star. Their column reads are
/// checked like any projection expression.
fn star_replace_exprs(options: &ast::WildcardAdditionalOptions) -> Vec<(&Ident, &Expr)> {
    options
        .opt_replace
        .iter()
        .flat_map(|replace| replace.items.iter())
        .map(|item| (&item.column_name, &item.expr))
        .collect()
}

fn resolve_unqualified<'s, 'a>(chain: &[Scope<'s, 'a>], name: &str) -> Resolution<'s, 'a> {
    let lower = name.to_lowercase();
    if is_relation_free_name(&lower) {
        return Resolution::Resolved;
    }
    let mut searched = Vec::new();
    for scope in chain.iter().rev() {
        // A lateral alias, or a whole-row reference to a relation binding.
        if scope.aliases.contains(&lower)
            || scope.rels.iter().any(|rel| {
                rel.binding
                    .as_ref()
                    .is_some_and(|binding| binding.value.to_lowercase() == lower)
            })
        {
            return Resolution::Resolved;
        }
        for rel in &scope.rels {
            match rel.kind {
                RelKind::Opaque => return Resolution::Unprovable,
                RelKind::Source(source) if source.has(&lower) => return Resolution::Resolved,
                RelKind::Source(source) => searched.push(source),
            }
        }
    }
    if searched.is_empty() {
        Resolution::Unprovable
    } else {
        Resolution::Missing(searched)
    }
}

/// Whether `qualifier` (lower-cased) in `qualifier.x` or `qualifier.*` may
/// name a column or alias rather than a relation: a struct whose field `x` is
/// read, or whose fields `*` expands. If any relation in reach could carry such
/// a column, the reading is ambiguous and nothing is proved.
fn qualifier_may_be_a_column(chain: &[Scope<'_, '_>], qualifier: &str) -> bool {
    chain.iter().any(|scope| {
        scope.aliases.contains(qualifier)
            || scope.rels.iter().any(|rel| match rel.kind {
                RelKind::Opaque => true,
                RelKind::Source(source) => source.has(qualifier),
            })
    })
}

/// The relation of one scope that a qualifier names.
enum Named<'r, 's, 'a> {
    None,
    One(&'r Rel<'s, 'a>),
    /// Several, or one only on some warehouses or under some settings.
    Unsure,
}

fn relation_named<'r, 's, 'a>(
    scope: &'r Scope<'s, 'a>,
    qualifier: &Ident,
    rules: NameRules,
) -> Named<'r, 's, 'a> {
    let mut found = scope.rels.iter().filter_map(|rel| {
        let named = same_name(rules, rel.binding.as_ref()?, qualifier);
        (named != Some(false)).then_some((rel, named))
    });
    match (found.next(), found.next()) {
        (None, _) => Named::None,
        (Some((rel, Some(true))), None) => Named::One(rel),
        _ => Named::Unsure,
    }
}

fn resolve_qualified<'s, 'a>(
    chain: &[Scope<'s, 'a>],
    qualifier: &Ident,
    column: &str,
    rules: NameRules,
) -> Resolution<'s, 'a> {
    let written = qualifier;
    let qualifier = qualifier.value.to_lowercase();
    let column = column.to_lowercase();
    if is_relation_free_name(&qualifier) || is_relation_free_name(&column) {
        return Resolution::Resolved;
    }
    if qualifier_may_be_a_column(chain, &qualifier) {
        return Resolution::Unprovable;
    }
    for scope in chain.iter().rev() {
        let rel = match relation_named(scope, written, rules) {
            Named::None => continue,
            Named::Unsure => return Resolution::Unprovable,
            Named::One(rel) => rel,
        };
        return match rel.kind {
            RelKind::Opaque => Resolution::Unprovable,
            RelKind::Source(source) if source.has(&column) => Resolution::Resolved,
            RelKind::Source(source) => Resolution::Missing(vec![source]),
        };
    }
    Resolution::Unprovable
}

// ---------------------------------------------------------------------------
// Missing source tables (E045 / W045)
// ---------------------------------------------------------------------------

/// The tables Rocky knows in one external schema, from source schemas with a
/// recorded origin.
struct KnownSchema<'a> {
    /// Lower-cased table names.
    tables: HashSet<String>,
    /// Table names as the source schemas spell them, sorted.
    display_tables: Vec<&'a str>,
    /// Every origin the schema's tables came from.
    origins: Vec<&'a SourceSchemaOrigin>,
}

impl KnownSchema<'_> {
    /// Whether the table list is the schema's whole content: every table was
    /// introspected from the warehouse in this invocation. A seed file or the
    /// schema cache lists the tables it was given or still holds, which may be
    /// fewer than the warehouse has.
    fn is_complete(&self) -> bool {
        self.origins
            .iter()
            .all(|origin| matches!(origin, SourceSchemaOrigin::Live))
    }
}

/// Check every model for two-part reads (`schema.table`) of a table that is
/// absent from a schema Rocky knows.
///
/// A schema is known when at least one source schema with a recorded origin
/// lives in it. Its table list holds every source schema in it, with or
/// without an origin. The check never fires for a schema Rocky knows nothing about,
/// for a schema that a model of this project writes to (the project adds
/// tables Rocky has no source schema for), for a table a model writes, or for
/// a one-part or three-part name. A `WITH`-bound name is never a read.
///
/// Severity follows completeness: `E045` when every table of the schema was
/// introspected live, `W045` when the list came from a seed file or the schema
/// cache, which can miss tables the warehouse has. Strict sources
/// ([`SourceProvenance::strict`]) escalate `W045` to `E045`.
pub fn check_source_table_refs(
    models: &[rocky_core::models::Model],
    source_schemas: &HashMap<String, Vec<TypedColumn>>,
    provenance: &SourceProvenance,
    dialects: &TargetDialects,
) -> Vec<Diagnostic> {
    if provenance.origins.is_empty() {
        return Vec::new();
    }
    // Every `<schema>.<table>` key is a table Rocky holds a schema for, so it
    // goes in the table list with or without an origin. A key with no origin
    // (a cache entry under two catalogs, #2954) is not a missing table. Only
    // keys with an origin make a schema known and decide its completeness.
    let mut schemas: HashMap<String, KnownSchema<'_>> = HashMap::new();
    for key in source_schemas.keys() {
        let Some((schema, table)) = key.split_once('.') else {
            continue;
        };
        if schema.is_empty() || table.is_empty() || table.contains('.') {
            continue;
        }
        let entry = schemas
            .entry(schema.to_lowercase())
            .or_insert_with(|| KnownSchema {
                tables: HashSet::new(),
                display_tables: Vec::new(),
                origins: Vec::new(),
            });
        entry.tables.insert(table.to_lowercase());
        entry.display_tables.push(table);
        if let Some(origin) = provenance.origins.get(key) {
            entry.origins.push(origin);
        }
    }
    schemas.retain(|_, schema| !schema.origins.is_empty());
    if schemas.is_empty() {
        return Vec::new();
    }
    for schema in schemas.values_mut() {
        schema.display_tables.sort_unstable();
    }

    let written_schemas: HashSet<String> = models
        .iter()
        .map(|m| m.config.target.schema.to_lowercase())
        .collect();
    let written_tables: HashSet<String> = models
        .iter()
        .map(|m| {
            format!(
                "{}.{}",
                m.config.target.schema.to_lowercase(),
                m.config.target.table.to_lowercase()
            )
        })
        .collect();

    let mut diagnostics = Vec::new();
    for model in models {
        let Ok(reads) = rocky_sql::lineage::referenced_tables_with(
            &model.sql,
            dialects.parse_dialect(&model.config.name),
        ) else {
            continue;
        };
        for read in reads {
            let parts: Vec<&str> = read.split('.').collect();
            let [schema_name, table_name] = parts.as_slice() else {
                continue;
            };
            if written_schemas.contains(*schema_name) || written_tables.contains(&read) {
                continue;
            }
            let Some(schema) = schemas.get(*schema_name) else {
                continue;
            };
            if schema.tables.contains(*table_name) {
                continue;
            }
            let mut diagnostic =
                missing_table_diagnostic(&model.config.name, &read, schema, provenance.strict);
            if let Some(span) = read_span(model, &read) {
                diagnostic = diagnostic.with_span(span);
            }
            diagnostics.push(diagnostic);
        }
    }
    diagnostics
}

fn missing_table_diagnostic(
    model_name: &str,
    read: &str,
    schema: &KnownSchema<'_>,
    strict: bool,
) -> Diagnostic {
    let (schema_name, table_name) = read.split_once('.').unwrap_or((read, read));
    let threshold = (table_name.chars().count() / 3).max(1);
    let mut close: Vec<(usize, &str)> = schema
        .display_tables
        .iter()
        .map(|t| (strsim::levenshtein(table_name, &t.to_lowercase()), *t))
        .filter(|(distance, _)| *distance <= threshold)
        .collect();
    close.sort_unstable();
    let mut suggestion = if let Some((_, best)) = close.first() {
        format!("did you mean '{schema_name}.{best}'?")
    } else {
        const MAX_LISTED: usize = 12;
        let mut listed: Vec<&str> = schema.display_tables.clone();
        let total = listed.len();
        listed.truncate(MAX_LISTED);
        let mut text = format!("known tables in '{schema_name}': {}", listed.join(", "));
        if total > MAX_LISTED {
            text.push_str(&format!(", … ({} more)", total - MAX_LISTED));
        }
        text
    };
    if schema.is_complete() {
        return Diagnostic::error(
            E045,
            model_name,
            format!(
                "table '{read}' does not exist: the warehouse schema '{schema_name}' has no \
                 table '{table_name}'"
            ),
        )
        .with_suggestion(suggestion);
    }
    suggestion.push_str(
        ". If the warehouse has this table, refresh the schema: add it to the seed file, or \
         re-warm the cache with `rocky discover --with-schemas`",
    );
    if strict {
        Diagnostic::error(
            E045,
            model_name,
            format!(
                "table '{read}' is not among the known tables of schema '{schema_name}'; strict \
                 sources are on, so a possibly incomplete table list is treated as authoritative"
            ),
        )
        .with_suggestion(suggestion)
    } else {
        suggestion.push_str(
            ". To make this an error, pass `--strict-sources` or set \
             `[cache.schemas] strict_sources = true`",
        );
        Diagnostic::warning(
            W045,
            model_name,
            format!(
                "table '{read}' was not found among the known tables of schema '{schema_name}' \
                 (from the seed file or the schema cache); the table list may be incomplete"
            ),
        )
        .with_suggestion(suggestion)
    }
}

/// Where `read` (lower-cased `schema.table`) first appears in the model's
/// `.sql` file, when the parsed SQL is a verbatim slice of it.
fn read_span(model: &rocky_core::models::Model, read: &str) -> Option<SourceSpan> {
    let (line_offset, col_offset) = sql_position_in_file(model)?;
    let at = model.sql.to_lowercase().find(read)?;
    let before = model.sql.get(..at)?;
    let line = before.matches('\n').count() + 1;
    let line_start = before.rfind('\n').map_or(0, |i| i + 1);
    let col = before[line_start..].chars().count() + 1;
    let (line, col) = if line == 1 {
        (line + line_offset, col + col_offset)
    } else {
        (line + line_offset, col)
    };
    Some(SourceSpan {
        file: model.file_path.display().to_string(),
        line,
        col,
    })
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;
    use crate::diagnostic::Severity;
    use crate::types::RockyType;
    use rocky_core::models::{Model, ModelConfig, StrategyConfig, TargetConfig};

    fn col(name: &str) -> TypedColumn {
        TypedColumn {
            name: name.to_string(),
            data_type: RockyType::Unknown,
            nullable: true,
        }
    }

    fn schemas() -> HashMap<String, Vec<TypedColumn>> {
        HashMap::from([
            (
                "raw.orders".to_string(),
                ["order_id", "customer_id", "amount", "status", "order_date"]
                    .into_iter()
                    .map(col)
                    .collect(),
            ),
            (
                "raw.customers".to_string(),
                ["customer_id", "customer_name", "email", "payload"]
                    .into_iter()
                    .map(col)
                    .collect(),
            ),
        ])
    }

    pub(crate) fn model(name: &str, sql: &str) -> Model {
        Model {
            drop_existing_kind: None,
            config: ModelConfig {
                name: name.to_string(),
                depends_on: vec![],
                strategy: StrategyConfig::default(),
                target: TargetConfig {
                    catalog: "c".to_string(),
                    schema: "s".to_string(),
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

    fn check_with(origin: SourceSchemaOrigin, strict: bool, sql: &str) -> Vec<Diagnostic> {
        let schemas = schemas();
        let provenance = SourceProvenance::uniform(schemas.keys(), &origin).with_strict(strict);
        check_source_column_refs(
            &[model("m", sql)],
            &schemas,
            &provenance,
            &TargetDialects::default(),
        )
    }

    fn check(sql: &str) -> Vec<Diagnostic> {
        check_with(SourceSchemaOrigin::Live, false, sql)
    }

    fn codes(diagnostics: &[Diagnostic]) -> Vec<&str> {
        diagnostics.iter().map(|d| d.code.as_ref()).collect()
    }

    const D1: &str = "SELECT order_id, customer_id, order_total FROM raw.orders";

    /// Red-team finding 2 on #2624: a star modifier that names a column the
    /// star's relation lacks is reported like any missing column reference.
    #[test]
    fn a_star_modifier_naming_a_missing_column_is_reported() {
        for sql in [
            "SELECT * EXCLUDE (statsu) FROM raw.orders",
            "SELECT * EXCLUDE statsu FROM raw.orders",
            "SELECT * EXCEPT (statsu) FROM raw.orders",
            "SELECT * REPLACE (1 AS statsu) FROM raw.orders",
            "SELECT o.* EXCLUDE (statsu) FROM raw.orders o",
            "SELECT o.* EXCLUDE (statsu), c.email FROM raw.orders o JOIN raw.customers c ON o.customer_id = c.customer_id",
        ] {
            let diagnostics = check(sql);
            assert_eq!(codes(&diagnostics), ["E041"], "{sql}: {diagnostics:?}");
            assert!(diagnostics[0].message.contains("'statsu'"), "{sql}");
            let suggestion = diagnostics[0].suggestion.as_deref().unwrap();
            assert!(suggestion.contains("'status'"), "{sql}: {suggestion}");
        }
        // Severity follows the schema's provenance, as for a plain read.
        let seed = check_with(
            SourceSchemaOrigin::Seed,
            false,
            "SELECT * EXCLUDE (statsu) FROM raw.orders",
        );
        assert_eq!(codes(&seed), ["W041"], "{seed:?}");
    }

    /// Controls: a present name, any case, passes; so does every shape the
    /// check cannot prove.
    #[test]
    fn a_star_modifier_stays_silent_when_absence_is_not_provable() {
        for sql in [
            // Present, in any case.
            "SELECT * EXCLUDE (status, AMOUNT) FROM raw.orders",
            "SELECT * REPLACE (upper(status) AS status) FROM raw.orders",
            // Present in one of the joined relations.
            "SELECT * EXCLUDE (email) FROM raw.orders o JOIN raw.customers c ON o.customer_id = c.customer_id",
            // A qualified star reads only its own relation, but `c.*` is fine.
            "SELECT o.*, c.* EXCLUDE (email) FROM raw.orders o JOIN raw.customers c ON o.customer_id = c.customer_id",
            // An unknown relation makes the star's columns unknown.
            "SELECT * EXCLUDE (nope) FROM raw.unknown_table",
            "SELECT * EXCLUDE (nope) FROM raw.orders o JOIN raw.unknown_table u ON o.order_id = u.id",
            // CTE and derived table: opaque here.
            "WITH x AS (SELECT order_id FROM raw.orders) SELECT * EXCLUDE (nope) FROM x",
            "SELECT * EXCLUDE (nope) FROM (SELECT order_id FROM raw.orders) d",
            // USING / NATURAL joins merge keys; not modelled.
            "SELECT * EXCLUDE (nope) FROM raw.orders JOIN raw.customers USING (customer_id)",
            "SELECT * EXCLUDE (nope) FROM raw.orders NATURAL JOIN raw.customers",
            // Quoted, `_`-prefixed and qualified names.
            "SELECT * EXCLUDE (\"nope\") FROM raw.orders",
            "SELECT * EXCLUDE (_fivetran_synced) FROM raw.orders",
            "SELECT * EXCLUDE (orders.nope) FROM raw.orders",
            // A select alias or an outer relation never satisfies a star
            // name, but they do not make it reportable either when unknown.
            "SELECT * EXCLUDE (nope) FROM raw.orders, LATERAL (SELECT 1) t",
        ] {
            let diagnostics = check(sql);
            assert!(diagnostics.is_empty(), "{sql}: {diagnostics:?}");
        }
    }

    /// #2624 follow-up red team: a qualified star reads only its own
    /// relation, its qualifier matches in any case, an ambiguous qualifier
    /// is not checked, and every name of a list is checked.
    #[test]
    fn a_star_modifier_scopes_and_lists_are_checked_precisely() {
        let join = "FROM raw.orders o JOIN raw.customers c ON o.customer_id = c.customer_id";
        for sql in [
            // `email` is in `c`, not in `o`.
            format!("SELECT o.* EXCLUDE (email) {join}"),
            "SELECT O.* EXCLUDE (statsu) FROM raw.orders o".to_string(),
            "SELECT * EXCEPT (status, statsu) FROM raw.orders".to_string(),
            "SELECT * EXCLUDE (status, statsu) FROM raw.orders".to_string(),
        ] {
            let diagnostics = check(&sql);
            assert_eq!(codes(&diagnostics), ["E041"], "{sql}: {diagnostics:?}");
        }
        for sql in [
            // Two relations bound to the same qualifier: not checked.
            "SELECT a.* EXCLUDE (nope) FROM raw.orders a JOIN raw.customers a ON a.order_id = a.customer_id",
            // `ILIKE` changes what the star expands to: not checked.
            "SELECT * ILIKE '%id%' FROM raw.orders",
        ] {
            let diagnostics = check(sql);
            assert!(diagnostics.is_empty(), "{sql}: {diagnostics:?}");
        }
    }

    /// #2653: `payload.*` where `payload` is also a column or alias of the
    /// star's own scope may expand a struct, not the relation, so its modifier
    /// names are not checked, as a plain `payload.x` read is not. Only that
    /// scope is asked: an outer relation cannot supply the struct, because the
    /// relation bound in the star's scope shadows it.
    #[test]
    fn a_star_qualifier_that_may_be_a_struct_column_is_not_checked() {
        for sql in [
            // The qualifier's own relation has a column `payload`.
            "SELECT payload.* EXCEPT (legacy_field) FROM raw.customers payload",
            // A sibling relation has a column `amount`; the qualifier's own
            // relation (`raw.customers`) does not.
            "SELECT amount.* EXCLUDE (nope) FROM raw.orders o \
             JOIN raw.customers amount ON o.customer_id = amount.customer_id",
            // A select alias named like the qualifier.
            "SELECT 1 AS o, o.* EXCLUDE (statsu) FROM raw.orders o",
            // An opaque relation (a CTE) in the star's own scope may carry
            // such a column, so the star is not checked.
            "WITH s AS (SELECT order_id FROM raw.orders) \
             SELECT o.* EXCLUDE (statsu) FROM raw.orders o JOIN s ON o.order_id = s.order_id",
        ] {
            let diagnostics = check(sql);
            assert!(diagnostics.is_empty(), "{sql}: {diagnostics:?}");
        }
        for sql in [
            "SELECT o.* EXCLUDE (statsu) FROM raw.orders o",
            // An opaque relation in an OUTER scope does not silence the star.
            "SELECT * FROM stg_x WHERE EXISTS (SELECT o.* EXCLUDE (statsu) FROM raw.orders o)",
        ] {
            let diagnostics = check(sql);
            assert_eq!(codes(&diagnostics), ["E041"], "{sql}: {diagnostics:?}");
        }
    }

    /// A lateral alias does not satisfy a star name: the star expands only
    /// its own relations.
    #[test]
    fn a_select_alias_does_not_satisfy_a_star_modifier() {
        let diagnostics = check("SELECT * EXCLUDE (total), amount AS total FROM raw.orders");
        assert_eq!(codes(&diagnostics), ["E041"], "{diagnostics:?}");
    }

    /// The expression of a `REPLACE` item is checked like any projection.
    #[test]
    fn a_star_replace_expression_reads_are_checked() {
        let diagnostics = check("SELECT * REPLACE (amout * 2 AS amount) FROM raw.orders");
        assert_eq!(codes(&diagnostics), ["E041"], "{diagnostics:?}");
        assert!(diagnostics[0].message.contains("'amout'"));
    }

    #[test]
    fn d1_live_schema_is_e041_naming_column_and_source() {
        let diagnostics = check(D1);
        assert_eq!(codes(&diagnostics), ["E041"], "{diagnostics:?}");
        let d = &diagnostics[0];
        assert_eq!(d.severity, Severity::Error);
        assert!(d.message.contains("'order_total'"), "{}", d.message);
        assert!(d.message.contains("'raw.orders'"), "{}", d.message);
        // No file on disk: the span falls back to the file's first line.
        let span = d.span.as_ref().unwrap();
        assert_eq!((span.line, span.col), (1, 1));
    }

    #[test]
    fn span_points_at_the_reference_in_the_file() {
        let dir = tempfile::TempDir::new().unwrap();
        let path = dir.path().join("m.sql");
        let sql = "SELECT order_id,\n  o.order_total\nFROM raw.orders o";
        std::fs::write(&path, format!("---toml\nname = \"m\"\n---\n{sql}\n")).unwrap();
        let mut m = model("m", sql);
        m.file_path = path;
        let schemas = schemas();
        let provenance = SourceProvenance::uniform(schemas.keys(), &SourceSchemaOrigin::Live);
        let diagnostics =
            check_source_column_refs(&[m], &schemas, &provenance, &TargetDialects::default());
        assert_eq!(codes(&diagnostics), ["E041"]);
        let span = diagnostics[0].span.as_ref().unwrap();
        // Three frontmatter lines, then the column part of `o.order_total`.
        assert_eq!((span.line, span.col), (5, 5));
    }

    #[test]
    fn d1_seed_schema_is_w041_with_refresh_guidance() {
        let diagnostics = check_with(SourceSchemaOrigin::Seed, false, D1);
        assert_eq!(codes(&diagnostics), ["W041"], "{diagnostics:?}");
        assert_eq!(diagnostics[0].severity, Severity::Warning);
        let suggestion = diagnostics[0].suggestion.as_deref().unwrap();
        assert!(suggestion.contains("refresh the schema"), "{suggestion}");
        assert!(suggestion.contains("--strict-sources"), "{suggestion}");
    }

    #[test]
    fn d1_seed_schema_under_strict_is_e041() {
        let diagnostics = check_with(SourceSchemaOrigin::Seed, true, D1);
        assert_eq!(codes(&diagnostics), ["E041"], "{diagnostics:?}");
        assert!(diagnostics[0].message.contains("strict sources"));
    }

    #[test]
    fn cache_origin_severity_follows_trust() {
        let cached_at = Utc::now();
        let trusted = SourceSchemaOrigin::Cache {
            cached_at,
            trusted: true,
        };
        let aged = SourceSchemaOrigin::Cache {
            cached_at,
            trusted: false,
        };
        assert_eq!(codes(&check_with(trusted, false, D1)), ["E041"]);
        assert_eq!(codes(&check_with(aged, false, D1)), ["W041"]);
        assert_eq!(codes(&check_with(aged, true, D1)), ["E041"]);
    }

    #[test]
    fn unknown_provenance_never_fires() {
        let schemas = schemas();
        let diagnostics = check_source_column_refs(
            &[model("m", D1)],
            &schemas,
            &SourceProvenance::default().with_strict(true),
            &TargetDialects::default(),
        );
        assert!(diagnostics.is_empty(), "{diagnostics:?}");
    }

    #[test]
    fn close_names_are_suggested() {
        let diagnostics = check("SELECT ammount FROM raw.orders");
        assert_eq!(codes(&diagnostics), ["E041"]);
        let suggestion = diagnostics[0].suggestion.as_deref().unwrap();
        assert!(suggestion.contains("did you mean 'amount'"), "{suggestion}");
    }

    #[test]
    fn missing_column_with_no_close_name_lists_available_columns() {
        let diagnostics = check(D1);
        let suggestion = diagnostics[0].suggestion.as_deref().unwrap();
        assert!(
            suggestion.contains("available columns: order_id"),
            "{suggestion}"
        );
    }

    #[test]
    fn g1_s4_stale_seed_lacking_a_column_warns_only() {
        let mut schemas = schemas();
        schemas
            .get_mut("raw.orders")
            .unwrap()
            .retain(|c| c.name != "amount");
        let provenance = SourceProvenance::uniform(schemas.keys(), &SourceSchemaOrigin::Seed);
        let sql = "SELECT order_id, customer_id, amount AS order_amount FROM raw.orders";
        let diagnostics = check_source_column_refs(
            &[model("m", sql)],
            &schemas,
            &provenance,
            &TargetDialects::default(),
        );
        assert_eq!(codes(&diagnostics), ["W041"], "{diagnostics:?}");
    }

    #[test]
    fn valid_controls_stay_clean() {
        for sql in [
            // C2-shaped, against sources only.
            "SELECT c.customer_name, SUM(o.amount) AS total FROM raw.orders o \
             JOIN raw.customers c ON o.customer_id = c.customer_id GROUP BY c.customer_name",
            // V1: lateral column alias.
            "SELECT order_id AS id2, id2 + 1 AS next_id FROM raw.orders",
            // V2: no relation at all.
            "SELECT 10::BIGINT = '10'::VARCHAR AS equal_value",
            // V3: derived table.
            "SELECT scoped.order_id FROM (SELECT order_id FROM raw.orders) AS scoped",
            // V4: function outside inference.
            "SELECT sha256(customer_name) AS customer_hash FROM raw.customers",
            // G1-S2: CTE shadowing a model name.
            "WITH stg_orders AS (SELECT order_id, amount FROM raw.orders) \
             SELECT stg_orders.amount FROM stg_orders",
            // G1-S3 consumer: an in-project model is opaque here.
            "SELECT s.amount FROM stg_orders AS s",
            "SELECT * FROM raw.orders",
            "SELECT o.* FROM raw.orders o",
            // Whole-row reference to a relation binding.
            "SELECT o FROM raw.orders o",
            "SELECT orders.amount FROM raw.orders",
            "SELECT customer_id FROM raw.orders JOIN raw.customers USING (customer_id)",
            // Lateral alias in WHERE / GROUP BY.
            "SELECT amount * 2 AS dbl FROM raw.orders WHERE dbl > 5 GROUP BY dbl",
            // Correlated subquery reading an outer column.
            "SELECT order_id FROM raw.orders o WHERE EXISTS \
             (SELECT 1 FROM raw.customers c WHERE c.customer_id = o.customer_id AND amount > 0)",
            "SELECT (SELECT MAX(amount) FROM raw.customers c WHERE c.customer_id = o.customer_id) \
             AS m FROM raw.orders o",
            // Implicit lateral derived table.
            "SELECT d.x FROM raw.orders o, (SELECT amount * 2 AS x) d",
            // Struct field access on a source column.
            "SELECT payload.field FROM raw.customers",
            "SELECT c.payload.field FROM raw.customers c",
            // An opaque relation makes unqualified names unprovable.
            "SELECT order_total FROM raw.orders JOIN stg_x USING (order_id)",
            "SELECT order_total FROM raw.orders, read_parquet('x.parquet')",
            // Keyword-like arguments are not column references.
            "SELECT DATEADD(day, 1, order_date) AS d FROM raw.orders",
            "SELECT DATE_TRUNC(month, order_date) AS d FROM raw.orders",
            "SELECT current_date AS d, rowid FROM raw.orders",
            // Lambda parameters, and JSON arrows.
            "SELECT transform(array(amount), x -> x + 1) AS a FROM raw.orders",
            "SELECT list_transform([amount], x -> x * 2) AS a FROM raw.orders",
            "SELECT filter(array(amount), (v, i) -> v > i) AS a FROM raw.orders",
            "SELECT payload -> 'k' AS a FROM raw.customers",
            // Window spec and set-operation ORDER BY are not checked.
            "SELECT order_id FROM raw.orders UNION ALL SELECT customer_id FROM raw.customers \
             ORDER BY order_id",
            // Unknown 3-part relation: no provenance, stays Unknown.
            "SELECT nope FROM cat.raw.orders",
            "SELECT nope FROM other.table_x",
            // Ambiguous self-join binding.
            "SELECT orders.nope FROM raw.orders JOIN raw.orders ON true",
            // Correlated reads resolve outward, by binding or bare name.
            "SELECT o.order_id FROM raw.orders o WHERE o.status IN \
             (SELECT status FROM raw.customers)",
            "SELECT * FROM raw.orders WHERE EXISTS \
             (SELECT 1 FROM raw.orders o2 WHERE orders.status = o2.status)",
            // An opaque relation in a subquery makes its bare names unprovable.
            "SELECT order_id FROM raw.orders WHERE EXISTS \
             (SELECT 1 FROM stg_x WHERE stg_x.id = order_total)",
            // Renamed columns, table functions, VALUES, time travel.
            "SELECT a FROM raw.orders AS o(a, b, c, d, e)",
            "SELECT a FROM raw.orders, UNNEST([1, 2]) AS t(a)",
            "SELECT v.a FROM (VALUES (1)) v(a)",
            // Pseudo-columns and metadata structs.
            "SELECT _metadata.file_path FROM raw.orders",
            // Duplicate binding: ambiguous.
            "SELECT x.order_id FROM raw.orders x JOIN raw.customers x ON true",
            // A struct column named like the binding.
            "WITH orders AS (SELECT 1 AS z) SELECT orders.z FROM raw.orders, orders",
            // Window, ordinal and grouping forms.
            "SELECT order_id FROM raw.orders QUALIFY ROW_NUMBER() OVER \
             (PARTITION BY customer_id ORDER BY order_date) = 1",
            "SELECT customer_id, SUM(amount) FROM raw.orders GROUP BY 1",
            "SELECT EXTRACT(year FROM order_date) AS y FROM raw.orders",
            "SELECT LAG(amount, 1) OVER (ORDER BY order_date) AS prev FROM raw.orders",
            "SELECT DATEDIFF(day, order_date, order_date) > 1 AS late FROM raw.orders",
            "SELECT ORDER_ID, Amount FROM RAW.ORDERS",
            // Double-quoted strings (BigQuery, Databricks default).
            "SELECT order_id, COALESCE(status, \"unknown\") AS s FROM raw.orders \
             WHERE status = \"shipped\"",
            "SELECT CONCAT(customer_name, \" <\", email, \">\") AS who FROM raw.customers",
            "SELECT o.\"order_total\" FROM raw.orders o",
            // Parenthesis-free niladic functions and metadata columns.
            "SELECT order_id, CURRENT_DATETIME AS loaded_at FROM raw.orders",
            "SELECT order_id, _FILE_NAME AS src_file, o._TABLE_SUFFIX FROM raw.orders o",
            // DuckDB prefix aliases and prefixed string literals.
            "SELECT total: amount, total + 1 AS t2 FROM raw.orders",
            "SELECT total: amount FROM raw.orders WHERE total > 10",
            "SELECT order_id, r'\\d+' FROM raw.orders",
            "SELECT order_id, E'\\t' FROM raw.orders",
            // Unparseable SQL.
            "SELECT FROM WHERE",
        ] {
            let diagnostics = check(sql);
            assert!(
                diagnostics.is_empty(),
                "false positive for {sql}: {diagnostics:?}"
            );
        }
    }

    #[test]
    fn scoped_defects_are_found() {
        for (sql, column) in [
            ("SELECT o.order_total FROM raw.orders o", "order_total"),
            ("SELECT orders.order_total FROM raw.orders", "order_total"),
            (
                "SELECT order_id FROM raw.orders WHERE order_total > 0",
                "order_total",
            ),
            (
                "SELECT o.order_id FROM raw.orders o JOIN raw.customers c \
                 ON o.customer_id = c.customer_key",
                "customer_key",
            ),
            (
                "WITH x AS (SELECT order_total FROM raw.orders) SELECT * FROM x",
                "order_total",
            ),
            (
                "SELECT scoped.order_id FROM (SELECT order_total FROM raw.orders) AS scoped",
                "order_total",
            ),
            (
                "SELECT SUM(order_total) AS t FROM raw.orders",
                "order_total",
            ),
            (
                "SELECT order_id FROM raw.orders UNION ALL SELECT bogus FROM raw.customers",
                "bogus",
            ),
        ] {
            let diagnostics = check(sql);
            assert_eq!(codes(&diagnostics), ["E041"], "{sql}: {diagnostics:?}");
            assert!(
                diagnostics[0].message.contains(&format!("'{column}'")),
                "{sql}: {}",
                diagnostics[0].message
            );
        }
    }

    #[test]
    fn unqualified_miss_across_two_sources_names_both() {
        let diagnostics = check(
            "SELECT nope FROM raw.orders o JOIN raw.customers c ON o.customer_id = c.customer_id",
        );
        assert_eq!(codes(&diagnostics), ["E041"]);
        assert!(diagnostics[0].message.contains("'raw.customers'"));
        assert!(diagnostics[0].message.contains("'raw.orders'"));
    }

    #[test]
    fn repeated_reference_reports_once() {
        let diagnostics =
            check("SELECT order_total, order_total + 1 AS x FROM raw.orders WHERE order_total > 0");
        assert_eq!(codes(&diagnostics), ["E041"]);
    }

    #[test]
    fn mixed_origins_warn_unless_every_source_is_current() {
        let schemas = schemas();
        let mut provenance = SourceProvenance::default();
        provenance
            .origins
            .insert("raw.orders".into(), SourceSchemaOrigin::Live);
        provenance
            .origins
            .insert("raw.customers".into(), SourceSchemaOrigin::Seed);
        let sql = "SELECT nope FROM raw.orders o JOIN raw.customers c ON true";
        let diagnostics = check_source_column_refs(
            &[model("m", sql)],
            &schemas,
            &provenance,
            &TargetDialects::default(),
        );
        assert_eq!(codes(&diagnostics), ["W041"]);
    }

    fn check_tables(origin: SourceSchemaOrigin, strict: bool, models: &[Model]) -> Vec<Diagnostic> {
        let schemas = schemas();
        let provenance = SourceProvenance::uniform(schemas.keys(), &origin).with_strict(strict);
        check_source_table_refs(models, &schemas, &provenance, &TargetDialects::default())
    }

    #[test]
    fn a_missing_table_in_a_seeded_schema_warns_and_strict_refuses() {
        let m = [model("stg", "SELECT order_id FROM raw.orderz")];
        let diagnostics = check_tables(SourceSchemaOrigin::Seed, false, &m);
        assert_eq!(codes(&diagnostics), ["W045"], "{diagnostics:?}");
        assert_eq!(diagnostics[0].severity, Severity::Warning);
        assert!(diagnostics[0].message.contains("raw.orderz"));
        let suggestion = diagnostics[0].suggestion.as_deref().unwrap();
        assert!(
            suggestion.contains("did you mean 'raw.orders'?"),
            "{suggestion}"
        );
        assert!(suggestion.contains("--strict-sources"), "{suggestion}");

        let strict = check_tables(SourceSchemaOrigin::Seed, true, &m);
        assert_eq!(codes(&strict), ["E045"], "{strict:?}");
        assert_eq!(strict[0].severity, Severity::Error);
    }

    #[test]
    fn a_missing_table_in_a_live_schema_is_an_error() {
        let m = [model("stg", "SELECT 1 AS x FROM raw.payments")];
        let diagnostics = check_tables(SourceSchemaOrigin::Live, false, &m);
        assert_eq!(codes(&diagnostics), ["E045"], "{diagnostics:?}");
        let suggestion = diagnostics[0].suggestion.as_deref().unwrap();
        assert!(suggestion.contains("customers, orders"), "{suggestion}");
    }

    #[test]
    fn a_missing_table_in_a_cached_schema_warns_even_when_trusted() {
        let m = [model("stg", "SELECT 1 AS x FROM raw.orderz")];
        let trusted = SourceSchemaOrigin::Cache {
            cached_at: Utc::now(),
            trusted: true,
        };
        assert_eq!(codes(&check_tables(trusted, false, &m)), ["W045"]);
        assert_eq!(codes(&check_tables(trusted, true, &m)), ["E045"]);
    }

    #[test]
    fn a_missing_table_is_found_in_joins_ctes_and_subqueries() {
        for sql in [
            "SELECT o.order_id FROM raw.orders o JOIN raw.refunds r ON r.order_id = o.order_id",
            "WITH x AS (SELECT * FROM raw.refunds) SELECT * FROM x",
            "SELECT order_id FROM raw.orders WHERE order_id IN (SELECT order_id FROM raw.refunds)",
            "SELECT * FROM (SELECT order_id FROM raw.refunds) AS s",
        ] {
            let diagnostics = check_tables(SourceSchemaOrigin::Live, false, &[model("m", sql)]);
            assert_eq!(codes(&diagnostics), ["E045"], "{sql}: {diagnostics:?}");
            assert!(diagnostics[0].message.contains("raw.refunds"), "{sql}");
        }
    }

    #[test]
    fn table_reads_rocky_cannot_judge_stay_silent() {
        let mut writer = model("writer", "SELECT 1 AS x");
        writer.config.target.schema = "mart".to_string();
        let mut raw_writer = model("raw_writer", "SELECT 1 AS x");
        raw_writer.config.target.schema = "raw".to_string();
        raw_writer.config.target.table = "staged".to_string();
        let cases: Vec<Vec<Model>> = vec![
            // A known table, in any case.
            vec![model("m", "SELECT order_id FROM RAW.Orders")],
            // A schema Rocky knows nothing about.
            vec![model("m", "SELECT * FROM other.anything")],
            // A one-part read: a model, a CTE or a search-path table.
            vec![model("m", "SELECT * FROM orderz")],
            // A three-part read: its catalog may hold another `raw`.
            vec![model("m", "SELECT * FROM cat.raw.orderz")],
            // A schema a project model writes to: the project adds tables.
            vec![writer.clone(), model("m", "SELECT * FROM mart.new_table")],
            vec![raw_writer, model("m", "SELECT * FROM raw.whatever")],
            // SQL that does not parse is another check's to report.
            vec![model("m", "SELEC broken FROM raw.orderz")],
        ];
        for models in &cases {
            for origin in [SourceSchemaOrigin::Live, SourceSchemaOrigin::Seed] {
                let diagnostics = check_tables(origin, true, models);
                assert!(
                    diagnostics.is_empty(),
                    "{:?}: {diagnostics:?}",
                    models.last().map(|m| &m.sql)
                );
            }
        }
    }

    /// A key with no origin (the loader drops the origin of a cache entry
    /// held under two catalogs, #2954) is still a table Rocky holds a schema
    /// for, so a read of it is never "missing". It does not make the schema
    /// known on its own.
    #[test]
    fn a_table_with_no_origin_is_present_but_does_not_make_its_schema_known() {
        let schemas = schemas();
        let cached = SourceSchemaOrigin::Cache {
            cached_at: Utc::now(),
            trusted: true,
        };
        let mut provenance = SourceProvenance::default().with_strict(true);
        provenance.origins.insert("raw.customers".into(), cached);
        let m = [model("m", "SELECT order_id FROM raw.orders")];
        let diagnostics =
            check_source_table_refs(&m, &schemas, &provenance, &TargetDialects::default());
        assert!(diagnostics.is_empty(), "{diagnostics:?}");

        // A schema whose every key lacks an origin stays unknown.
        let mut other = schemas.clone();
        other.insert("stage.items".into(), vec![col("id")]);
        let m = [model("m", "SELECT * FROM stage.missing")];
        let diagnostics =
            check_source_table_refs(&m, &other, &provenance, &TargetDialects::default());
        assert!(diagnostics.is_empty(), "{diagnostics:?}");
    }

    #[test]
    fn unknown_provenance_never_reports_a_missing_table() {
        let schemas = schemas();
        let m = [model("m", "SELECT * FROM raw.orderz")];
        let diagnostics = check_source_table_refs(
            &m,
            &schemas,
            &SourceProvenance::default(),
            &TargetDialects::default(),
        );
        assert!(diagnostics.is_empty(), "{diagnostics:?}");
    }

    /// #3183: `WITH` names and aliases follow the target's case and quote
    /// rules.
    #[test]
    fn with_names_and_aliases_follow_the_target_rules() {
        use rocky_sql::with_names::{NameRule, NameRules};
        let postgres = ParseDialect {
            with_names: NameRules::only(NameRule::UnquotedLower),
            ..ParseDialect::UNTARGETED
        };
        let snowflake = ParseDialect {
            with_names: NameRules::IGNORE_CASE.with(NameRule::UnquotedUpper),
            ..ParseDialect::UNTARGETED
        };
        let columns = |sql: &str, dialect: ParseDialect| {
            check_upstream_model_column_refs(
                &model("m", sql),
                &[UpstreamModelColumns {
                    name: "orders",
                    bare_binding: true,
                    read_as: "orders",
                    columns: vec!["order_id"],
                    merge: false,
                }],
                dialect,
            )
            .len()
        };
        // PostgreSQL reads the table past `"Orders"`; Snowflake may or may not.
        let with = "WITH \"Orders\" AS (SELECT 1 AS nope) SELECT nope FROM orders";
        assert_eq!(columns(with, ParseDialect::UNTARGETED), 0);
        assert_eq!(columns(with, postgres), 1);
        assert_eq!(columns(with, snowflake), 0);

        // `"Orders"` is neither the `WITH` name `orders` nor the model on
        // PostgreSQL.
        let quoted = "WITH orders AS (SELECT 1 AS nope) SELECT nope FROM \"Orders\"";
        assert_eq!(columns(quoted, ParseDialect::UNTARGETED), 0);
        assert_eq!(columns(quoted, postgres), 0);
        assert_eq!(columns(quoted, snowflake), 0);
        assert_eq!(columns("SELECT nope FROM \"Orders\"", postgres), 0);
        assert_eq!(columns("SELECT nope FROM \"orders\"", postgres), 1);

        let sources = |sql: &str, dialect: ParseDialect| {
            let schemas = schemas();
            let provenance = SourceProvenance::uniform(schemas.keys(), &SourceSchemaOrigin::Live);
            let known = known_sources(&schemas, &provenance);
            check_model(&model("m", sql), &known, &HashMap::new(), false, dialect).len()
        };
        // `o` is the outer `orders` where `"O"` is another name: `payload` is
        // a column of `customers` only.
        let outer = "SELECT 1 FROM raw.orders AS o WHERE EXISTS \
                     (SELECT o.payload FROM raw.customers AS \"O\")";
        assert_eq!(sources(outer, ParseDialect::UNTARGETED), 0);
        assert_eq!(sources(outer, postgres), 1);
        assert_eq!(sources(outer, snowflake), 0);
    }

    /// #3221: a target that keeps case (ClickHouse) reports a read of a
    /// mixed-case name that is spelled as written, and only that read.
    #[test]
    fn a_mixed_case_name_is_compared_as_written() {
        use rocky_sql::with_names::{NameRule, NameRules};
        let clickhouse = ParseDialect {
            with_names: NameRules::only(NameRule::AsSpelled),
            ..ParseDialect::UNTARGETED
        };
        let count = |sql: &str, dialect: ParseDialect| {
            check_upstream_model_column_refs(
                &model("m", sql),
                &[UpstreamModelColumns {
                    name: "Orders",
                    bare_binding: true,
                    read_as: "Orders",
                    columns: vec!["order_id"],
                    merge: false,
                }],
                dialect,
            )
            .len()
        };
        for sql in ["SELECT nope FROM Orders", "SELECT o.nope FROM Orders AS o"] {
            assert_eq!(count(sql, clickhouse), 1, "{sql}");
            assert_eq!(count(sql, ParseDialect::UNTARGETED), 1, "{sql}");
        }
        // Another relation on ClickHouse, the same one where case is ignored.
        assert_eq!(count("SELECT nope FROM orders", clickhouse), 0);
        assert_eq!(
            count("SELECT nope FROM orders", ParseDialect::UNTARGETED),
            1
        );
        assert_eq!(count("SELECT order_id FROM Orders", clickhouse), 0);
    }
}
