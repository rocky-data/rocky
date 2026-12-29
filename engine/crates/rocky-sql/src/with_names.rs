//! Which `WITH` name a `FROM` name reads, as the target warehouse binds it.
//!
//! Warehouses compare names differently when one is quoted (#2696):
//!
//! ```text
//! WITH "Orders" AS (...) SELECT ... FROM orders
//!   DuckDB      ignores ASCII case      -> the CTE
//!   PostgreSQL  keeps the quoted case   -> the table `orders`
//!   Snowflake   depends on a setting    -> not known
//! ```
//!
//! So a lookup has four answers, not two. When the target's rules disagree
//! about a table, the read is [`WithRead::Unsure`] and its columns are not
//! known: naming either relation could give a column the wrong type. When they
//! agree it is a `WITH` name but not which one, it is [`WithRead::SomeCte`]:
//! never a table, and its columns are not known either.
//!
//! The rules of each warehouse live with the warehouse list, in
//! `rocky_compiler::with_names`. They travel with
//! [`ParseDialect::with_names`](crate::dialect::ParseDialect::with_names), so
//! type inference and lineage cannot disagree about a read.

use sqlparser::ast;

/// One rule a warehouse can compare two names by.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum NameRule {
    /// Case never matters, quoted or not. Whether a letter outside ASCII
    /// folds is not claimed.
    IgnoreCase,
    /// ASCII case never matters, quoted or not; a letter outside ASCII keeps
    /// its case. DuckDB's rule.
    IgnoreAsciiCase,
    /// An unquoted name folds to upper case; a quoted one stays as spelled.
    UnquotedUpper,
    /// An unquoted name folds to lower case; a quoted one stays as spelled.
    UnquotedLower,
    /// Case always matters, quoted or not.
    AsSpelled,
}

impl NameRule {
    const ALL: [Self; 5] = [
        Self::IgnoreCase,
        Self::IgnoreAsciiCase,
        Self::UnquotedUpper,
        Self::UnquotedLower,
        Self::AsSpelled,
    ];

    /// Whether `a` and `b` are one name under this rule. `None` when it
    /// depends on how the warehouse folds a letter outside ASCII: DuckDB
    /// leaves `É` and `é` apart, others may not.
    fn same(self, a: &Name, b: &Name) -> Option<bool> {
        if self == Self::IgnoreAsciiCase {
            return Some(a.value.eq_ignore_ascii_case(&b.value));
        }
        let folded = |unicode: bool| {
            let fold = |name: &Name| {
                let keep = match self {
                    Self::IgnoreCase | Self::IgnoreAsciiCase => false,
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

/// Every [`NameRule`] the SQL can meet. More than one when the rule depends on
/// a setting Rocky does not read, or when the model runs on several
/// warehouses.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct NameRules(u8);

impl NameRules {
    /// Case never matters: the rule used when no warehouse is known (#2696).
    pub const IGNORE_CASE: Self = Self::NONE.with(NameRule::IgnoreCase);
    /// Any rule at all, for a warehouse Rocky does not know.
    pub const ANY: Self = Self::IGNORE_CASE
        .with(NameRule::IgnoreAsciiCase)
        .with(NameRule::UnquotedUpper)
        .with(NameRule::UnquotedLower)
        .with(NameRule::AsSpelled);
    const NONE: Self = Self(0);

    /// The one rule `rule`.
    pub const fn only(rule: NameRule) -> Self {
        Self::NONE.with(rule)
    }

    /// These rules and `rule`.
    #[must_use]
    pub const fn with(self, rule: NameRule) -> Self {
        Self(self.0 | 1 << rule as u8)
    }

    /// The rules in either set.
    #[must_use]
    pub const fn union(self, other: Self) -> Self {
        Self(self.0 | other.0)
    }

    fn iter(self) -> impl Iterator<Item = NameRule> {
        NameRule::ALL
            .into_iter()
            .filter(move |rule| self.0 & (1 << *rule as u8) != 0)
    }
}

impl Default for NameRules {
    fn default() -> Self {
        Self::IGNORE_CASE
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
            // DuckDB reads `FROM 'updates'` as the name `updates`.
            quote @ ('"' | '`' | '\'') => quote,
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

/// The text of the single identifier `read` spells, without its quotes.
/// `None` for a name of several parts.
pub(crate) fn unquoted(read: &str) -> Option<String> {
    Name::parse(read).map(|name| name.value)
}

/// What a read reaches among the `WITH` names in scope.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum WithRead<T> {
    /// This `WITH` name, on every warehouse the model runs on.
    Cte(T),
    /// None of them, on any of those warehouses.
    NotACte,
    /// A `WITH` name on every one of those warehouses, but which one depends
    /// on the warehouse or a setting.
    SomeCte,
    /// A `WITH` name or a table: it depends on the warehouse, or on a setting
    /// Rocky does not read.
    Unsure,
}

/// What one [`NameRule`] makes of a read.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum UnderRule {
    /// The entry at this index.
    At(usize),
    /// Some entry, not known which.
    SomeName,
    /// No entry.
    Nothing,
    /// An entry or none.
    Unknown,
}

impl UnderRule {
    /// What two rules make of a read together.
    fn merge(self, other: Self) -> Self {
        match (self, other) {
            _ if self == other => self,
            (Self::At(_) | Self::SomeName, Self::At(_) | Self::SomeName) => Self::SomeName,
            _ => Self::Unknown,
        }
    }
}

/// Whether the single identifier `reference` names the relation bound as
/// `binding`, under every rule in `rules`. `None` when it depends on the
/// warehouse, or on a setting Rocky does not read (#3183).
pub fn same_name(rules: NameRules, binding: &ast::Ident, reference: &ast::Ident) -> Option<bool> {
    let mut names = WithNames::new(rules);
    names.insert(binding, ());
    match names.get(&reference.to_string()) {
        WithRead::Cte(&()) => Some(true),
        WithRead::NotACte => Some(false),
        WithRead::SomeCte | WithRead::Unsure => None,
    }
}

/// The `WITH` names in scope of one query, and what each holds (#2674).
#[derive(Debug, Clone)]
pub struct WithNames<V> {
    rules: NameRules,
    entries: Vec<(Name, V)>,
}

impl<V> WithNames<V> {
    /// No names yet, for a query whose warehouses compare names by `rules`.
    pub fn new(rules: NameRules) -> Self {
        Self {
            rules,
            entries: Vec::new(),
        }
    }

    /// Bring the `WITH` name `alias` into scope; a later one of the same
    /// name hides an earlier one.
    pub fn insert(&mut self, alias: &ast::Ident, value: V) {
        let name = Name {
            value: alias.value.clone(),
            quoted: alias.quote_style.is_some(),
        };
        self.entries.push((name, value));
    }

    /// The rules names are compared by.
    pub(crate) fn rules(&self) -> NameRules {
        self.rules
    }

    /// How many names are in scope.
    pub fn len(&self) -> usize {
        self.entries.len()
    }

    /// Whether no name is in scope.
    pub fn is_empty(&self) -> bool {
        self.entries.is_empty()
    }

    /// Drop the names brought into scope after the first `len`, as when a
    /// query ends.
    pub fn truncate(&mut self, len: usize) {
        self.entries.truncate(len);
    }

    /// What the read spelled `read` (as SQL text) reaches: `cte` of the
    /// `WITH` name it reads, or `outer` when it reads none of these names.
    ///
    /// `None`, without asking `outer`, when Rocky cannot tell what it reads.
    pub fn resolve<'v, R>(
        &'v self,
        read: &str,
        cte: impl FnOnce(&'v V) -> R,
        outer: impl FnOnce() -> Option<R>,
    ) -> Option<R> {
        match self.get(read) {
            WithRead::Cte(value) => Some(cte(value)),
            WithRead::NotACte => outer(),
            WithRead::SomeCte | WithRead::Unsure => None,
        }
    }

    /// What the read spelled `read` (as SQL text) reaches.
    pub fn get(&self, read: &str) -> WithRead<&V> {
        if self.entries.is_empty() {
            return WithRead::NotACte;
        }
        let Some(read) = Name::parse(read) else {
            return WithRead::NotACte;
        };
        let merged = self
            .rules
            .iter()
            .map(|rule| self.under(rule, &read))
            .reduce(UnderRule::merge);
        match merged {
            Some(UnderRule::At(at)) => WithRead::Cte(&self.entries[at].1),
            Some(UnderRule::SomeName) => WithRead::SomeCte,
            Some(UnderRule::Nothing) => WithRead::NotACte,
            Some(UnderRule::Unknown) | None => WithRead::Unsure,
        }
    }

    /// What `rule` alone makes of `read`, newest name first.
    fn under(&self, rule: NameRule, read: &Name) -> UnderRule {
        // Whether a newer name may or may not be the one read.
        let mut maybe = false;
        for (at, (name, _)) in self.entries.iter().enumerate().rev() {
            match rule.same(name, read) {
                Some(true) if maybe => return UnderRule::SomeName,
                Some(true) => return UnderRule::At(at),
                Some(false) => {}
                None => maybe = true,
            }
        }
        if maybe {
            UnderRule::Unknown
        } else {
            UnderRule::Nothing
        }
    }
}
