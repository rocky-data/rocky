//! The grammar Rocky parses model SQL with, and the lexer rules that differ
//! between warehouses.
//!
//! Every model parses with one grammar. Three lexer rules change where a
//! comment or a string ends, so they follow the model's target warehouse
//! (#2693). Read wrong, SQL can still parse, as a different query:
//!
//! ```text
//! select a /* /* */, b -- */        DuckDB nests comments: one column, a
//!  from t                           read flat:             two columns, a and b
//! ```

use std::ops::Range;

use sqlparser::ast::{Expr, Statement, Value};
use sqlparser::dialect::Dialect;
use sqlparser::keywords::Keyword;
use sqlparser::parser::{Parser, ParserError};
use sqlparser::tokenizer::{Location, Token, TokenWithSpan, Tokenizer, TokenizerError};

use crate::with_names::NameRules;

/// How one warehouse reads comments, string literals, `WITH` names and dot
/// calls.
///
/// The default, [`ParseDialect::UNTARGETED`], is for SQL whose warehouse is
/// not known. The per-warehouse rules live with the warehouse list, in
/// `rocky_compiler::operand_check::OperandDialect::parse_dialect`.
///
/// Always parse through [`ParseDialect::parse`]. It keeps the text of an
/// escaped literal, which `sqlparser`'s own entry point does not.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct ParseDialect {
    /// `/* a /* b */ c */` is one comment. Off: it ends at the first `*/`.
    pub nested_comments: bool,
    /// `\'` inside a plain `'…'` is a quote. Off: the `\` is an ordinary
    /// character and the `'` ends the string.
    pub backslash_escapes: bool,
    /// `E'…'` is a string whose `\'` is a quote. Off: `E` is a name.
    pub escape_string_constants: bool,
    /// What `\u` and `\U` mean inside `E'…'`.
    pub unicode_escapes: UnicodeEscapes,
    /// When a `FROM` name reads a `WITH` name that differs in case or quotes
    /// (#2696). It does not change how the SQL parses.
    pub with_names: NameRules,
    /// `email.upper()` can mean `upper(email)`, as in DuckDB (#3372). On when
    /// any warehouse the SQL runs on has that form, or when the warehouse is
    /// not known. It does not change how the SQL parses.
    pub dot_calls: bool,
}

/// What `\u` and `\U` mean inside `E'…'`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Default)]
pub enum UnicodeEscapes {
    /// `\uXXXX` and `\UXXXXXXXX` are one Unicode character, as `sqlparser`
    /// reads them. PostgreSQL does this.
    #[default]
    Decode,
    /// `\u` and `\U` are the plain letters. DuckDB does this.
    Letters,
    /// The warehouses the SQL runs on disagree (#3019). The literal is kept
    /// as written, so re-printed SQL gives each of them its own reading. It
    /// is refused where `Decode` refuses it.
    AsWritten,
}

/// True when `placeholder` is an `E'…'` literal that
/// [`UnicodeEscapes::AsWritten`] kept as written. It is a string constant,
/// not a value bound at run time.
pub fn is_as_written_literal(placeholder: &str) -> bool {
    placeholder.starts_with("E'") || placeholder.starts_with("e'")
}

impl Default for ParseDialect {
    fn default() -> Self {
        Self::UNTARGETED
    }
}

impl ParseDialect {
    /// No lexer rule on: comments end at the first `*/` and `\` is an ordinary
    /// character. [`Self::dot_calls`] is on: the warehouse may be DuckDB, and
    /// a column read must not go missing.
    pub const UNTARGETED: Self = Self {
        nested_comments: false,
        backslash_escapes: false,
        escape_string_constants: false,
        unicode_escapes: UnicodeEscapes::Decode,
        with_names: NameRules::IGNORE_CASE,
        dot_calls: true,
    };

    /// True when every warehouse reads `sql` the same way: the comments and
    /// strings end at the same place under every combination of the rules.
    ///
    /// For a caller that does not know the warehouse and must not act on a
    /// wrong reading. SQL that does not parse under one of them is `false`.
    pub fn reads_alike_everywhere(sql: &str) -> bool {
        if !Self::may_read_differently(sql) {
            return true;
        }
        let all: Vec<Self> = (1..16u8)
            .map(|rules| Self {
                nested_comments: rules & 1 != 0,
                backslash_escapes: rules & 2 != 0,
                escape_string_constants: rules & 4 != 0,
                // `AsWritten` changes how a literal prints, not where it
                // ends.
                unicode_escapes: if rules & 8 != 0 {
                    UnicodeEscapes::Letters
                } else {
                    UnicodeEscapes::Decode
                },
                with_names: NameRules::IGNORE_CASE,
                dot_calls: true,
            })
            .collect();
        Self::read_alike_under(sql, Self::UNTARGETED, &all)
    }

    /// True when a rule could change how `sql` reads: it has a `\`, a second
    /// `/*` or an `E'` string. A cheap test that spares the usual model a parse.
    fn may_read_differently(sql: &str) -> bool {
        sql.contains('\\')
            || sql.matches("/*").nth(1).is_some()
            || sql.contains("e'")
            || sql.contains("E'")
    }

    /// True when `sql` prints the same under each of `others` as under
    /// `base`: the comments and strings end at the same place.
    ///
    /// For a caller that knows which warehouses read the SQL (#3030). SQL
    /// that does not parse under one of them is `false`.
    pub fn read_alike_under(sql: &str, base: Self, others: &[Self]) -> bool {
        // Without one of these no rule applies. This keeps the usual model at
        // no extra parse.
        if !Self::may_read_differently(sql) {
            return true;
        }
        // Printed, because a literal that holds a `\` keeps its source text in
        // the tree only under `backslash_escapes`. See `parse`.
        let print = |dialect: Self| {
            let statements = dialect.parse(sql).ok()?;
            Some(
                statements
                    .iter()
                    .map(ToString::to_string)
                    .collect::<Vec<_>>(),
            )
        };
        let Some(first) = print(base) else {
            return false;
        };
        others.iter().all(|d| print(*d).as_ref() == Some(&first))
    }

    /// Split `sql` into tokens, comments and whitespace included, each with
    /// its source span. Comments and strings end where [`ParseDialect::parse`]
    /// ends them.
    ///
    /// Lines and columns are 1-based, columns count `char`s, and a span's end
    /// is the position just past the token.
    ///
    /// # Errors
    ///
    /// [`TokenizerError`] when the text does not tokenize.
    pub fn tokenize(self, sql: &str) -> Result<Vec<TokenWithSpan>, TokenizerError> {
        self.tokens(sql, false)
    }

    /// The tokens of `sql`. `unescape` is [`Tokenizer::with_unescape`]; an
    /// `E'…'` literal is decoded either way.
    fn tokens(self, sql: &str, unescape: bool) -> Result<Vec<TokenWithSpan>, TokenizerError> {
        let grammar = Grammar::new(self);
        let tokenize = |sql: &str| {
            Tokenizer::new(&grammar, sql)
                .with_unescape(unescape)
                .tokenize_with_location()
        };
        let has_unicode_escape = sql.contains("\\u") || sql.contains("\\U");
        if !(self.unicode_escapes == UnicodeEscapes::Letters && has_unicode_escape) {
            return tokenize(sql);
        }
        // `sqlparser` refuses a `\u` that names no character, such as
        // `E'C:\Users'`. `\w` is a plain letter to it, so this text has the
        // same tokens at the same places and shows where each literal is.
        let hidden = hide_unicode_escapes(sql);
        let mut literals = Vec::new();
        for token in tokenize(&hidden)? {
            if matches!(token.token, Token::EscapedStringLiteral(_)) {
                literals.push(byte_range(sql, &token)?);
            }
        }
        // Hide it in those literals only. Other text keeps its letters.
        let mut masked = String::with_capacity(sql.len());
        let mut end = 0;
        for literal in &literals {
            masked.push_str(&sql[end..literal.start]);
            masked.push_str(&hidden[literal.clone()]);
            end = literal.end;
        }
        masked.push_str(&sql[end..]);
        let mut tokens = tokenize(&masked)?;
        for token in &mut tokens {
            if matches!(token.token, Token::EscapedStringLiteral(_)) {
                let source = &sql[byte_range(sql, token)?];
                token.token = keep_u(&grammar, source, token.span.start)?;
            }
        }
        Ok(tokens)
    }

    /// Parse `sql` for printing back: every quoted text is kept as written.
    /// Use it wherever the printed tree is SQL that runs, or is compared as
    /// text: decoded, two different literals can print the same (#3010).
    ///
    /// `sqlparser` decodes `'a''''b'` to `a''b` and prints that without
    /// escaping it again, which the warehouse reads as `a'b` (#3017). The same
    /// holds for a quoted name. Kept as written, the value of a literal or a
    /// quoted identifier still holds its doubled quotes, so do not read it as
    /// the value the warehouse sees. `E'…'` is decoded either way, and printed
    /// escaped again, unless [`UnicodeEscapes::AsWritten`] keeps it as written,
    /// as in [`ParseDialect::parse`].
    pub(crate) fn parse_verbatim(self, sql: &str) -> Result<Vec<Statement>, ParserError> {
        self.parse_model_tokens(sql, self.tokens(sql, false)?)
    }

    /// Parse `sql` into its statements.
    ///
    /// Not for SQL that is printed and then run: see
    /// `ParseDialect::parse_verbatim`.
    ///
    /// With `backslash_escapes` on, a literal that holds a `\` keeps its
    /// source text: `'it\'s'` has the value `it\'s`, and `'\n'` the two
    /// characters `\n`. `sqlparser` would decode them and then print the
    /// decoded text without escaping it again: `'a\\b'` would come back as
    /// `'a\b'`, which the warehouse reads as a backspace.
    ///
    /// Under [`UnicodeEscapes::Letters`], `E'\U0001F600'` has the value
    /// `U0001F600` and `E'\u0041'` the value `u0041`. `sqlparser` would decode
    /// each to one character and print that, so re-printed SQL would change
    /// value, and refuse `E'C:\Users'`, where `\U` names no character (#3009).
    ///
    /// Under [`UnicodeEscapes::AsWritten`], an `E'…'` literal whose value
    /// those two readings disagree on is a [`Value::Placeholder`] holding its
    /// source text (see [`is_as_written_literal`]), so it prints unchanged.
    /// Such a literal is refused after a `.`.
    ///
    /// # Errors
    ///
    /// [`ParserError`] when the text does not tokenize or parse.
    pub fn parse(self, sql: &str) -> Result<Vec<Statement>, ParserError> {
        let mut tokens = self.tokens(sql, !self.backslash_escapes)?;
        if self.backslash_escapes {
            for token in &mut tokens {
                undouble_quotes(&mut token.token);
            }
        }
        self.parse_model_tokens(sql, tokens)
    }

    /// The statements of `tokens`, the tokens of `sql`. Both entry points
    /// end here, so that each keeps a literal [`UnicodeEscapes::AsWritten`]
    /// asks for.
    fn parse_model_tokens(
        self,
        sql: &str,
        mut tokens: Vec<TokenWithSpan>,
    ) -> Result<Vec<Statement>, ParserError> {
        let mut grammar = Grammar::new(self);
        if self.unicode_escapes == UnicodeEscapes::AsWritten {
            keep_as_written(&mut grammar, sql, &mut tokens)?;
        }
        parse_tokens(&grammar, tokens)
    }
}

/// Make a placeholder of every `E'…'` token that reads differently with `\u`
/// and `\U` as plain letters. A placeholder prints its text unchanged.
///
/// Refused after a `.`: `sqlparser` takes a placeholder there as a column
/// name (`t.$1`), which would accept SQL that each warehouse refuses.
///
/// The filler of `ON OVERFLOW TRUNCATE` is the other case: `sqlparser` takes
/// a string token there and no placeholder. The token stays, and `grammar`
/// makes the placeholder when it parses the expression.
fn keep_as_written(
    grammar: &mut Grammar,
    sql: &str,
    tokens: &mut [TokenWithSpan],
) -> Result<(), TokenizerError> {
    for at in 0..tokens.len() {
        let token = &tokens[at];
        if !matches!(token.token, Token::EscapedStringLiteral(_)) {
            continue;
        }
        let source = sql[byte_range(sql, token)?].to_string();
        let start = token.span.start;
        if keep_u(grammar, &source, start)? == token.token {
            continue;
        }
        let mut before = tokens[..at]
            .iter()
            .rev()
            .map(|t| &t.token)
            .filter(|t| !matches!(t, Token::Whitespace(_)));
        match (before.next(), before.next()) {
            (Some(Token::Period), _) => {
                return Err(TokenizerError {
                    message: format!("the literal {source} cannot follow `.`"),
                    location: start,
                });
            }
            (Some(Token::Word(last)), Some(Token::Word(first)))
                if first.keyword == Keyword::OVERFLOW && last.keyword == Keyword::TRUNCATE =>
            {
                grammar.kept_fillers.push((start, source));
            }
            _ => tokens[at].token = Token::Placeholder(source),
        }
    }
    Ok(())
}

/// [`ParseDialect::parse_verbatim`] for a caller that brings its own
/// `sqlparser` dialect.
pub(crate) fn parse_verbatim_with(
    dialect: &dyn Dialect,
    sql: &str,
) -> Result<Vec<Statement>, ParserError> {
    let tokens = Tokenizer::new(dialect, sql)
        .with_unescape(false)
        .tokenize_with_location()?;
    parse_tokens(dialect, tokens)
}

fn parse_tokens(
    dialect: &dyn Dialect,
    tokens: Vec<TokenWithSpan>,
) -> Result<Vec<Statement>, ParserError> {
    Parser::new(dialect)
        .with_tokens_with_locations(tokens)
        .parse_statements()
}

/// `sql` with the letter of every `\u` and `\U` replaced by `w`. No byte
/// offset, line or column changes.
fn hide_unicode_escapes(sql: &str) -> String {
    sql.replace("\\u", "\\w").replace("\\U", "\\W")
}

/// The `E'…'` token of `source`, one literal, with `\u` and `\U` as plain
/// letters: read again with that `\` removed. `start` is where the literal
/// is, for an error.
fn keep_u(grammar: &Grammar, source: &str, start: Location) -> Result<Token, TokenizerError> {
    let mut plain = String::with_capacity(source.len());
    let mut chars = source.chars().peekable();
    while let Some(c) = chars.next() {
        if c != '\\' {
            plain.push(c);
        } else if !matches!(chars.peek(), Some('u' | 'U')) {
            // Keep the escape whole, so the `\` of `\\u` is not
            // read as the start of a `\u`.
            plain.push(c);
            plain.extend(chars.next());
        }
    }
    let mut tokens = Tokenizer::new(grammar, &plain).tokenize()?;
    match (tokens.pop(), tokens.is_empty()) {
        (Some(token @ Token::EscapedStringLiteral(_)), true) => Ok(token),
        _ => Err(TokenizerError {
            message: format!("cannot read the literal {source} again"),
            location: start,
        }),
    }
}

/// The bytes of `sql` that `token` covers.
fn byte_range(sql: &str, token: &TokenWithSpan) -> Result<Range<usize>, TokenizerError> {
    match (
        byte_offset(sql, token.span.start),
        byte_offset(sql, token.span.end),
    ) {
        (Some(start), Some(end)) if start <= end => Ok(start..end),
        _ => Err(TokenizerError {
            message: "an E'…' literal has no location in its SQL".to_string(),
            location: token.span.start,
        }),
    }
}

/// The byte offset of a `sqlparser` location: 1-based line and column, the
/// column counted in characters.
fn byte_offset(sql: &str, location: Location) -> Option<usize> {
    let mut line = 1;
    let mut column = 1;
    for (offset, c) in sql.char_indices() {
        if (line, column) == (location.line, location.column) {
            return Some(offset);
        }
        if c == '\n' {
            line += 1;
            column = 1;
        } else {
            column += 1;
        }
    }
    ((line, column) == (location.line, location.column)).then_some(sql.len())
}

/// `with_unescape(false)` also leaves a doubled quote doubled. Undo that
/// where no backslash is involved, so identifiers and plain literals have the
/// same value under every [`ParseDialect`].
fn undouble_quotes(token: &mut Token) {
    match token {
        Token::Word(word) => {
            if let Some(quote) = word.quote_style
                && word.value.contains(quote)
            {
                word.value = word
                    .value
                    .replace(&format!("{quote}{quote}"), &quote.to_string());
            }
        }
        Token::SingleQuotedString(text) | Token::NationalStringLiteral(text)
            if !text.contains('\\') && text.contains('\'') =>
        {
            *text = text.replace("''", "'");
        }
        _ => {}
    }
}

/// The one grammar Rocky parses model SQL with, for every warehouse.
///
/// Private, so no caller can hand it to `sqlparser` and skip
/// [`ParseDialect::parse`].
#[derive(Debug)]
struct Grammar {
    rules: ParseDialect,
    /// The `E'…'` tokens to parse as written: where each starts, and its
    /// source text. See `keep_as_written`.
    kept_fillers: Vec<(Location, String)>,
}

impl Grammar {
    fn new(rules: ParseDialect) -> Self {
        Self {
            rules,
            kept_fillers: Vec::new(),
        }
    }
}

impl Dialect for Grammar {
    fn supports_nested_comments(&self) -> bool {
        self.rules.nested_comments
    }

    fn supports_string_literal_backslash_escape(&self) -> bool {
        self.rules.backslash_escapes
    }

    fn supports_string_escape_constant(&self) -> bool {
        self.rules.escape_string_constants
    }

    /// `sqlparser` accepts an `E'…'` token as an expression only under its own
    /// PostgreSQL and generic dialects.
    fn parse_prefix(&self, parser: &mut Parser) -> Option<Result<Expr, ParserError>> {
        let token = parser.peek_token_ref();
        if !matches!(token.token, Token::EscapedStringLiteral(_)) {
            return None;
        }
        let start = token.span.start;
        match self.kept_fillers.iter().find(|(at, _)| *at == start) {
            Some((_, source)) => {
                let span = parser.next_token().span;
                let value = Value::Placeholder(source.clone()).with_span(span);
                Some(Ok(Expr::Value(value)))
            }
            None => Some(parser.parse_value().map(Expr::Value)),
        }
    }

    fn is_identifier_start(&self, ch: char) -> bool {
        ch.is_ascii_alphabetic() || ch == '_'
    }

    fn is_identifier_part(&self, ch: char) -> bool {
        ch.is_ascii_alphanumeric() || ch == '_'
    }

    fn supports_filter_during_aggregation(&self) -> bool {
        true
    }

    fn supports_group_by_expr(&self) -> bool {
        true
    }

    fn supports_named_fn_args_with_eq_operator(&self) -> bool {
        true
    }

    /// `SELECT * EXCEPT (a, b)` — star-exclusion.
    ///
    /// Databricks SQL and BigQuery both accept it, and sqlparser's own
    /// `DatabricksDialect` enables it; this hand-rolled dialect simply never
    /// overrode the trait default of `false`. Measured against a real analytics
    /// corpus, that one omission accounted for **245 of 249** parse failures —
    /// 15.8% of models unparseable and 12.3% of join sites invisible to any
    /// AST-based analysis (#1224).
    ///
    /// `* EXCLUDE (…)` and `* REPLACE (…)` are enabled below (#2618).
    fn supports_select_wildcard_except(&self) -> bool {
        true
    }

    /// `SELECT * EXCLUDE (a, b)` — DuckDB's and Snowflake's star-exclusion.
    ///
    /// Rocky uses this one grammar for every target warehouse, so this
    /// accepts `EXCLUDE` for a Databricks or BigQuery model too. That is
    /// deliberate (#2618): refusing to parse a DuckDB model refused the whole
    /// project, while a warehouse that lacks the syntax rejects it at run
    /// time anyway. A project that sets `[portability] target_dialect` gets
    /// a `P001` for it on a target without `EXCLUDE`. Every pass that expands
    /// a star reads the exclusion (`rocky_sql::lineage::StarModifiers`).
    fn supports_select_wildcard_exclude(&self) -> bool {
        true
    }

    /// `SELECT * REPLACE (expr AS col)` — DuckDB, Snowflake and BigQuery.
    ///
    /// Same reasoning as `EXCLUDE` above; `P001` catches it on Databricks. A
    /// replaced column keeps its name and position but not its source type,
    /// so star expansion gives it no `Direct` lineage edge.
    fn supports_select_wildcard_replace(&self) -> bool {
        true
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// #2618: DuckDB's `* EXCLUDE` and `* REPLACE` parse, as `* EXCEPT` does.
    /// Mutation that must turn this red: drop either dialect flag.
    #[test]
    fn star_exclude_and_replace_parse() {
        for sql in [
            "select * exclude (status) from main.raw_orders",
            "SELECT * EXCLUDE status FROM t",
            "SELECT t.* EXCLUDE (a, b) FROM t",
            "SELECT * REPLACE (a + 1 AS a) FROM t",
            "SELECT * EXCLUDE (b) REPLACE (a + 1 AS a) FROM t",
            "WITH c AS (SELECT * EXCLUDE (x) FROM t) SELECT * FROM c",
        ] {
            crate::parser::parse_sql(sql).unwrap_or_else(|e| panic!("{sql:?} must parse: {e}"));
        }
        // `REPLACE` the function still parses as a function.
        crate::parser::parse_sql("SELECT *, REPLACE(a, 'x', 'y') AS r FROM t").expect("function");
    }

    /// #1224: `SELECT * EXCEPT (…)` is the single construct that accounted for
    /// 245 of 249 parse failures across a 1553-model real-world corpus.
    ///
    /// The failure mode is what makes it expensive: an unparseable model does
    /// not error, it simply contributes nothing to any AST-driven analysis, so
    /// lineage and grain checks report clean results over a corpus they only
    /// partly read.
    ///
    /// Mutation that must turn this red: drop
    /// `supports_select_wildcard_except` from the dialect.
    #[test]
    fn star_exclusion_parses() {
        for sql in [
            // The issue's repro.
            "SELECT * EXCEPT (updated_at, _loaded_at) FROM stg_orders",
            // Single exclusion, and a qualified star.
            "SELECT * EXCEPT (id) FROM t",
            "SELECT t.* EXCEPT (id) FROM t",
            // Alongside other select items, and in a CTE.
            "SELECT a, t.* EXCEPT (b) FROM t",
            "WITH c AS (SELECT * EXCEPT (x) FROM t) SELECT * FROM c",
        ] {
            crate::parser::parse_sql(sql).unwrap_or_else(|e| panic!("{sql:?} must parse: {e}"));
        }
    }

    /// The point of parsing it is that downstream analysis can now SEE it.
    ///
    /// A parse failure is silent — the model contributes nothing to lineage
    /// rather than raising — so "it parses" is necessary but not sufficient.
    /// This asserts the read actually reaches the lineage extractor, which is
    /// what the 12.3%-of-join-sites figure in #1224 is about.
    #[test]
    fn star_exclusion_reaches_lineage_extraction() {
        let lin =
            crate::lineage::extract_lineage("SELECT * EXCEPT (updated_at) FROM main.stg_orders")
                .expect("lineage over a star-exclusion query");
        let refs: Vec<String> = lin
            .source_tables
            .iter()
            .map(|t| format!("{t:?}").to_lowercase())
            .collect();
        assert!(
            refs.iter().any(|r| r.contains("stg_orders")),
            "the FROM relation must be visible to lineage: {refs:?}"
        );
    }

    /// The control: ordinary stars keep working, so the test above is not
    /// passing because the dialect became permissive about everything.
    #[test]
    fn a_plain_star_still_parses_and_a_bare_except_is_still_a_set_operator() {
        crate::parser::parse_sql("SELECT * FROM t").expect("plain star");
        // `EXCEPT` as a set operator must not be shadowed by the star form.
        crate::parser::parse_sql("SELECT a FROM t EXCEPT SELECT a FROM u")
            .expect("set-operator EXCEPT");
    }

    #[test]
    fn test_identifier_rules() {
        let dialect = Grammar::new(ParseDialect::UNTARGETED);
        assert!(dialect.is_identifier_start('a'));
        assert!(dialect.is_identifier_start('_'));
        assert!(!dialect.is_identifier_start('1'));
        assert!(dialect.is_identifier_part('a'));
        assert!(dialect.is_identifier_part('1'));
        assert!(dialect.is_identifier_part('_'));
        assert!(!dialect.is_identifier_part('-'));
    }

    const BACKSLASH: ParseDialect = ParseDialect {
        backslash_escapes: true,
        ..ParseDialect::UNTARGETED
    };
    const NESTED: ParseDialect = ParseDialect {
        nested_comments: true,
        ..ParseDialect::UNTARGETED
    };
    const ESCAPE_CONSTANT: ParseDialect = ParseDialect {
        escape_string_constants: true,
        ..ParseDialect::UNTARGETED
    };

    /// `sql` parsed as one statement and printed again.
    fn reprint(dialect: ParseDialect, sql: &str) -> String {
        let statements = dialect
            .parse(sql)
            .unwrap_or_else(|e| panic!("{sql:?} must parse: {e}"));
        assert_eq!(statements.len(), 1, "{sql:?}");
        statements[0].to_string()
    }

    /// #2693: SQL Rocky prints again must mean what the author wrote. Mutation
    /// that must turn this red: drop `with_unescape(false)`.
    #[test]
    fn a_backslash_literal_prints_as_it_was_written() {
        for sql in [
            r"SELECT 'it\'s' AS x",
            r"SELECT 'a\\b' AS x",
            r"SELECT '\n' AS x",
            r"SELECT 'a\\''b' AS x",
            r"SELECT 'x\'''' AS x",
            r"SELECT '''\\' AS x",
            r"SELECT 'x\\' AS a, 'y' AS b",
            r"SELECT N'it\'s' AS x",
            r"SELECT a FROM t WHERE a LIKE 'x\_%' ESCAPE '\\'",
        ] {
            assert_eq!(reprint(BACKSLASH, sql), sql);
        }
    }

    /// #3009: with the rule on, `\u` and `\U` are plain letters, on every line. Mutation
    /// that must turn this red: skip `keep_u` in `parse`.
    #[test]
    fn a_unicode_escape_stays_a_plain_letter() {
        let keeps = ParseDialect {
            unicode_escapes: UnicodeEscapes::Letters,
            ..ESCAPE_CONSTANT
        };
        let sql = "SELECT 'é' AS a,\n E'é\\U0001F600' AS b, E'\\\\U1' AS c";
        assert_eq!(
            reprint(keeps, sql),
            "SELECT 'é' AS a, E'éU0001F600' AS b, E'\\\\U1' AS c"
        );
        assert_eq!(
            reprint(keeps, r"SELECT E'\u0041' AS b"),
            "SELECT E'u0041' AS b"
        );
        assert_eq!(
            reprint(ESCAPE_CONSTANT, r"SELECT E'\U0001F600' AS b"),
            "SELECT E'\u{1F600}' AS b"
        );
    }

    /// #3009: DuckDB accepts a `\u` that names no character, so Rocky does too,
    /// and the text outside the literal keeps its `\u`. Mutation that must turn
    /// this red: tokenize `sql` before its `\u` is hidden in `tokens`.
    #[test]
    fn a_unicode_escape_that_names_no_character_parses() {
        let keeps = ParseDialect {
            unicode_escapes: UnicodeEscapes::Letters,
            ..ESCAPE_CONSTANT
        };
        for (literal, printed) in [
            (r"E'\user'", "E'user'"),
            (r"E'C:\Users\me'", "E'C:Usersme'"),
            (r"E'\uD83D'", "E'uD83D'"),
            (r"E'\u'", "E'u'"),
            (r"E'\U'", "E'U'"),
            (r"E'\'\u\\\U'", r"E'\'u\\U'"),
        ] {
            let around = |literal: &str| {
                format!(r#"SELECT 'é\user' AS "\Ua", {literal} AS b, '\uD83D' AS c"#)
            };
            let sql = around(literal);
            assert_eq!(reprint(keeps, &sql), around(printed), "{sql}");

            // The tokens cover the text: a hidden letter moves nothing.
            let tokens = keeps.tokenize(&sql).expect(&sql);
            let covered: String = tokens
                .iter()
                .map(|t| &sql[byte_range(&sql, t).unwrap()])
                .collect();
            assert_eq!(covered, sql);

            // PostgreSQL refuses these, so the rule off still does.
            assert!(ESCAPE_CONSTANT.parse(&sql).is_err(), "{sql}");
        }
        // A `\u` in a comment is not touched and opens nothing.
        assert_eq!(
            reprint(keeps, "SELECT a /* \\u E' */, E'\\user' AS b -- \\U'"),
            "SELECT a, E'user' AS b"
        );
        // An unterminated literal is still refused.
        assert!(keeps.parse(r"SELECT E'\user").is_err());
    }

    /// A literal or identifier with no backslash reads the same under every
    /// rule set. Mutation that must turn this red: drop `undouble_quotes`.
    #[test]
    fn sql_without_a_backslash_parses_the_same_under_every_rule_set() {
        for sql in [
            "SELECT 'it''s' AS x, N'it''s' AS y FROM t",
            "SELECT '''abc''' AS x",
            "SELECT '' AS x, '''' AS y",
            "SELECT \"a\"\"b\", `c``d` FROM t",
            "SELECT a /* one */, b -- two\n FROM t",
        ] {
            let plain = ParseDialect::UNTARGETED.parse(sql).expect(sql);
            for dialect in [BACKSLASH, NESTED, ESCAPE_CONSTANT] {
                assert_eq!(dialect.parse(sql).expect(sql), plain, "{sql:?} {dialect:?}");
            }
        }
    }

    /// Each rule moves the end of a comment or a string, and only its own.
    #[test]
    fn each_rule_changes_only_its_own_form() {
        let columns = |dialect: ParseDialect, sql: &str| -> Option<usize> {
            let statements = dialect.parse(sql).ok()?;
            let Some(Statement::Query(query)) = statements.first() else {
                return None;
            };
            Some(query.body.as_select()?.projection.len())
        };
        let nested = "SELECT a /* /* */, b -- */\n FROM t";
        assert_eq!(columns(NESTED, nested), Some(1));
        for other in [ParseDialect::UNTARGETED, BACKSLASH, ESCAPE_CONSTANT] {
            assert_eq!(columns(other, nested), Some(2), "{other:?}");
        }

        let backslash = r"SELECT 'x\' AS a, b, '' AS c FROM t";
        assert_eq!(columns(ParseDialect::UNTARGETED, backslash), Some(3));
        assert_eq!(columns(NESTED, backslash), Some(3));
        assert_eq!(columns(ESCAPE_CONSTANT, backslash), Some(3));
        // The string runs on to the next quote, so the rest is unterminated.
        assert_eq!(columns(BACKSLASH, backslash), None);

        let constant = "SELECT e'\\'' AS q, a FROM t -- '";
        assert_eq!(columns(ESCAPE_CONSTANT, constant), Some(2));
        for other in [ParseDialect::UNTARGETED, NESTED, BACKSLASH] {
            assert_ne!(columns(other, constant), Some(2), "{other:?}");
        }
        // A plain string in the same SQL keeps its backslash.
        assert_eq!(
            reprint(ESCAPE_CONSTANT, r"SELECT E'it\'s' AS q, 'a\' AS p"),
            r"SELECT E'it\'s' AS q, 'a\' AS p"
        );
    }
}
