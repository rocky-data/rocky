//! Canonical re-emit of model SQL for cosmetic-invariant comparison.
//!
//! [`normalize`] parses a single model `SELECT` with the grammar the rest of
//! the engine uses, keeping quoted text as written, and re-emits the AST via
//! its `Display` impl. The re-emit collapses whitespace, strips comments and
//! prints keywords in one case, so the returned string does not change under
//! those cosmetic edits.
//!
//! ## Names are kept as written
//!
//! Table, CTE and derived-table aliases are **not** renamed, so an edit that
//! only renames an alias gives a different form. Renaming them by position
//! gave different queries the same form (#3032): `x.*`, a bare row reference
//! or a struct field still named the old alias, and a real table or a column
//! outside the alias's scope was rewritten as if it were the alias. Telling
//! these apart needs each warehouse's name binding and, at times, the tables'
//! columns. A missed match costs one rebuild. A wrong match keeps old rows.

use crate::dialect::ParseDialect;

/// Re-emit `sql` in a canonical, cosmetic-invariant form.
///
/// Returns `Some(normalized)` when `sql` parses as a single statement, or
/// `None` when it does not. A `None` here is a deliberate fail-safe signal:
/// callers that compare normalised forms must treat an un-normalisable model
/// as *never equal* to any other, never as a match.
///
/// The result is invariant to comment edits, insignificant whitespace and
/// keyword case. It is **not** a semantic-equivalence oracle — it does not
/// fold alias names, join-order, parenthesisation, or `AS`-keyword
/// optionality, and it never rewrites string-literal content.
///
/// The warehouse is not known here, so SQL that two warehouses read
/// differently (a `/*` inside a comment, a `\` before a quote) also returns
/// `None`. Read with the wrong rules, an edit to a column can look like an edit
/// to a comment, and the changed model would be skipped (#2693).
#[must_use]
pub fn normalize(sql: &str) -> Option<String> {
    if !ParseDialect::reads_alike_everywhere(sql) {
        return None;
    }
    // Quoted text is kept as written. Decoded and printed again, two different
    // literals can come out the same (#3010).
    let mut statements = ParseDialect::UNTARGETED.parse_verbatim(sql).ok()?;
    if statements.len() != 1 {
        return None;
    }
    statements.pop().map(|statement| statement.to_string())
}

#[cfg(test)]
mod tests {
    use super::*;

    /// #2693: DuckDB nests comments, so `, b -- */` is a comment there and a
    /// column elsewhere. The two texts differ only in it. Mutation that must
    /// turn this red: drop the `reads_alike_everywhere` check.
    #[test]
    fn sql_that_warehouses_read_differently_never_normalizes() {
        for sql in [
            "SELECT a /* /* */, b -- */\n FROM t",
            r"SELECT 'x\' AS a, b, '' AS c FROM t",
            r"SELECT 'it\'s' AS a FROM t",
        ] {
            assert_eq!(normalize(sql), None, "{sql:?}");
        }
    }

    /// #3010: `'a''''b'` is `a''b` and `'a''b'` is `a'b`. `sqlparser` prints the
    /// decoded value of the first without escaping it again, as the second.
    /// Mutation that must turn this red: parse with `parse_single_statement`.
    #[test]
    fn different_quoted_text_never_shares_a_form() {
        for (one, other) in [
            ("SELECT 'a''''b' AS v FROM t", "SELECT 'a''b' AS v FROM t"),
            ("SELECT '''''' AS v FROM t", "SELECT '''' AS v FROM t"),
            ("SELECT N'a''''b' AS v FROM t", "SELECT N'a''b' AS v FROM t"),
            (r#"SELECT "a""""b" FROM t"#, r#"SELECT "a""b" FROM t"#),
            ("SELECT `a````b` FROM t", "SELECT `a``b` FROM t"),
        ] {
            let (one_form, other_form) = (normalize(one), normalize(other));
            assert!(one_form.is_some() && other_form.is_some(), "{one:?}");
            assert_ne!(one_form, other_form, "{one:?} vs {other:?}");
        }
    }

    /// `sqlparser` decodes an `E'…'` string whatever it is told, so it would
    /// print `E'\u0041'` as `E'A'`, which DuckDB does not read as the same
    /// text. Such SQL must have no form at all.
    #[test]
    fn an_escape_string_constant_never_normalizes() {
        for sql in [
            r"SELECT E'\u0041' AS v FROM t",
            "SELECT E'A' AS v FROM t",
            "SELECT a FROM t WHERE a = e'x'",
        ] {
            assert_eq!(normalize(sql), None, "{sql:?}");
        }
    }

    /// The form of an ordinary quoted text is the text as written.
    #[test]
    fn a_doubled_quote_is_kept_as_written() {
        let sql = r#"SELECT 'it''s' AS "say ""hi""" FROM t"#;
        assert_eq!(normalize(sql).as_deref(), Some(sql));
    }

    /// A backslash or two comments alone must not cost a model its skip.
    #[test]
    fn sql_that_every_warehouse_reads_alike_still_normalizes() {
        for sql in [
            r"SELECT regexp_extract(a, '\d+') AS n FROM t",
            r"SELECT 'it''s \d' AS n FROM t",
            "SELECT a /* /* */ -- */\n FROM t",
            "SELECT a /* one */, b /* two */ FROM t",
            "SELECT a FROM t WHERE a LIKE'x%'",
        ] {
            assert!(normalize(sql).is_some(), "{sql:?}");
        }
    }

    #[test]
    fn comments_are_stripped() {
        let with_comment = "SELECT id /* the key */ FROM cat.sch.t -- trailing\n WHERE id > 0";
        let without = "SELECT id FROM cat.sch.t WHERE id > 0";
        assert_eq!(normalize(with_comment), normalize(without));
        assert!(!normalize(with_comment).unwrap().contains("the key"));
    }

    #[test]
    fn whitespace_is_collapsed() {
        let spaced = "SELECT     id,\n\n   name\nFROM    cat.sch.t";
        let tight = "SELECT id, name FROM cat.sch.t";
        assert_eq!(normalize(spaced), normalize(tight));
    }

    #[test]
    fn keyword_case_is_invariant() {
        // The end is case-invariance, delivered by the AST Display re-emit —
        // not a blanket lowercase. Mixed- and upper-case keyword inputs must
        // normalise to the *same* string.
        let lower = "select id from cat.sch.t where id > 10";
        let upper = "SELECT id FROM cat.sch.t WHERE id > 10";
        assert_eq!(normalize(lower), normalize(upper));
    }

    #[test]
    fn string_literal_case_is_preserved() {
        // A blanket lowercase would collapse these into a false match. The
        // structural re-emit keeps literal contents byte-exact, so they must
        // normalise to *different* strings.
        let a = "SELECT id FROM cat.sch.t WHERE name = 'Alice'";
        let b = "SELECT id FROM cat.sch.t WHERE name = 'alice'";
        assert_ne!(normalize(a), normalize(b));
    }

    /// #3032: each pair is two different queries that renaming aliases by
    /// position printed as one. Mutation that must turn this red: rename
    /// table or CTE aliases to positional tokens again.
    #[test]
    fn different_queries_never_share_a_form_through_alias_names() {
        for (one, other) in [
            // References the rename did not reach.
            (
                "SELECT x.* FROM a x JOIN b y ON x.k = y.k",
                "SELECT x.* FROM a y JOIN b x ON y.k = x.k",
            ),
            (
                "SELECT count(x.*) AS n FROM a x JOIN b y ON x.k = y.k",
                "SELECT count(x.*) AS n FROM a y JOIN b x ON y.k = x.k",
            ),
            (
                "SELECT x AS r FROM a x JOIN b y ON x.k = y.k",
                "SELECT x AS r FROM a y JOIN b x ON y.k = x.k",
            ),
            (
                "SELECT x.c.d FROM a x JOIN b y ON x.k = y.k",
                "SELECT x.c.d FROM a y JOIN b x ON y.k = x.k",
            ),
            (
                "SELECT X.c FROM a x JOIN b y ON x.k = y.k",
                "SELECT X.c FROM a y JOIN b x ON y.k = x.k",
            ),
            // Names rewritten that never pointed at the alias.
            ("SELECT a.c FROM a a", "SELECT b.c FROM b b"),
            (
                "WITH a AS (SELECT * FROM a) SELECT * FROM a",
                "WITH b AS (SELECT * FROM b) SELECT * FROM b",
            ),
            (
                "SELECT x.f FROM (SELECT x.k FROM t AS x) AS d",
                "SELECT y.f FROM (SELECT y.k FROM t AS y) AS d",
            ),
            (
                "SELECT _t0.c FROM _t0 JOIN b x",
                "SELECT x.c FROM _t0 JOIN b x",
            ),
        ] {
            let (one_form, other_form) = (normalize(one), normalize(other));
            assert!(one_form.is_some() && other_form.is_some(), "{one:?}");
            assert_ne!(one_form, other_form, "{one:?} vs {other:?}");
        }
    }

    #[test]
    fn output_column_alias_is_preserved() {
        // Renaming the *output* column name is a semantic change and must NOT
        // be collapsed by the normaliser.
        let a = "SELECT id AS customer_id FROM cat.sch.t";
        let b = "SELECT id AS user_id FROM cat.sch.t";
        assert_ne!(normalize(a), normalize(b));
        assert!(normalize(a).unwrap().contains("customer_id"));
    }

    #[test]
    fn semantic_predicate_change_is_distinct() {
        let a = "SELECT id FROM cat.sch.t WHERE id > 10";
        let b = "SELECT id FROM cat.sch.t WHERE id > 20";
        assert_ne!(normalize(a), normalize(b));
    }

    #[test]
    fn unparseable_sql_returns_none() {
        assert_eq!(normalize("SELCT FROM"), None);
        assert_eq!(normalize(""), None);
        // Multiple statements are not a single model body.
        assert_eq!(normalize("SELECT 1; SELECT 2"), None);
    }

    #[test]
    fn normalization_is_idempotent() {
        let sql = "SELECT a.id FROM cat.sch.orders AS a";
        let once = normalize(sql).unwrap();
        let twice = normalize(&once).unwrap();
        assert_eq!(once, twice);
    }
}
