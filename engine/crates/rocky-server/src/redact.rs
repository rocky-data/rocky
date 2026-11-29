//! What an HTTP response may say about a file that did not load.
//!
//! `toml` quotes the source line a parse error points at, and `serde` and the
//! config loader quote the offending value in the reason. A response keeps the
//! line, the column, the key path and the reason, and none of the values. The
//! CLI's own report is unchanged.

/// The text `toml` starts a parse error with.
const TOML_PARSE_ERROR: &str = "TOML parse error";

/// For a message that is known to report a config error: the line and column,
/// the key path and a reason with no value in it.
///
/// `serde` and the config loader quote the offending value in the reason
/// (``invalid type: integer `99887766` ``, ``unknown variant `X` ``,
/// `unsupported pipeline type: 'X'`). This drops the TOML source snippet, then
/// replaces every quoted span with `<value>`, except a span that names a key,
/// field or table (``for key `adapter.default.token` ``).
pub fn without_config_values(message: &str) -> String {
    let message = without_toml_source_snippet(message);
    let chars: Vec<char> = message.chars().collect();
    let mut out = String::with_capacity(message.len());
    let mut i = 0;
    while i < chars.len() {
        let c = chars[i];
        let starts_span = matches!(c, '`' | '\'' | '"')
            && (i == 0 || chars[i - 1].is_whitespace() || matches!(chars[i - 1], ':' | '(' | '['));
        let close = starts_span.then(|| closing_quote(&chars, i)).flatten();
        let Some(close) = close else {
            out.push(c);
            i += 1;
            continue;
        };
        let before = out.trim_end().to_ascii_lowercase();
        let names_a_key = ["key", "field", "table", "section"]
            .iter()
            .any(|word| before.ends_with(word));
        if names_a_key {
            out.extend(&chars[i..=close]);
        } else {
            out.push_str("`<value>`");
        }
        i = close + 1;
    }
    out
}

/// For a message that may report something else, such as a compile failure,
/// where quoted names must stay readable: only the text from the first TOML
/// parse error onward goes through [`without_config_values`]. A message with no
/// parse error in it is returned as it is.
pub fn without_parse_error_values(message: &str) -> String {
    match message.find(TOML_PARSE_ERROR) {
        Some(at) => format!(
            "{}{}",
            &message[..at],
            without_config_values(&message[at..])
        ),
        None => message.to_string(),
    }
}

/// The index of the quote that closes the one at `open`.
///
/// `serde` prints a string value in its `Debug` form, so a double quote inside
/// the value arrives as `\"` and does not close the span.
fn closing_quote(chars: &[char], open: usize) -> Option<usize> {
    let quote = chars[open];
    let mut k = open + 1;
    while k < chars.len() {
        if quote == '"' && chars[k] == '\\' {
            k += 2;
            continue;
        }
        if chars[k] == quote {
            return Some(k);
        }
        k += 1;
    }
    None
}

/// Drop the source lines a TOML parse error quotes.
///
/// `toml` renders `TOML parse error at line L, column C`, then a gutter line
/// (`  |`), the source line (`L | text`), a caret line (`  |   ^`) and the
/// reason. Only the source line quotes the file, but the whole snippet goes:
/// the header already gives the line and column.
fn without_toml_source_snippet(message: &str) -> String {
    let is_snippet = |line: &str| {
        let rest = line
            .trim_start()
            .trim_start_matches(|c: char| c.is_ascii_digit());
        rest.trim_start().starts_with('|')
    };
    message
        .lines()
        .filter(|line| !is_snippet(line))
        .collect::<Vec<_>>()
        .join("\n")
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A key path stays and a quoted value goes.
    #[test]
    fn config_values_are_dropped_and_key_paths_kept() {
        let cleaned = without_config_values(
            "invalid type: integer `99887766`, expected a string for key `adapter.default.token`\n\
             unknown variant `MARKERV`, expected one of `a`, `b`\n\
             unsupported pipeline type: 'MARKERT'\n\
             invalid type: string \"a\\\"MARKERQ\", expected a boolean\n\
             it doesn't change",
        );
        for value in ["99887766", "MARKERV", "MARKERT", "MARKERQ"] {
            assert!(!cleaned.contains(value), "{cleaned}");
        }
        assert!(cleaned.contains("`adapter.default.token`"), "{cleaned}");
        assert!(cleaned.contains("doesn't change"), "{cleaned}");
    }

    /// Names before a parse error stay; a message without one is untouched.
    #[test]
    fn only_the_parse_error_part_of_a_mixed_message_is_cleaned() {
        let cleaned = without_parse_error_values(
            "failed to parse frontmatter in './m.toml': TOML parse error at line 1, column 8\n  \
             |\n1 | name = \"MARKER\n  |        ^\ninvalid basic string",
        );
        assert!(cleaned.contains("'./m.toml'"), "{cleaned}");
        assert!(cleaned.contains("line 1, column 8"), "{cleaned}");
        assert!(!cleaned.contains("MARKER"), "{cleaned}");

        let other = "model 'orders' is missing target.schema";
        assert_eq!(without_parse_error_values(other), other);
    }
}
