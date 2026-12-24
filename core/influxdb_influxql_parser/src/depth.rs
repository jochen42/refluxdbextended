//! Reject statements that are nested too deeply, before they are parsed.

use crate::common::ParseError;
use iox_query_params::depth::{DepthEstimator, DepthToken};

/// Keywords after which `/` starts a regular expression.
const BEFORE_REGEX: [&str; 5] = ["FROM", "SELECT", "BY", "AND", "OR"];

/// An error if a statement of `input` is nested too deeply.
pub(crate) fn check(input: &str) -> Result<(), ParseError> {
    estimate(input).check().map_err(|e| ParseError {
        message: e.to_string(),
        pos: 0,
        details: None,
    })
}

fn estimate(input: &str) -> DepthEstimator {
    let bytes = input.as_bytes();
    let mut depth = DepthEstimator::default();
    let mut at = 0;
    // True where the grammar wants an operand: there `/` is no division.
    let mut wants_operand = true;

    while let Some(&byte) = bytes.get(at) {
        let next = bytes.get(at + 1).copied();
        let start = at;
        at += 1;
        let token = match byte {
            b if b.is_ascii_whitespace() => continue,
            b'-' if next == Some(b'-') => {
                at = find(bytes, at, b"\n");
                continue;
            }
            b'/' if next == Some(b'*') => {
                at = find(bytes, at + 1, b"*/");
                continue;
            }
            b'\'' | b'"' => {
                at = end_of_quoted(bytes, at, byte);
                DepthToken::Operand
            }
            b'/' if wants_operand => {
                at = end_of_quoted(bytes, at, byte);
                DepthToken::Operand
            }
            b'(' => DepthToken::Open,
            b')' => DepthToken::Close,
            b',' => DepthToken::Comma,
            b';' => DepthToken::Semicolon,
            // Part of a name or a number
            b'.' => continue,
            b if is_word(b) => {
                while bytes.get(at).copied().is_some_and(is_word) {
                    at += 1;
                }
                // `is_word` takes every byte of a multi-byte character, so
                // these are character boundaries.
                keyword(&input[start..at])
            }
            _ => DepthToken::Operator,
        };
        wants_operand = match token {
            DepthToken::Close | DepthToken::Operand => false,
            DepthToken::Word(word) => BEFORE_REGEX.iter().any(|k| word.eq_ignore_ascii_case(k)),
            _ => true,
        };
        depth.push(token);
    }
    depth
}

/// Only the keywords that InfluxQL has. `CASE`, `UNION` and others are names.
fn keyword(word: &str) -> DepthToken<'_> {
    const KEYWORDS: [&str; 8] = [
        "SELECT", "FROM", "WHERE", "GROUP", "BY", "ORDER", "AND", "OR",
    ];
    if KEYWORDS.iter().any(|k| word.eq_ignore_ascii_case(k)) {
        DepthToken::Word(word)
    } else {
        DepthToken::Operand
    }
}

fn is_word(byte: u8) -> bool {
    byte.is_ascii_alphanumeric() || matches!(byte, b'_' | b'$') || !byte.is_ascii()
}

/// The position after the next `pattern`, or the end.
fn find(bytes: &[u8], from: usize, pattern: &[u8]) -> usize {
    bytes
        .get(from..)
        .unwrap_or_default()
        .windows(pattern.len())
        .position(|w| w == pattern)
        .map_or(bytes.len(), |p| from + p + pattern.len())
}

/// The position after the closing `quote`, or the end. `\` escapes one byte.
fn end_of_quoted(bytes: &[u8], mut at: usize, quote: u8) -> usize {
    while let Some(&byte) = bytes.get(at) {
        at += 1;
        match byte {
            b'\\' => at += 1,
            b if b == quote => break,
            _ => {}
        }
    }
    at.min(bytes.len())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::parse_statements;
    use iox_query_params::depth::MAX_QUERY_DEPTH;

    fn chain(terms: usize, separator: &str, term: &str) -> String {
        vec![term; terms].join(separator)
    }

    fn assert_too_deep(query: &str) {
        let error = parse_statements(query).unwrap_err().to_string();
        assert!(error.contains("nested too deeply"), "{error}");
    }

    #[test]
    fn deep_statements_are_rejected_without_a_stack_overflow() {
        let n = 1_000_000;
        assert_too_deep(&format!("SELECT {} FROM t", chain(n, " + ", "a")));
        assert_too_deep(&format!(
            "SELECT a FROM t WHERE {}",
            chain(n, " OR ", "a = 1")
        ));
        assert_too_deep(&format!(
            "SELECT {}a{} FROM t",
            "(".repeat(n),
            ")".repeat(n)
        ));
        assert_too_deep(&format!(
            "SELECT a FROM t; SELECT {} FROM t",
            chain(n, "*", "a")
        ));
    }

    #[test]
    fn a_chain_after_quotes_in_other_tokens_is_found() {
        let deep = chain(MAX_QUERY_DEPTH + 1, " OR ", "a = 1");
        for before in [
            "SELECT a FROM /it's/ WHERE ",
            "SELECT /it's/ FROM t WHERE ",
            "SELECT a FROM t WHERE b =~ /it's/ OR ",
            "SELECT a FROM t WHERE b = 'it\\'s' OR ",
            "SELECT a FROM t /* it's */ WHERE ",
            "SELECT a FROM t -- it's\n WHERE ",
            "SELECT a / 2 FROM t WHERE ",
        ] {
            assert_too_deep(&format!("{before}{deep}"));
        }
    }

    #[test]
    fn wide_statements_are_not_deep() {
        let wide = format!(
            "SELECT {} FROM t WHERE time > 1 AND {}",
            chain(5_000, ", ", "mean(a) / 2 + 1"),
            chain(500, " OR ", "(a = 1 AND b = 2)"),
        );
        assert!(estimate(&wide).finish() < 520);
        assert!(estimate("SELECT 'a + b + (c', \"x + (y\" FROM /a+(b)+/").finish() < 4);
        assert!(estimate("SELECT ä + 1 FROM \"tür\" WHERE 'offen").finish() < 5);
        parse_statements(&chain(3_000, ";", "SELECT a + 1 FROM t WHERE b = 2")).unwrap();
    }
}
