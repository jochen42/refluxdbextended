//! Reject SQL queries that are nested too deeply, before they are parsed.

use datafusion::{
    error::{DataFusionError, Result},
    prelude::SessionContext,
    sql::sqlparser::{
        dialect::{Dialect, GenericDialect, dialect_from_str},
        tokenizer::{Token, Tokenizer},
    },
};
use iox_query_params::depth::{DepthEstimator, DepthToken};

/// An error if `sql` is nested too deeply to be planned without a stack
/// overflow. The parser itself limits only brackets, not chains of operators.
pub(super) fn check_sql_depth(sql: &str, ctx: &SessionContext) -> Result<()> {
    let dialect = ctx.copied_config().options().sql_parser.dialect;
    let dialect = dialect_from_str(dialect)
        .unwrap_or_else(|| Box::new(GenericDialect {}) as Box<dyn Dialect>);
    estimate(sql, dialect.as_ref()).map_or(Ok(()), |depth| {
        depth
            .check()
            .map_err(|e| DataFusionError::Plan(e.to_string()))
    })
}

/// `None` if `sql` has no valid tokens. The parser reports that.
fn estimate(sql: &str, dialect: &dyn Dialect) -> Option<DepthEstimator> {
    let mut depth = DepthEstimator::default();
    for token in Tokenizer::new(dialect, sql).tokenize().ok()? {
        depth.push(match &token {
            Token::Whitespace(_) | Token::EOF | Token::Period => continue,
            Token::LParen | Token::LBracket | Token::LBrace => DepthToken::Open,
            Token::RParen | Token::RBracket | Token::RBrace => DepthToken::Close,
            Token::Comma => DepthToken::Comma,
            Token::SemiColon => DepthToken::Semicolon,
            Token::Word(word) if word.quote_style.is_none() => DepthToken::Word(&word.value),
            Token::Word(_)
            | Token::Number(..)
            | Token::Char(_)
            | Token::Placeholder(_)
            | Token::SingleQuotedString(_)
            | Token::DoubleQuotedString(_)
            | Token::TripleSingleQuotedString(_)
            | Token::TripleDoubleQuotedString(_)
            | Token::DollarQuotedString(_)
            | Token::SingleQuotedByteStringLiteral(_)
            | Token::DoubleQuotedByteStringLiteral(_)
            | Token::TripleSingleQuotedByteStringLiteral(_)
            | Token::TripleDoubleQuotedByteStringLiteral(_)
            | Token::SingleQuotedRawStringLiteral(_)
            | Token::DoubleQuotedRawStringLiteral(_)
            | Token::TripleSingleQuotedRawStringLiteral(_)
            | Token::TripleDoubleQuotedRawStringLiteral(_)
            | Token::NationalStringLiteral(_)
            | Token::EscapedStringLiteral(_)
            | Token::UnicodeStringLiteral(_)
            | Token::HexStringLiteral(_) => DepthToken::Operand,
            _ => DepthToken::Operator,
        });
    }
    Some(depth)
}

#[cfg(test)]
mod tests {
    use super::*;
    use iox_query_params::depth::MAX_QUERY_DEPTH;

    fn depth(sql: &str) -> usize {
        estimate(sql, &GenericDialect {}).unwrap().finish()
    }

    fn chain(terms: usize, separator: &str, term: &str) -> String {
        vec![term; terms].join(separator)
    }

    #[test]
    fn chains_are_deep() {
        let n = MAX_QUERY_DEPTH + 1;
        let ctes = |n: usize| {
            let ctes = (1..n)
                .map(|i| format!("c{i} AS (SELECT a + 1 AS a FROM c{})", i - 1))
                .collect::<Vec<_>>();
            format!(
                "WITH c0 AS (SELECT a FROM t), {} SELECT a FROM c1",
                ctes.join(", ")
            )
        };
        for sql in [
            format!("SELECT {}", chain(n, " + ", "a")),
            format!("SELECT {}", chain(n, " || ", "'a'")),
            format!(
                "SELECT {}",
                chain(n, " + ", "CASE WHEN count(a) > 0 THEN 1 ELSE 0 END")
            ),
            format!("SELECT a FROM t WHERE {}", chain(n, " OR ", "a = 1")),
            format!(
                "SELECT a FROM t WHERE {}",
                chain(n, " OR ", "a BETWEEN 1 AND 2")
            ),
            format!("SELECT a FROM t WHERE {} (a = 1)", chain(n, " ", "NOT")),
            format!("SELECT a{}", chain(n, "", "::DOUBLE")),
            format!("SELECT a{}", chain(n, "", " IS NULL")),
            format!("SELECT a{}", chain(n, "", " IS DISTINCT FROM 1")),
            format!("SELECT a{}", chain(n, "", "[1]")),
            // names that look like keywords do not end a chain
            format!("SELECT {}", chain(n, " + ", "where")),
            chain(n, " UNION ALL ", "SELECT a FROM t"),
            format!("SELECT 1 FROM {}", chain(n, " JOIN ", "t")),
            format!("SELECT 1 FROM {}", chain(n + 1, ", ", "t")),
            ctes(n),
        ] {
            assert!(depth(&sql) > MAX_QUERY_DEPTH, "{} {:.80}", depth(&sql), sql);
        }
    }

    #[test]
    fn wide_queries_are_not_deep() {
        for (max, sql) in [
            (
                5,
                format!("SELECT {} FROM t", chain(5_000, ", ", "sum(a + 1) AS b")),
            ),
            (
                5,
                format!("SELECT a FROM t WHERE a IN ({})", chain(50_000, ", ", "1")),
            ),
            (
                6,
                format!("SELECT CASE {} END", chain(5_000, " ", "WHEN a = 1 THEN 2")),
            ),
            (
                5,
                format!("INSERT INTO t VALUES {}", chain(5_000, ", ", "(1, 2)")),
            ),
            (
                4,
                "SELECT 'a + b + ( + c', \"d + (e + f\" -- + + +\n /* + + */".to_string(),
            ),
        ] {
            assert!(depth(&sql) <= max, "{} {:.80}", depth(&sql), sql);
        }
    }

    /// The terms of a chain count once, however complex they are.
    #[test]
    fn a_chain_counts_its_operators() {
        for term in [
            "a = 1",
            "(a = 1 AND b > 2)",
            "a BETWEEN 1 AND 2",
            "a IN (1, 2)",
        ] {
            let depth = depth(&format!(
                "SELECT a FROM t WHERE {}",
                chain(1_000, " OR ", term)
            ));
            assert!((1_000..1_010).contains(&depth), "{depth} {term}");
        }
    }

    #[tokio::test]
    async fn a_deep_query_is_an_error_and_not_a_stack_overflow() {
        let ctx = crate::exec::IOxSessionContext::with_testing();
        let sql = format!("SELECT {}", chain(1_000_000, " + ", "1"));
        let error = ctx.sql_to_logical_plan(&sql).await.unwrap_err().to_string();
        assert!(error.contains("nested too deeply"), "{error}");
        ctx.sql_to_logical_plan("SELECT 1 + 1").await.unwrap();
    }
}
