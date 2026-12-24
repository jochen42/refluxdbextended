//! Limit for the nesting depth of a query.
//!
//! Parsing and planning walk a query recursively. A long chain such as
//! `a + b + c + …` is a tree with one level for each operator, and a tree that
//! is too deep overflows the stack of the thread. That ends the process, not
//! only the query. [`DepthEstimator`] finds the depth from the tokens of the
//! query, before a parser builds the tree.
//!
//! The estimate is an upper bound for chains and brackets, and it stays small
//! for wide queries: thousands of columns, values in an `IN` list or branches
//! of a `CASE` do not make a query deep.

/// Deepest query that is planned. The threads that plan queries have a stack of
/// [`QUERY_THREAD_STACK_SIZE`]. With it, no query shape that was measured
/// overflowed the stack at this depth.
pub const MAX_QUERY_DEPTH: usize = 2_000;

/// Stack size for the threads that parse and plan queries. The memory is only
/// reserved; the OS provides the pages that a thread really uses.
pub const QUERY_THREAD_STACK_SIZE: usize = 32 * 1024 * 1024;

/// The query is nested deeper than [`MAX_QUERY_DEPTH`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
#[error(
    "query is nested too deeply: depth {depth}, limit {MAX_QUERY_DEPTH}; \
     split long chains of operators, UNIONs or JOINs into several queries"
)]
pub struct QueryTooDeep {
    /// The estimated depth of the query.
    pub depth: usize,
}

/// A token of a query, reduced to what matters for its depth.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DepthToken<'a> {
    /// `(`, `[` or `{`
    Open,
    /// `)`, `]` or `}`
    Close,
    /// `,`
    Comma,
    /// `;`
    Semicolon,
    /// An operator that is written with symbols, such as `+` or `::`
    Operator,
    /// A word that is not quoted: a keyword or an identifier
    Word(&'a str),
    /// Any other token: literals and quoted identifiers
    Operand,
}

#[derive(Debug, Default)]
struct Level {
    /// Opened by `CASE`, not by a bracket.
    case: bool,
    /// Operators that bind weaker than comparisons: `AND`, `OR`, `NOT`.
    logic: usize,
    /// Other operators since the last one of `logic`, and the most of them.
    ops: usize,
    max_ops: usize,
    /// Deepest bracket in the current segment.
    child: usize,
    /// Deepest segment (list item or clause) of the current `SELECT`.
    max_segment: usize,
    /// Joins, and the total depth of the CTEs: a CTE can use the one before.
    joins: usize,
    /// Deepest `SELECT` of a chain of `UNION`s, and the length of the chain.
    max_branch: usize,
    set_ops: usize,
    in_from: bool,
    in_with: bool,
    /// The next `AND` belongs to a `BETWEEN`.
    between: bool,
}

impl Level {
    fn end_logic_operand(&mut self) {
        self.max_ops = self.max_ops.max(self.ops);
        self.ops = 0;
    }

    fn end_segment(&mut self) {
        self.end_logic_operand();
        let depth = self.logic + self.max_ops + self.child;
        if self.in_with {
            self.joins += depth;
        } else {
            self.max_segment = self.max_segment.max(depth);
        }
        (self.logic, self.max_ops, self.child) = (0, 0, 0);
        self.between = false;
    }

    fn end_branch(&mut self) {
        self.end_segment();
        self.max_branch = self.max_branch.max(self.max_segment + self.joins);
        (self.max_segment, self.joins) = (0, 0);
        (self.in_from, self.in_with) = (false, false);
    }

    fn depth(mut self) -> usize {
        self.end_branch();
        self.max_branch + self.set_ops + 1
    }
}

/// Finds the depth of a query from its tokens.
#[derive(Debug, Default)]
pub struct DepthEstimator {
    outer: Vec<Level>,
    level: Level,
    depth: usize,
    /// The last token wants an operand, so a keyword after it is a name.
    wants_operand: bool,
    after_distinct: bool,
    after_close: bool,
}

impl DepthEstimator {
    /// Add the next token of the query. Leave out white space and comments.
    pub fn push(&mut self, token: DepthToken<'_>) {
        let wants_operand = std::mem::take(&mut self.wants_operand);
        let after_distinct = std::mem::take(&mut self.after_distinct);
        let after_close = std::mem::take(&mut self.after_close);
        match token {
            DepthToken::Open => {
                // `a[1][2]` is a chain without an operator.
                if after_close {
                    self.level.ops += 1;
                }
                self.open(false);
            }
            DepthToken::Close => {
                self.after_close = true;
                // A CASE without END is a syntax error that the parser reports.
                while self.level.case {
                    self.close();
                }
                self.close();
            }
            DepthToken::Comma => {
                self.level.end_segment();
                if self.level.in_from {
                    self.level.joins += 1;
                }
            }
            DepthToken::Semicolon => self.end_statement(),
            DepthToken::Operator => {
                self.level.ops += 1;
                self.wants_operand = true;
            }
            DepthToken::Operand => {}
            DepthToken::Word(word) => self.word(word, wants_operand, after_distinct),
        }
    }

    fn word(&mut self, word: &str, wants_operand: bool, after_distinct: bool) {
        let is = |keywords: &[&str]| keywords.iter().any(|k| word.eq_ignore_ascii_case(k));

        if is(&["CASE"]) {
            self.open(true);
        } else if self.level.case && is(&["END"]) {
            self.close();
        } else if self.level.case && is(&["WHEN", "THEN", "ELSE"]) {
            self.level.end_segment();
        } else if is(&["NOT"]) {
            self.level.logic += 1;
            self.wants_operand = true;
        } else if wants_operand {
            // For example a column with the name of a keyword.
        } else if is(&["AND"]) && std::mem::take(&mut self.level.between) {
            self.wants_operand = true;
        } else if is(&["AND", "OR", "XOR"]) {
            self.level.end_logic_operand();
            self.level.logic += 1;
            self.wants_operand = true;
        } else if is(&["BETWEEN"]) {
            self.level.ops += 1;
            self.level.between = true;
            self.wants_operand = true;
        } else if is(&[
            "IS", "IN", "LIKE", "ILIKE", "SIMILAR", "RLIKE", "REGEXP", "MATCH", "AT", "COLLATE",
            "DIV", "OVERLAPS", "ISNULL", "NOTNULL",
        ]) {
            self.level.ops += 1;
        } else if is(&["UNION", "EXCEPT", "INTERSECT", "MINUS"]) {
            self.level.end_branch();
            self.level.set_ops += 1;
        } else if is(&["JOIN", "APPLY"]) {
            self.level.end_segment();
            self.level.joins += 1;
        } else if is(&["WITH"]) {
            self.level.end_segment();
            self.level.in_with = true;
        } else if is(&["FROM"]) && !after_distinct {
            self.level.end_segment();
            self.level.in_from = true;
        } else if is(&["SELECT", "WHERE", "GROUP", "HAVING", "ORDER"]) {
            self.level.end_segment();
            (self.level.in_from, self.level.in_with) = (false, false);
        } else if is(&["DISTINCT"]) {
            // `IS DISTINCT FROM` is an operator.
            self.after_distinct = true;
        }
    }

    fn open(&mut self, case: bool) {
        let level = Level {
            case,
            ..Default::default()
        };
        self.outer.push(std::mem::replace(&mut self.level, level));
    }

    fn close(&mut self) {
        // More closing than opening brackets: the parser reports it.
        let Some(outer) = self.outer.pop() else {
            self.level.case = false;
            return;
        };
        let depth = std::mem::replace(&mut self.level, outer).depth();
        self.level.child = self.level.child.max(depth);
    }

    fn end_statement(&mut self) {
        while !self.outer.is_empty() {
            self.close();
        }
        self.depth = self.depth.max(std::mem::take(&mut self.level).depth());
    }

    /// The depth of the deepest statement.
    pub fn finish(mut self) -> usize {
        self.end_statement();
        self.depth
    }

    /// An error if a statement is deeper than [`MAX_QUERY_DEPTH`].
    pub fn check(self) -> Result<(), QueryTooDeep> {
        match self.finish() {
            depth if depth > MAX_QUERY_DEPTH => Err(QueryTooDeep { depth }),
            _ => Ok(()),
        }
    }
}
