// Copyright 2024 RustFS Team
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

use std::{collections::VecDeque, fmt::Display};

use datafusion::sql::sqlparser::{
    dialect::Dialect,
    keywords::{Keyword, RESERVED_FOR_TABLE_ALIAS},
    parser::{Parser, ParserError},
    tokenizer::{Token, Tokenizer},
};
use rustfs_s3select_api::{
    QueryError,
    query::{
        ast::ExtStatement,
        parser::{Parser as RustFsParser, validate_compound_identifier_depth, validate_set_operator_budget},
    },
};

use super::dialect::BoundedRustFsDialect;

pub(crate) const MAX_SQL_EXPRESSION_BYTES: usize = 256 * 1024;

pub type Result<T, E = ParserError> = std::result::Result<T, E>;

// Use `Parser::expected` instead, if possible
macro_rules! parser_err {
    ($MSG:expr) => {
        Err(ParserError::ParserError($MSG.to_string()))
    };
}

#[derive(Default)]
pub struct DefaultParser {}

impl RustFsParser for DefaultParser {
    fn parse(&self, sql: &str) -> rustfs_s3select_api::QueryResult<VecDeque<ExtStatement>> {
        ExtParser::parse_sql(sql).map_err(QueryError::from)
    }
}

/// SQL Parser
pub struct ExtParser<'a> {
    parser: Parser<'a>,
}

impl<'a> ExtParser<'a> {
    /// Parse the specified tokens with dialect
    fn new_with_dialect(sql: &str, dialect: &'a dyn Dialect) -> Result<Self> {
        let mut tokenizer = Tokenizer::new(dialect, sql);
        // Bound token allocation before the full recursive SQL parser runs.
        if sql.len() > MAX_SQL_EXPRESSION_BYTES {
            return parser_err!("S3 Select expression exceeds 256 KiB");
        }
        let mut tokens = tokenizer.tokenize()?;
        validate_set_operator_budget(&tokens)?;
        validate_projection_width(&tokens)?;
        rewrite_source_object_wildcards(&mut tokens);
        Ok(ExtParser {
            // sqlparser 0.62 parses PartiQL dot chains recursively against its default
            // limit of 50; give it enough headroom to reach `MAX_SELECT_FIELD_ACCESS_DEPTH`
            // (64) while `validate_compound_identifier_depth` enforces the exact cap.
            parser: Parser::new(dialect)
                .with_tokens(tokens)
                .with_recursion_limit(rustfs_s3select_api::query::parser::MAX_SELECT_FIELD_ACCESS_DEPTH + 16),
        })
    }

    /// Parse a SQL statement and produce a set of statements
    pub fn parse_sql(sql: &str) -> Result<VecDeque<ExtStatement>> {
        let dialect = &BoundedRustFsDialect::default();
        ExtParser::parse_sql_with_dialect(sql, dialect)
    }

    /// Parse a SQL statement and produce a set of statements
    pub fn parse_sql_with_dialect(sql: &str, dialect: &dyn Dialect) -> Result<VecDeque<ExtStatement>> {
        let mut parser = ExtParser::new_with_dialect(sql, dialect)?;
        let mut stmts = VecDeque::new();
        let mut expecting_statement_delimiter = false;
        loop {
            // ignore empty statements (between successive statement delimiters)
            while parser.parser.consume_token(&Token::SemiColon) {
                expecting_statement_delimiter = false;
            }

            if parser.parser.peek_token() == Token::EOF {
                break;
            }
            if expecting_statement_delimiter {
                return parser.expected("end of statement", parser.parser.peek_token());
            }

            let statement = parser.parse_statement()?;
            stmts.push_back(statement);
            expecting_statement_delimiter = true;
        }

        // debug!("Parser sql: {}, stmts: {:#?}", sql, stmts);

        Ok(stmts)
    }

    /// Parse a new expression
    fn parse_statement(&mut self) -> Result<ExtStatement> {
        let statement = self.parser.parse_statement()?;
        validate_compound_identifier_depth(&statement)?;
        Ok(ExtStatement::SqlStatement(Box::new(statement)))
    }

    // Report unexpected token
    fn expected<T>(&self, expected: &str, found: impl Display) -> Result<T> {
        parser_err!(format!("Expected {}, found: {}", expected, found))
    }
}

fn validate_projection_width(tokens: &[Token]) -> Result<()> {
    let mut depth = 0usize;
    let mut projections: Vec<(usize, usize)> = Vec::new();
    for token in tokens {
        match token {
            Token::Word(word) if word.keyword == Keyword::SELECT => projections.push((depth, 1)),
            Token::Word(word)
                if word.keyword == Keyword::FROM && projections.last().is_some_and(|(level, _)| *level == depth) =>
            {
                projections.pop();
            }
            Token::LParen | Token::LBracket => depth += 1,
            Token::RParen | Token::RBracket => {
                depth = depth.saturating_sub(1);
                while projections.last().is_some_and(|(level, _)| *level > depth) {
                    projections.pop();
                }
            }
            Token::Comma => {
                if let Some((level, columns)) = projections.last_mut()
                    && *level == depth
                {
                    *columns += 1;
                    if *columns > rustfs_s3select_api::query::session::MAX_SELECT_COLUMNS {
                        return parser_err!("S3 Select projection exceeds 1024 columns");
                    }
                }
            }
            Token::SemiColon => projections.clear(),
            _ => {}
        }
    }
    Ok(())
}

fn rewrite_source_object_wildcards(tokens: &mut [Token]) {
    let mut paren_depth = 0usize;
    let mut in_from = false;
    let mut index = 0usize;

    while index < tokens.len() {
        match &tokens[index] {
            Token::Word(word) if paren_depth == 0 && word.keyword == Keyword::FROM => {
                in_from = true;
            }
            Token::Word(word) if in_from && paren_depth == 0 && ends_from_source(word.keyword) => {
                in_from = false;
            }
            Token::SemiColon if paren_depth == 0 => in_from = false,
            Token::LParen => paren_depth = paren_depth.saturating_add(1),
            Token::RParen => paren_depth = paren_depth.saturating_sub(1),
            Token::Period if in_from => {
                if let Some(next) = tokens[index + 1..]
                    .iter_mut()
                    .find(|token| !matches!(token, Token::Whitespace(_)))
                    && matches!(next, Token::Mul)
                {
                    *next = Token::make_word("*", None);
                }
            }
            _ => {}
        }
        index += 1;
    }
}

fn ends_from_source(keyword: Keyword) -> bool {
    RESERVED_FOR_TABLE_ALIAS.contains(&keyword) || matches!(keyword, Keyword::PREWHERE | Keyword::SETTINGS | Keyword::FORMAT)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::sql::dialect::RustFsDialect;
    use rustfs_s3select_api::query::{
        ast::ExtStatement,
        parser::{MAX_SELECT_OPERATORS, MAX_SELECT_SET_OPERATORS},
    };

    #[test]
    fn test_default_parser_creation() {
        let _parser = DefaultParser::default();

        // Test that parser can be created successfully
        assert!(std::mem::size_of::<DefaultParser>() == 0, "Parser should be zero-sized");
    }

    #[test]
    fn test_default_parser_simple_select() {
        let parser = DefaultParser::default();
        let sql = "SELECT * FROM S3Object";

        let result = parser.parse(sql);
        assert!(result.is_ok(), "Simple SELECT should parse successfully");

        let statements = result.unwrap();
        assert_eq!(statements.len(), 1, "Should have exactly one statement");

        // Just verify we get a SQL statement without diving into AST details
        match &statements[0] {
            ExtStatement::SqlStatement(_) => {
                // Successfully parsed as SQL statement
            }
        }
    }

    #[test]
    fn test_default_parser_select_with_columns() {
        let parser = DefaultParser::default();
        let sql = "SELECT id, name, age FROM S3Object";

        let result = parser.parse(sql);
        assert!(result.is_ok(), "SELECT with columns should parse successfully");

        let statements = result.unwrap();
        assert_eq!(statements.len(), 1, "Should have exactly one statement");

        match &statements[0] {
            ExtStatement::SqlStatement(_) => {
                // Successfully parsed as SQL statement
            }
        }
    }

    #[test]
    fn test_default_parser_select_with_where() {
        let parser = DefaultParser::default();
        let sql = "SELECT * FROM S3Object WHERE age > 25";

        let result = parser.parse(sql);
        assert!(result.is_ok(), "SELECT with WHERE should parse successfully");

        let statements = result.unwrap();
        assert_eq!(statements.len(), 1, "Should have exactly one statement");

        match &statements[0] {
            ExtStatement::SqlStatement(_) => {
                // Successfully parsed as SQL statement
            }
        }
    }

    #[test]
    fn parses_source_object_wildcard_without_rewriting_projection_wildcard() {
        let mut statements = ExtParser::parse_sql("SELECT e.* FROM S3Object[*].* AS e").expect("query should parse");
        let ExtStatement::SqlStatement(statement) = statements.pop_front().expect("one statement");

        assert_eq!(statement.to_string(), "SELECT e.* FROM S3Object[*].* AS e");
    }

    #[test]
    fn from_tokens_in_literals_and_comments_do_not_change_wildcard_scope() {
        let sql = "SELECT 'FROM x.*' AS marker /* FROM y.* */ FROM S3Object.*";
        let mut statements = ExtParser::parse_sql(sql).expect("query should parse");
        let ExtStatement::SqlStatement(statement) = statements.pop_front().expect("one statement");

        assert_eq!(statement.to_string(), "SELECT 'FROM x.*' AS marker FROM S3Object.*");
    }

    #[test]
    fn test_default_parser_multiple_statements() {
        let parser = DefaultParser::default();
        let sql = "SELECT * FROM S3Object; SELECT id FROM S3Object;";

        let result = parser.parse(sql);
        assert!(result.is_ok(), "Multiple statements should parse successfully");

        let statements = result.unwrap();
        assert_eq!(statements.len(), 2, "Should have exactly two statements");
    }

    #[test]
    fn test_default_parser_empty_statements() {
        let parser = DefaultParser::default();
        let sql = ";;; SELECT * FROM S3Object; ;;;";

        let result = parser.parse(sql);
        assert!(result.is_ok(), "Empty statements should be ignored");

        let statements = result.unwrap();
        assert_eq!(statements.len(), 1, "Should have exactly one non-empty statement");
    }

    #[test]
    fn test_default_parser_invalid_sql() {
        let parser = DefaultParser::default();
        let sql = "INVALID SQL SYNTAX";

        let result = parser.parse(sql);
        assert!(result.is_err(), "Invalid SQL should return error");
    }

    #[test]
    fn test_default_parser_empty_sql() {
        let parser = DefaultParser::default();
        let sql = "";

        let result = parser.parse(sql);
        assert!(result.is_ok(), "Empty SQL should parse successfully");

        let statements = result.unwrap();
        assert!(statements.is_empty(), "Should have no statements");
    }

    #[test]
    fn test_default_parser_whitespace_only() {
        let parser = DefaultParser::default();
        let sql = "   \n\t  ";

        let result = parser.parse(sql);
        assert!(result.is_ok(), "Whitespace-only SQL should parse successfully");

        let statements = result.unwrap();
        assert!(statements.is_empty(), "Should have no statements");
    }

    #[test]
    fn test_ext_parser_parse_sql() {
        let sql = "SELECT * FROM S3Object";

        let result = ExtParser::parse_sql(sql);
        assert!(result.is_ok(), "ExtParser::parse_sql should work");

        let statements = result.unwrap();
        assert_eq!(statements.len(), 1, "Should have exactly one statement");
    }

    #[test]
    fn test_ext_parser_parse_sql_bounds_operator_and_set_chains() {
        let plus_chain = |terms: usize| format!("SELECT {} FROM S3Object", vec!["1"; terms].join("+"));

        assert!(
            ExtParser::parse_sql(&plus_chain(MAX_SELECT_OPERATORS + 1)).is_ok(),
            "chain with exactly MAX_SELECT_OPERATORS operators must succeed"
        );
        assert_eq!(
            ExtParser::parse_sql(&plus_chain(MAX_SELECT_OPERATORS + 2)),
            Err(ParserError::RecursionLimitExceeded)
        );

        let or_chain = |terms: usize| format!("SELECT * FROM S3Object s WHERE {}", vec!["s.id='1'"; terms].join(" OR "));
        assert_eq!(
            ExtParser::parse_sql(&or_chain(MAX_SELECT_OPERATORS + 1)),
            Err(ParserError::RecursionLimitExceeded)
        );

        let is_null_chain = |ops: usize| format!("SELECT 1{} FROM S3Object", " IS NULL".repeat(ops));
        assert!(ExtParser::parse_sql(&is_null_chain(MAX_SELECT_OPERATORS)).is_ok());
        assert_eq!(
            ExtParser::parse_sql(&is_null_chain(MAX_SELECT_OPERATORS + 1)),
            Err(ParserError::RecursionLimitExceeded)
        );

        let union_chain = |unions: usize| vec!["SELECT 1"; unions + 1].join(" UNION ");
        assert!(ExtParser::parse_sql(&union_chain(MAX_SELECT_SET_OPERATORS)).is_ok());
        assert_eq!(
            ExtParser::parse_sql(&union_chain(MAX_SELECT_SET_OPERATORS + 1)),
            Err(ParserError::RecursionLimitExceeded)
        );

        // Long chains close to the 256 KiB expression limit, including trailing syntax
        // errors that trigger `Drop` on a partially built AST, must fail cleanly without
        // overflowing a release-profile 1 MiB worker stack.
        for sql in [
            plus_chain(120 * 1024),
            format!("SELECT {}+) FROM S3Object", vec!["1"; 120 * 1024].join("+")),
            or_chain(4096),
            is_null_chain(4096),
            union_chain(10_000),
            format!("SELECT {}1{} FROM S3Object", "(".repeat(96), ")".repeat(96)),
        ] {
            assert!(sql.len() <= MAX_SQL_EXPRESSION_BYTES, "test SQL must exercise parser, not byte cap");
            let result = std::thread::Builder::new()
                .stack_size(1024 * 1024)
                .spawn(move || ExtParser::parse_sql(&sql).map(|_| ()))
                .expect("spawn 1 MiB stack worker")
                .join()
                .expect("parser thread must not overflow stack");
            assert_eq!(result, Err(ParserError::RecursionLimitExceeded));
        }
    }

    #[test]
    fn test_ext_parser_parse_sql_with_dialect() {
        let sql = "SELECT * FROM S3Object";
        let dialect = &RustFsDialect;

        let result = ExtParser::parse_sql_with_dialect(sql, dialect);
        assert!(result.is_ok(), "ExtParser::parse_sql_with_dialect should work");

        let statements = result.unwrap();
        assert_eq!(statements.len(), 1, "Should have exactly one statement");
    }

    #[test]
    fn test_ext_parser_new_with_dialect() {
        let sql = "SELECT * FROM S3Object";
        let dialect = &RustFsDialect;

        let result = ExtParser::new_with_dialect(sql, dialect);
        assert!(result.is_ok(), "ExtParser::new_with_dialect should work");
    }

    #[test]
    fn test_ext_parser_complex_query() {
        let sql = "SELECT id, name, age FROM S3Object WHERE age > 25 AND department = 'IT' ORDER BY age DESC LIMIT 10";

        let result = ExtParser::parse_sql(sql);
        assert!(result.is_ok(), "Complex query should parse successfully");

        let statements = result.unwrap();
        assert_eq!(statements.len(), 1, "Should have exactly one statement");

        match &statements[0] {
            ExtStatement::SqlStatement(_) => {
                // Successfully parsed as SQL statement
            }
        }
    }

    #[test]
    fn test_ext_parser_aggregate_functions() {
        let sql = "SELECT COUNT(*), AVG(age), MAX(salary) FROM S3Object GROUP BY department";

        let result = ExtParser::parse_sql(sql);
        assert!(result.is_ok(), "Aggregate functions should parse successfully");

        let statements = result.unwrap();
        assert_eq!(statements.len(), 1, "Should have exactly one statement");

        match &statements[0] {
            ExtStatement::SqlStatement(_) => {
                // Successfully parsed as SQL statement
            }
        }
    }

    #[test]
    fn test_ext_parser_join_query() {
        let sql = "SELECT s1.id, s2.name FROM S3Object s1 JOIN S3Object s2 ON s1.id = s2.id";

        let result = ExtParser::parse_sql(sql);
        assert!(result.is_ok(), "JOIN query should parse successfully");

        let statements = result.unwrap();
        assert_eq!(statements.len(), 1, "Should have exactly one statement");
    }

    #[test]
    fn test_ext_parser_subquery() {
        let sql = "SELECT * FROM S3Object WHERE id IN (SELECT id FROM S3Object WHERE age > 30)";

        let result = ExtParser::parse_sql(sql);
        assert!(result.is_ok(), "Subquery should parse successfully");

        let statements = result.unwrap();
        assert_eq!(statements.len(), 1, "Should have exactly one statement");
    }

    #[test]
    fn test_ext_parser_case_insensitive() {
        let sql = "select * from s3object where age > 25";

        let result = ExtParser::parse_sql(sql);
        assert!(result.is_ok(), "Case insensitive SQL should parse successfully");

        let statements = result.unwrap();
        assert_eq!(statements.len(), 1, "Should have exactly one statement");
    }

    #[test]
    fn test_ext_parser_quoted_identifiers() {
        let sql = r#"SELECT "id", "name" FROM "S3Object" WHERE "age" > 25"#;

        let result = ExtParser::parse_sql(sql);
        assert!(result.is_ok(), "Quoted identifiers should parse successfully");

        let statements = result.unwrap();
        assert_eq!(statements.len(), 1, "Should have exactly one statement");
    }

    #[test]
    fn test_ext_parser_string_literals() {
        let sql = "SELECT * FROM S3Object WHERE name = 'John Doe' AND department = 'IT'";

        let result = ExtParser::parse_sql(sql);
        assert!(result.is_ok(), "String literals should parse successfully");

        let statements = result.unwrap();
        assert_eq!(statements.len(), 1, "Should have exactly one statement");
    }

    #[test]
    fn test_ext_parser_numeric_literals() {
        let sql = "SELECT * FROM S3Object WHERE age = 25 AND salary = 50000.50";

        let result = ExtParser::parse_sql(sql);
        assert!(result.is_ok(), "Numeric literals should parse successfully");

        let statements = result.unwrap();
        assert_eq!(statements.len(), 1, "Should have exactly one statement");
    }

    #[test]
    fn test_ext_parser_error_handling() {
        let invalid_sqls = vec![
            "SELECT FROM",                  // Missing column list
            "SELECT * FROM",                // Missing table name
            "SELECT * FROM S3Object WHERE", // Incomplete WHERE clause
            "SELECT * FROM S3Object GROUP", // Incomplete GROUP BY
            "SELECT * FROM S3Object ORDER", // Incomplete ORDER BY
        ];

        for sql in invalid_sqls {
            let result = ExtParser::parse_sql(sql);
            assert!(result.is_err(), "Invalid SQL '{sql}' should return error");
        }
    }

    #[test]
    fn test_ext_parser_memory_efficiency() {
        let sql = "SELECT * FROM S3Object";

        // Test that parser doesn't use excessive memory
        let result = ExtParser::parse_sql(sql);
        assert!(result.is_ok(), "Parser should work efficiently");

        let statements = result.unwrap();
        let memory_size = std::mem::size_of_val(&statements);
        assert!(memory_size < 10000, "Parsed statements should not use excessive memory");
    }

    #[test]
    fn bounded_projection_preflight_respects_quoted_commas_and_nested_expressions() {
        let projection = (0..1024)
            .map(|index| format!("COALESCE('a,b', 'c') AS c{index}"))
            .collect::<Vec<_>>()
            .join(",");
        assert!(ExtParser::parse_sql(&format!("SELECT {projection} FROM S3Object")).is_ok());
        let error = ExtParser::parse_sql(&format!("SELECT {projection}, 1 FROM S3Object")).expect_err("column limit");
        assert!(error.to_string().contains("1024 columns"));
        let nested = format!("SELECT (SELECT 1), {projection} FROM S3Object");
        assert!(
            ExtParser::parse_sql(&nested)
                .expect_err("nested SELECT cannot reset outer width")
                .to_string()
                .contains("1024 columns")
        );
        let long_literal = "x".repeat(256 * 1024);
        assert!(
            ExtParser::parse_sql(&format!("SELECT '{long_literal}' FROM S3Object"))
                .expect_err("byte limit")
                .to_string()
                .contains("256 KiB")
        );
    }

    #[test]
    fn test_ext_parser_large_query() {
        // Test with a reasonably large query
        let mut sql = String::from("SELECT ");
        for i in 0..100 {
            if i > 0 {
                sql.push_str(", ");
            }
            sql.push_str(&format!("col{i}"));
        }
        sql.push_str(" FROM S3Object WHERE ");
        for i in 0..50 {
            if i > 0 {
                sql.push_str(" AND ");
            }
            sql.push_str(&format!("col{i} > {i}"));
        }

        let result = ExtParser::parse_sql(&sql);
        assert!(result.is_ok(), "Large query should parse successfully");

        let statements = result.unwrap();
        assert_eq!(statements.len(), 1, "Should have exactly one statement");
    }

    #[test]
    fn test_parser_err_macro() {
        let error: Result<()> = parser_err!("Test error message");
        assert!(error.is_err(), "parser_err! macro should create error");

        match error {
            Err(ParserError::ParserError(msg)) => {
                assert_eq!(msg, "Test error message", "Error message should match");
            }
            _ => panic!("Expected ParserError::ParserError"),
        }
    }

    #[test]
    fn test_ext_parser_expected_method() {
        let sql = "SELECT * FROM S3Object";
        let dialect = &RustFsDialect;
        let parser = ExtParser::new_with_dialect(sql, dialect).unwrap();

        let result: Result<()> = parser.expected("test token", "found token");
        assert!(result.is_err(), "expected method should return error");

        match result {
            Err(ParserError::ParserError(msg)) => {
                assert!(msg.contains("Expected test token"), "Error should contain expected message");
                assert!(msg.contains("found: found token"), "Error should contain found message");
            }
            _ => panic!("Expected ParserError::ParserError"),
        }
    }
}
