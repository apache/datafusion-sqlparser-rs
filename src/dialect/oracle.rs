// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.  See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership.  The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License.  You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied.  See the License for the
// specific language governing permissions and limitations
// under the License.

use log::debug;

use crate::{
    parser::{Parser, ParserError},
    tokenizer::Token,
};

use super::{
    keywords::{Keyword, RESERVED_FOR_TABLE_ALIAS, RESERVED_FOR_TABLE_FACTOR},
    Dialect, Precedence,
};

const RESERVED_KEYWORDS_FOR_SELECT_ITEM_OPERATOR: [Keyword; 1] = [Keyword::CONNECT_BY_ROOT];

/// A [`Dialect`] for [Oracle Databases](https://docs.oracle.com/en/database/oracle/oracle-database/21/sqlrf/index.html)
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub struct OracleDialect;

impl Dialect for OracleDialect {
    // ~ appears not to be called anywhere
    fn identifier_quote_style(&self, _identifier: &str) -> Option<char> {
        Some('"')
    }

    fn is_delimited_identifier_start(&self, ch: char) -> bool {
        ch == '"'
    }

    fn is_identifier_start(&self, ch: char) -> bool {
        ch.is_alphabetic()
    }

    fn is_identifier_part(&self, ch: char) -> bool {
        ch.is_alphanumeric() || ch == '_' || ch == '$' || ch == '#' || ch == '@'
    }

    /// `F` for `BINARY_FLOAT` and `D` for `BINARY_DOUBLE`, after any number, in
    /// any case.
    ///
    /// See <https://docs.oracle.com/en/database/oracle/oracle-database/23/sqlrf/Literals.html>
    fn is_numeric_literal_suffix(&self, _number: &str, suffix: &str) -> bool {
        matches!(suffix.as_bytes(), [b'F' | b'f' | b'D' | b'd'])
    }

    /// LIMIT is not a reserved word in Oracle SQL.
    /// See <https://docs.oracle.com/en/database/oracle/oracle-database/19/sqlrf/Oracle-SQL-Reserved-Words.html>
    fn is_table_factor(&self, kw: &Keyword, _parser: &mut Parser) -> bool {
        kw == &Keyword::LIMIT || !RESERVED_FOR_TABLE_FACTOR.contains(kw)
    }

    /// SAMPLE is not a reserved word in Oracle SQL; it starts a sample clause
    /// only when followed by `BLOCK` or `(`, and is a table alias otherwise.
    /// See <https://docs.oracle.com/en/database/oracle/oracle-database/19/sqlrf/SELECT.html>
    fn is_table_alias(&self, kw: &Keyword, parser: &mut Parser) -> bool {
        match kw {
            Keyword::SAMPLE => {
                !parser.peek_keyword(Keyword::BLOCK)
                    && parser.peek_token_ref().token != Token::LParen
            }
            _ => !RESERVED_FOR_TABLE_ALIAS.contains(kw),
        }
    }

    fn supports_outer_join_operator(&self) -> bool {
        true
    }

    /// See <https://docs.oracle.com/en/database/oracle/oracle-database/19/sqlrf/Comparison-Conditions.html>
    fn supports_caret_not_equal(&self) -> bool {
        true
    }

    fn supports_connect_by(&self) -> bool {
        true
    }

    /// See <https://docs.oracle.com/en/database/oracle/oracle-database/19/sqlrf/SELECT.html>
    fn supports_order_siblings_by(&self) -> bool {
        true
    }

    fn supports_execute_immediate(&self) -> bool {
        true
    }

    fn supports_match_recognize(&self) -> bool {
        true
    }

    /// See <https://docs.oracle.com/en/database/oracle/oracle-database/19/sqlrf/Pattern-matching-Conditions.html>
    fn supports_like_character_variants(&self) -> bool {
        true
    }

    fn supports_window_function_null_treatment_arg(&self) -> bool {
        true
    }

    /// See <https://docs.oracle.com/en/database/oracle/oracle-database/19/sqlrf/FIRST.html>
    fn supports_aggregate_keep_clause(&self) -> bool {
        true
    }

    /// See <https://docs.oracle.com/en/database/oracle/oracle-database/19/sqlrf/Aggregate-Functions.html>
    fn supports_unique_in_function_args(&self) -> bool {
        true
    }

    fn supports_boolean_literals(&self) -> bool {
        false
    }

    fn supports_comment_on(&self) -> bool {
        true
    }

    fn supports_create_table_select(&self) -> bool {
        true
    }

    fn supports_set_stmt_without_operator(&self) -> bool {
        true
    }

    /// See <https://docs.oracle.com/en/database/oracle/oracle-database/19/sqlrf/SELECT.html>
    fn supports_select_unique(&self) -> bool {
        true
    }

    fn get_next_precedence(&self, parser: &Parser) -> Option<Result<u8, ParserError>> {
        let t = parser.peek_token_ref();
        debug!("get_next_precedence() {t:?}");

        match &t.token {
            Token::StringConcat => Some(Ok(self.prec_value(Precedence::PlusMinus))),
            _ => None,
        }
    }

    fn supports_group_by_expr(&self) -> bool {
        true
    }

    /// See <https://docs.oracle.com/en/database/oracle/oracle-database/19/sqlrf/SELECT.html>
    fn supports_having_before_group_by(&self) -> bool {
        true
    }

    fn get_reserved_keywords_for_select_item_operator(&self) -> &[Keyword] {
        &RESERVED_KEYWORDS_FOR_SELECT_ITEM_OPERATOR
    }

    fn supports_quote_delimited_string(&self) -> bool {
        true
    }

    fn supports_comment_optimizer_hint(&self) -> bool {
        true
    }

    fn supports_insert_table_alias(&self) -> bool {
        true
    }

    /// See <https://docs.oracle.com/en/database/oracle/oracle-database/21/sqlrf/INSERT.html#GUID-903F8043-0254-4EE9-ACC1-CB8AC0AF3423__I2126242>
    fn supports_insert_table_query(&self) -> bool {
        true
    }

    /// See <https://docs.oracle.com/en/database/oracle/oracle-database/19/sqlrf/SELECT.html>
    fn supports_table_sample_before_alias(&self) -> bool {
        true
    }

    /// See <https://docs.oracle.com/en/database/oracle/oracle-database/19/sqlrf/SELECT.html>
    fn supports_for_update_wait(&self) -> bool {
        true
    }
}
