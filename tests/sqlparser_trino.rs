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

#![warn(clippy::all)]
//! Test SQL syntax specific to Trino.

use sqlparser::ast::*;
use sqlparser::dialect::TrinoDialect;
use sqlparser::parser::ParserError;
use test_utils::*;

#[macro_use]
mod test_utils;

fn trino() -> TestedDialects {
    TestedDialects::new(vec![Box::new(TrinoDialect {})])
}

// --------------------------------
// Identifiers
// --------------------------------

#[test]
fn double_quoted_identifiers() {
    let select = trino().verified_only_select(r#"SELECT "order_id" FROM iceberg."demo"."orders""#);
    match &select.projection[0] {
        SelectItem::UnnamedExpr(Expr::Identifier(ident)) => {
            assert_eq!(ident.value, "order_id");
            assert_eq!(ident.quote_style, Some('"'));
        }
        other => panic!("expected a quoted identifier, got {other:?}"),
    }
}

#[test]
fn backquoted_identifiers_are_rejected() {
    let err = trino()
        .parse_sql_statements("SELECT * FROM `demo`.`orders`")
        .unwrap_err();
    assert!(matches!(
        err,
        ParserError::ParserError(_) | ParserError::TokenizerError(_)
    ));
}

#[test]
fn hidden_columns_are_quoted_identifiers() {
    trino().verified_stmt(r#"SELECT "$path" FROM iceberg.demo.orders"#);
}

// --------------------------------
// Aggregates, grouping and lambdas
// --------------------------------

#[test]
fn filter_during_aggregation() {
    trino().verified_stmt("SELECT count(*) FILTER (WHERE status = 'DELIVERED') FROM orders");
}

#[test]
fn approx_percentile_and_array_agg_with_order() {
    trino().verified_stmt("SELECT approx_percentile(total, 0.5) FROM orders");
    trino().verified_stmt("SELECT array_agg(status ORDER BY status) FROM orders");
}

#[test]
fn grouping_sets_cube_rollup() {
    trino().verified_stmt(
        "SELECT status, region, count(*) FROM orders GROUP BY GROUPING SETS ((status), (region), ())",
    );
    trino().verified_stmt("SELECT status, count(*) FROM orders GROUP BY ROLLUP (status)");
    trino().verified_stmt("SELECT status, count(*) FROM orders GROUP BY CUBE (status, region)");
}

#[test]
fn lambda_functions() {
    trino().verified_stmt("SELECT filter(ARRAY[1, 2, 3], x -> x > 1)");
    trino().verified_stmt("SELECT transform(ARRAY[1, 2], x -> x * 2)");
    trino().verified_stmt("SELECT reduce(ARRAY[1, 2, 3], 0, (s, x) -> s + x, s -> s)");
}

// --------------------------------
// Relations
// --------------------------------

#[test]
fn unnest_with_ordinality() {
    trino().verified_stmt("SELECT t.x, t.i FROM UNNEST(ARRAY[10, 20]) WITH ORDINALITY AS t (x, i)");
}

#[test]
fn cross_join_unnest() {
    trino().verified_stmt("SELECT o.id, e FROM orders AS o CROSS JOIN UNNEST(o.items) AS t (e)");
}

#[test]
fn values_with_column_aliases() {
    trino().verified_stmt("SELECT * FROM (VALUES (1, 'a'), (2, 'b')) AS t (id, name)");
}

#[test]
fn tablesample() {
    trino().verified_stmt("SELECT count(*) FROM orders TABLESAMPLE BERNOULLI (50)");
    trino().verified_stmt("SELECT count(*) FROM orders AS o TABLESAMPLE SYSTEM (10)");
}

#[test]
fn table_functions_with_named_arguments() {
    trino().verified_stmt("SELECT * FROM TABLE(sequence(start => 1, stop => 10))");
}

// --------------------------------
// Expressions and literals
// --------------------------------

#[test]
fn typed_literals() {
    trino().verified_stmt("SELECT DATE '2026-01-01'");
    trino().verified_stmt("SELECT TIMESTAMP '2026-01-01 00:00:00 UTC'");
    trino().verified_stmt("SELECT DECIMAL '1.5'");
}

#[test]
fn interval_literal() {
    trino().verified_stmt(
        "SELECT count(*) FROM orders WHERE order_date > current_date - INTERVAL '365' DAY",
    );
}

#[test]
fn cast_and_try_cast() {
    trino().verified_stmt("SELECT CAST(order_id AS VARCHAR) FROM orders");
    trino().verified_stmt("SELECT TRY_CAST(order_id AS VARCHAR) FROM orders");
}

#[test]
fn at_time_zone() {
    trino().verified_stmt("SELECT created_at AT TIME ZONE 'UTC' FROM orders");
}

#[test]
fn is_distinct_from() {
    trino().verified_stmt("SELECT count(*) FROM orders WHERE status IS DISTINCT FROM 'x'");
}

#[test]
fn json_path_functions() {
    trino().verified_stmt(r#"SELECT JSON_VALUE('{"a":1}', 'lax $.a')"#);
    trino().verified_stmt(r#"SELECT JSON_QUERY('{"a":[1,2]}', 'lax $.a')"#);
}

#[test]
fn listagg_within_group() {
    trino().verified_stmt("SELECT LISTAGG(status, ',') WITHIN GROUP (ORDER BY status) FROM orders");
}

#[test]
fn map_subscript() {
    trino().verified_stmt("SELECT MAP(ARRAY['k'], ARRAY['v'])['k']");
}

#[test]
fn like_with_escape() {
    trino().verified_stmt(r"SELECT count(*) FROM orders WHERE status LIKE 'a\_%' ESCAPE '\'");
}

// --------------------------------
// Query shape
// --------------------------------

#[test]
fn fetch_first_rows_only() {
    trino().verified_stmt("SELECT order_id FROM orders ORDER BY order_id FETCH FIRST 2 ROWS ONLY");
}

#[test]
fn with_cte() {
    trino().verified_stmt(
        "WITH x AS (SELECT status FROM orders) SELECT status, count(*) FROM x GROUP BY status",
    );
}

#[test]
fn match_recognize() {
    trino().verified_stmt(
        "SELECT * FROM orders MATCH_RECOGNIZE(PARTITION BY customer_id ORDER BY order_date MEASURES A.order_date AS start_date ONE ROW PER MATCH PATTERN (A B+) DEFINE B AS B.total > PREV(B.total))",
    );
}

// --------------------------------
// Statements around queries
// --------------------------------

#[test]
fn explain_with_options() {
    trino().verified_stmt("EXPLAIN (TYPE IO, FORMAT JSON) SELECT * FROM orders");
    trino().verified_stmt("EXPLAIN (TYPE VALIDATE) SELECT * FROM orders");
}

#[test]
fn show_and_describe() {
    trino().verified_stmt("SHOW SCHEMAS FROM iceberg");
    trino().verified_stmt("SHOW TABLES FROM demo");
    trino().verified_stmt("SHOW COLUMNS FROM demo.orders");
    trino().verified_stmt("DESCRIBE demo.orders");
}

#[test]
fn comment_on() {
    trino().verified_stmt("COMMENT ON TABLE demo.orders IS 'orders'");
    trino().verified_stmt("COMMENT ON COLUMN demo.orders.status IS 'lifecycle'");
}

#[test]
fn execute_immediate() {
    // Must not read `IMMEDIATE` as a prepared statement's name and the SQL
    // string as its parameter: a caller would never see the query inside.
    match trino().verified_stmt("EXECUTE IMMEDIATE 'SELECT ssn FROM customers'") {
        Statement::Execute {
            name,
            immediate,
            parameters,
            ..
        } => {
            assert_eq!(name, None);
            assert!(immediate);
            assert_eq!(
                parameters,
                vec![Expr::value(single_quoted_string(
                    "SELECT ssn FROM customers"
                ))]
            );
        }
        other => panic!("expected EXECUTE, got {other:?}"),
    }
    trino().verified_stmt("EXECUTE IMMEDIATE 'SELECT ?' USING 1");
    // A prepared statement by name still works.
    trino().verified_stmt("EXECUTE stmt USING 1");
}

#[test]
fn array_type_with_parentheses() {
    let select = trino().verified_only_select_with_canonical(
        "SELECT CAST(x AS ARRAY(VARCHAR)) FROM orders",
        "SELECT CAST(x AS Array(VARCHAR)) FROM orders",
    );
    match expr_from_projection(only(&select.projection)) {
        Expr::Cast { data_type, .. } => assert_eq!(
            *data_type,
            DataType::Array(ArrayElemTypeDef::Parenthesis(Box::new(DataType::Varchar(
                None
            ))))
        ),
        other => panic!("expected CAST, got {other:?}"),
    }
    trino().one_statement_parses_to(
        "SELECT CAST(x AS ARRAY(ARRAY(INTEGER))) FROM orders",
        "SELECT CAST(x AS Array(Array(INTEGER))) FROM orders",
    );
    trino().one_statement_parses_to(
        "CREATE TABLE t (tags ARRAY(VARCHAR))",
        "CREATE TABLE t (tags Array(VARCHAR))",
    );
}

#[test]
fn unicode_string_literal() {
    // Must not be read as `U & '\0041'`, a bitwise AND.
    let select = trino().verified_only_select_with_canonical("SELECT U&'\\0041'", "SELECT U&'A'");
    assert_eq!(
        expr_from_projection(only(&select.projection)),
        &Expr::value(Value::UnicodeStringLiteral("A".to_string()))
    );
    trino().verified_stmt("SELECT U&'Hello winter \\2603 !'");
}

#[test]
fn numeric_literal_underscores() {
    // Must not be read as `SELECT 1 AS _000_000`.
    let canonical = if cfg!(feature = "bigdecimal") {
        "SELECT 1000000"
    } else {
        "SELECT 1_000_000"
    };
    let select = trino().verified_only_select_with_canonical("SELECT 1_000_000", canonical);
    assert!(
        matches!(
            only(&select.projection),
            SelectItem::UnnamedExpr(Expr::Value(ValueWithSpan {
                value: Value::Number(..),
                ..
            }))
        ),
        "expected one unaliased number, got {:?}",
        select.projection
    );
}

#[test]
fn non_decimal_integer_literals() {
    // Must not be read as the binary string `X'1F'`, or `0b101` as `0 AS b101`.
    // The text is kept as written; with `bigdecimal` the value is decimal.
    for (sql, value) in [
        ("SELECT 0x1F", "31"),
        ("SELECT 0X1f", "31"),
        ("SELECT 0x_1_F", "31"),
        ("SELECT 0o17", "15"),
        ("SELECT 0b101", "5"),
        ("SELECT 0x7FFFFFFFFFFFFFFF", "9223372036854775807"),
    ] {
        let canonical = if cfg!(feature = "bigdecimal") {
            format!("SELECT {value}")
        } else {
            sql.to_string()
        };
        let select = trino().verified_only_select_with_canonical(sql, &canonical);
        assert!(
            matches!(
                only(&select.projection),
                SelectItem::UnnamedExpr(Expr::Value(ValueWithSpan {
                    value: Value::Number(..),
                    ..
                }))
            ),
            "{sql}: expected one unaliased number, got {:?}",
            select.projection
        );
    }

    // Where only an integer may stand (a type parameter is a `u64`), the
    // value is read, so it is printed in decimal.
    let select = trino().verified_only_select_with_canonical(
        "SELECT CAST(x AS VARCHAR(0x10)) FROM orders",
        "SELECT CAST(x AS VARCHAR(16)) FROM orders",
    );
    match expr_from_projection(only(&select.projection)) {
        Expr::Cast { data_type, .. } => assert_eq!(
            *data_type,
            DataType::Varchar(Some(CharacterLength::IntegerLength {
                length: 16,
                unit: None
            }))
        ),
        other => panic!("expected CAST, got {other:?}"),
    }
    trino().one_statement_parses_to(
        "SELECT CAST(x AS DECIMAL(0x5, 0b10)) FROM orders",
        "SELECT CAST(x AS DECIMAL(5,2)) FROM orders",
    );
}

#[test]
fn joins_nest_to_the_right() {
    // The right side of a join is itself a relation: the inner `ON` belongs
    // to `b JOIN c`, the outer one to `a JOIN (...)`.
    let select = trino().verified_only_select_with_canonical(
        "SELECT * FROM a JOIN b JOIN c ON c.k = b.k ON b.k = a.k",
        "SELECT * FROM a JOIN (b JOIN c ON c.k = b.k) ON b.k = a.k",
    );
    let from = only(&select.from);
    assert_eq!(from.relation, table("a"));
    let outer = only(&from.joins);
    match &outer.relation {
        TableFactor::NestedJoin {
            table_with_joins, ..
        } => {
            assert_eq!(table_with_joins.relation, table("b"));
            assert_eq!(only(&table_with_joins.joins).relation, table("c"));
        }
        other => panic!("expected a nested join, got {other:?}"),
    }
    // Joins that each have their own criteria still chain to the left.
    trino().verified_stmt("SELECT * FROM a JOIN b ON b.k = a.k JOIN c ON c.k = b.k");
    trino().verified_stmt("SELECT * FROM a CROSS JOIN b JOIN c ON c.k = a.k");
}

// --------------------------------
// Agreement with Trino
// --------------------------------
//
// Every statement below was given to Trino 483 as `EXPLAIN (TYPE VALIDATE) …`
// on 2026-10-07. A `SYNTAX_ERROR` answer is a reject; any other answer (a
// plan, or a semantic error such as a missing table) means Trino parsed it.
// The dialect must agree on each. Entries for `EXECUTE IMMEDIATE`, `ARRAY(T)`,
// `U&'...'`, numeric underscores, right-nested joins and `0x` / `0o` / `0b`
// integers were checked the same way against Trino 483 on 2026-12-20.

const TRINO_PARSES: &[&str] = &[
    r#"SELECT * FROM orders MATCH_RECOGNIZE(PATTERN (A) DEFINE A AS true) AS m"#,
    r#"SELECT "order_id" FROM iceberg."demo"."orders""#,
    r#"SELECT "$path" FROM iceberg.demo.orders"#,
    r#"SELECT count(*) FILTER (WHERE status = 'DELIVERED') FROM orders"#,
    r#"SELECT approx_percentile(total, 0.5) FROM orders"#,
    r#"SELECT array_agg(status ORDER BY status) FROM orders"#,
    r#"SELECT status, region, count(*) FROM orders GROUP BY GROUPING SETS ((status), (region), ())"#,
    r#"SELECT status, count(*) FROM orders GROUP BY ROLLUP (status)"#,
    r#"SELECT status, count(*) FROM orders GROUP BY CUBE (status, region)"#,
    r#"SELECT filter(ARRAY[1, 2, 3], x -> x > 1)"#,
    r#"SELECT transform(ARRAY[1, 2], x -> x * 2)"#,
    r#"SELECT reduce(ARRAY[1, 2, 3], 0, (s, x) -> s + x, s -> s)"#,
    r#"SELECT t.x, t.i FROM UNNEST(ARRAY[10, 20]) WITH ORDINALITY AS t (x, i)"#,
    r#"SELECT o.id, e FROM orders AS o CROSS JOIN UNNEST(o.items) AS t (e)"#,
    r#"SELECT * FROM (VALUES (1, 'a'), (2, 'b')) AS t (id, name)"#,
    r#"SELECT count(*) FROM orders TABLESAMPLE BERNOULLI (50)"#,
    r#"SELECT count(*) FROM orders AS o TABLESAMPLE SYSTEM (10)"#,
    r#"SELECT * FROM TABLE(sequence(start => 1, stop => 10))"#,
    r#"SELECT DATE '2026-01-01'"#,
    r#"SELECT TIMESTAMP '2026-01-01 00:00:00 UTC'"#,
    r#"SELECT DECIMAL '1.5'"#,
    r#"SELECT count(*) FROM orders WHERE order_date > current_date - INTERVAL '365' DAY"#,
    r#"SELECT CAST(order_id AS VARCHAR) FROM orders"#,
    r#"SELECT TRY_CAST(order_id AS VARCHAR) FROM orders"#,
    r#"SELECT created_at AT TIME ZONE 'UTC' FROM orders"#,
    r#"SELECT count(*) FROM orders WHERE status IS DISTINCT FROM 'x'"#,
    r#"SELECT JSON_VALUE('{"a":1}', 'lax $.a')"#,
    r#"SELECT JSON_QUERY('{"a":[1,2]}', 'lax $.a')"#,
    r#"SELECT LISTAGG(status, ',') WITHIN GROUP (ORDER BY status) FROM orders"#,
    r#"SELECT MAP(ARRAY['k'], ARRAY['v'])['k']"#,
    r#"SELECT order_id FROM orders ORDER BY order_id FETCH FIRST 2 ROWS ONLY"#,
    r#"WITH x AS (SELECT status FROM orders) SELECT status, count(*) FROM x GROUP BY status"#,
    r#"SELECT * FROM orders MATCH_RECOGNIZE(PARTITION BY customer_id ORDER BY order_date MEASURES A.order_date AS start_date ONE ROW PER MATCH PATTERN (A B+) DEFINE B AS B.total > PREV(B.total))"#,
    r#"EXPLAIN (TYPE IO, FORMAT JSON) SELECT * FROM orders"#,
    r#"SHOW SCHEMAS FROM iceberg"#,
    r#"SHOW TABLES FROM demo"#,
    r#"SHOW COLUMNS FROM demo.orders"#,
    r#"DESCRIBE demo.orders"#,
    r#"COMMENT ON TABLE demo.orders IS 'orders'"#,
    r#"COMMENT ON COLUMN demo.orders.status IS 'lifecycle'"#,
    r#"SELECT status, count(*) FROM orders GROUP BY ALL"#,
    r#"SELECT transform(items, x -> x + 1) FROM orders"#,
    r#"SELECT transform(items, x => x + 1) FROM orders"#,
    r#"EXPLAIN ANALYZE SELECT * FROM orders"#,
    r#"SELECT json_extract(payload, path => '$.a') FROM orders"#,
    r#"SELECT json_extract(payload => '$.a') FROM orders"#,
    r#"SELECT substr(name, 1, 3) FROM orders"#,
    r#"COMMENT ON TABLE orders IS 'customer orders'"#,
    r#"COMMENT ON COLUMN orders.status IS 'state'"#,
    r#"COMMENT ON VIEW v IS 'x'"#,
    r#"SHOW TABLES IN demo LIKE 'ord%'"#,
    r#"SHOW TABLES FROM demo LIKE 'ord%'"#,
    r#"SELECT * FROM orders OFFSET 5 LIMIT 10"#,
    r#"SELECT 'a' || 'b'"#,
    r#"SELECT "a" FROM orders"#,
    r#"SELECT CAST(x AS INT64) FROM orders"#,
    r#"DELETE FROM orders WHERE 1 = 1"#,
    r#"INSERT INTO orders VALUES (1, 2)"#,
    r#"MERGE INTO orders t USING updates u ON t.id = u.id WHEN MATCHED THEN UPDATE SET status = u.status"#,
    r#"SELECT * FROM orders QUALIFY"#,
    r#"SELECT * FROM orders LATERAL"#,
    r#"SELECT * FROM orders TOP"#,
    r#"SELECT * FROM orders VIEW"#,
    r#"SELECT * FROM orders PIVOT"#,
    r#"SELECT * FROM orders SETTINGS"#,
    r#"SELECT * FROM orders FORMAT"#,
    r#"SELECT * FROM orders SAMPLE"#,
    r#"SELECT * FROM orders OPEN"#,
    r#"SELECT 1 EXCLUDE FROM orders"#,
    r#"SELECT 1 TOP FROM orders"#,
    r#"SELECT 1 VIEW FROM orders"#,
    r#"SELECT 1 RETURNING FROM orders"#,
    r#"EXECUTE IMMEDIATE 'SELECT 1'"#,
    r#"EXECUTE IMMEDIATE 'SELECT ?' USING 1"#,
    r#"EXECUTE stmt USING 1"#,
    r#"SELECT CAST(x AS ARRAY(VARCHAR)) FROM orders"#,
    r#"SELECT CAST(x AS ARRAY(ARRAY(INTEGER))) FROM orders"#,
    r#"CREATE TABLE t (tags ARRAY(VARCHAR))"#,
    r#"SELECT U&'\0041'"#,
    r#"SELECT u&'\0041'"#,
    r#"SELECT U&'Hello winter \2603 !'"#,
    r#"SELECT 1_000_000"#,
    r#"SELECT 1_000.5"#,
    r#"SELECT 1.000_5"#,
    r#"SELECT count(*) FROM orders WHERE total > 1_000"#,
    r#"SELECT * FROM a JOIN b JOIN c ON c.k = b.k ON b.k = a.k"#,
    r#"SELECT * FROM a LEFT JOIN b LEFT JOIN c ON c.k = b.k ON b.k = a.k"#,
    r#"SELECT * FROM a JOIN b ON b.k = a.k JOIN c ON c.k = b.k"#,
    r#"SELECT * FROM a CROSS JOIN b JOIN c ON c.k = a.k"#,
    r#"SELECT * FROM a JOIN b ON true CROSS JOIN c"#,
    r#"SELECT 0x1F"#,
    r#"SELECT 0X1f"#,
    r#"SELECT 0x1_F"#,
    r#"SELECT 0x_1"#,
    r#"SELECT 0b101"#,
    r#"SELECT 0B1_0"#,
    r#"SELECT 0o17"#,
    r#"SELECT 0O1_7"#,
    r#"SELECT -0x1F"#,
    r#"SELECT X'1F'"#,
    r#"SELECT * FROM orders LIMIT 0x10"#,
    r#"SELECT * FROM orders OFFSET 0x2"#,
    r#"SELECT * FROM orders ORDER BY 1 FETCH FIRST 0x2 ROWS ONLY"#,
    r#"SELECT * FROM orders TABLESAMPLE BERNOULLI (0x10)"#,
    r#"SELECT CAST(x AS VARCHAR(0x10)) FROM orders"#,
    r#"SELECT CAST(x AS DECIMAL(0x5, 0b10)) FROM orders"#,
    r#"SELECT CAST(x AS CHAR(0x3)) FROM orders"#,
    r#"SELECT CAST(x AS TIMESTAMP(0x3)) FROM orders"#,
    r#"SELECT ARRAY[1, 2][0x1]"#,
];

const TRINO_REJECTS: &[&str] = &[
    r#"COMMENT ON TABLE orders 'x'"#,
    r#"COMMENT ON orders IS 'x'"#,
    r#"SELECT count(*) FILTER (status = 'x') FROM orders"#,
    r#"SELECT status, count(*) FROM orders GROUP BY GROUPING SETS status"#,
    r#"SELECT transform(items, x -> ) FROM orders"#,
    r#"EXPLAIN (TYPE IO FORMAT JSON) SELECT 1"#,
    r#"EXPLAIN () SELECT 1"#,
    r#"SELECT * FROM `demo`.`orders`"#,
    r#"SELECT count(*) FILTER status = 'DELIVERED' FROM orders"#,
    r#"SELECT transform(items, (x) x + 1) FROM orders"#,
    r#"SELECT * FROM orders MATCH_RECOGNIZE(PARTITION BY customer_id ORDER BY order_date MEASURES A.id AS a_id) AS m"#,
    r#"SELECT * FROM orders FOR SYSTEM_TIME AS OF TIMESTAMP '2026-01-01 00:00:00'"#,
    r#"SELECT * FROM orders AS o FOR VERSION AS OF 123"#,
    r#"SELECT * FROM orders TIMESTAMP AS OF '2026-01-01'"#,
    r#"SELECT * FROM orders VERSION AS OF 123"#,
    r#"SHOW TABLES LIKE 'ord%' IN demo"#,
    r#"SELECT * FROM orders USING SAMPLE 10"#,
    r#"SELECT * FROM TABLE(sequence(start => , stop => 10))"#,
    r#"SELECT json_extract(payload, => '$.a') FROM orders"#,
    r#"SELECT 1__000"#,
    r#"SELECT 1_"#,
    r#"SELECT 0x"#,
    r#"SELECT 0xG"#,
    r#"SELECT 0b2"#,
    r#"SELECT 0o8"#,
    r#"SELECT 0x1__F"#,
    r#"SELECT 0x1_"#,
    r#"SELECT 0x1F.5"#,
    r#"SELECT 0b12"#,
    r#"SELECT 0o19"#,
];

/// Trino rejects these too, but the parser accepts them for every dialect
/// and offers no hook to refuse them. Listed so the gap is stated, not
/// discovered; the assertion flips the day a hook exists.
const TRINO_REJECTS_PARSER_ACCEPTS: &[&str] = &[
    r#"SHOW TABLES demo"#,
    r#"COMMENT ON TABLE orders IS x"#,
    r#"EXPLAIN (TYPE BOGUS) SELECT * FROM orders"#,
    r#"EXPLAIN FORMAT JSON SELECT * FROM orders"#,
    r#"SELECT * FROM orders LIMIT 10 OFFSET 5"#,
    r#"SELECT TOP 10 * FROM orders"#,
    r#"SELECT * FROM orders WHERE status ILIKE 'd%'"#,
    r#"SELECT a:b FROM orders"#,
    r#"SELECT * FROM orders TABLESAMPLE BERNOULLI 50"#,
    r#"SELECT * FROM orders FOR UPDATE"#,
    r#"SELECT $path FROM orders"#,
    // A join with no criteria: Trino requires `ON` or `USING`.
    r#"SELECT * FROM a JOIN b JOIN c ON c.k = a.k"#,
    r#"EXECUTE IMMEDIATE 1"#,
    r#"SELECT U & 'x'"#,
    // A number running into a letter is read as the number and an alias.
    r#"SELECT 1x"#,
    r#"SELECT 0x1G"#,
];

/// Trino parses these and the parser rejects them for every dialect: a
/// keyword that may follow a table reference or select item is kept
/// reserved as an alias because the parser does not backtrack, Trino reads
/// any `identifier 'string'` as a typed literal, and `FINAL` / `RUNNING`
/// are admitted outside `MATCH_RECOGNIZE`. Listed so the gap is stated;
/// the assertion flips the day one is fixed.
const TRINO_PARSES_PARSER_REJECTS: &[&str] = &[
    r#"SELECT * FROM orders LIMIT"#,
    r#"SELECT * FROM orders OFFSET"#,
    r#"SELECT * FROM orders FETCH"#,
    r#"SELECT * FROM orders WINDOW"#,
    r#"SELECT * FROM orders SET"#,
    r#"SELECT count(*) FROM orders TABLESAMPLE TABLESAMPLE BERNOULLI (50)"#,
    r#"SELECT * FROM orders MATCH_RECOGNIZE"#,
    r#"SELECT 1 LIMIT FROM orders"#,
    r#"SELECT json_extract(payload '$.a') FROM orders"#,
    r#"SELECT ILIKE 'a%' "a" FROM orders"#,
    r#"SELECT FINAL transform(ARRAY[1, 2], x -> x * 2)"#,
    // `UESCAPE` is not supported by the parser for any dialect.
    r#"SELECT U&'#2603' UESCAPE '#'"#,
];

#[test]
fn agrees_with_trino_on_what_parses() {
    for sql in TRINO_PARSES {
        assert!(
            trino().parse_sql_statements(sql).is_ok(),
            "Trino parses this and the dialect must too: {sql}"
        );
    }
}

#[test]
fn agrees_with_trino_on_what_does_not_parse() {
    for sql in TRINO_REJECTS {
        assert!(
            trino().parse_sql_statements(sql).is_err(),
            "Trino rejects this and the dialect must too: {sql}"
        );
    }
}

#[test]
fn known_leniencies_are_the_listed_ones() {
    for sql in TRINO_REJECTS_PARSER_ACCEPTS {
        assert!(
            trino().parse_sql_statements(sql).is_ok(),
            "no longer accepted; move it to TRINO_REJECTS: {sql}"
        );
    }
}

#[test]
fn known_misses_are_the_listed_ones() {
    for sql in TRINO_PARSES_PARSER_REJECTS {
        assert!(
            trino().parse_sql_statements(sql).is_err(),
            "now accepted; move it to TRINO_PARSES: {sql}"
        );
    }
}

/// Differential check against a file of verdicts a running Trino produced
/// (one JSON line per statement: `{"sql": …, "verdict": "accept"|"reject"}`).
/// Generated by a mutation fuzzer outside this repository; run with
/// `TRINO_VERDICTS=<file> cargo test --test sqlparser_trino -- --ignored`.
///
/// Fails on any statement Trino parses and the dialect rejects: that is
/// the dialect's to fix. Statements Trino rejects and the parser accepts
/// are counted and printed, not failed: the parser is lenient for every
/// dialect there, and a dialect has no hook to tighten most of them.
#[test]
#[ignore = "needs a verdict file from a running Trino; set TRINO_VERDICTS"]
fn differential_verdicts_from_file() {
    let Ok(path) = std::env::var("TRINO_VERDICTS") else {
        eprintln!("TRINO_VERDICTS not set; nothing checked");
        return;
    };
    let text = std::fs::read_to_string(&path).expect("verdict file");
    let (mut checked, mut false_rejects, mut lenient) = (0usize, Vec::new(), Vec::new());
    for line in text.lines().filter(|l| !l.trim().is_empty()) {
        let (sql, trino_parses) = verdict_line(line);
        checked += 1;
        let dialect_parses = trino().parse_sql_statements(&sql).is_ok();
        match (trino_parses, dialect_parses) {
            (true, false) => false_rejects.push(sql),
            (false, true) => lenient.push(sql),
            _ => {}
        }
    }
    eprintln!(
        "{checked} statements checked: {} Trino parses and the dialect rejects; {} Trino rejects and the parser accepts",
        false_rejects.len(),
        lenient.len()
    );
    for sql in &lenient {
        eprintln!("  parser accepts, Trino rejects: {sql}");
    }
    for sql in &false_rejects {
        eprintln!("  TRINO PARSES, DIALECT REJECTS: {sql}");
    }
    assert!(
        false_rejects.is_empty(),
        "{} statements Trino parses are rejected by the dialect",
        false_rejects.len()
    );
}

/// The two fields this file needs, read without a JSON dependency: the
/// `sql` string (JSON escapes decoded) and whether the verdict is `accept`.
fn verdict_line(line: &str) -> (String, bool) {
    let after = |key: &str| -> Option<&str> {
        let i = line.find(key)? + key.len();
        Some(&line[i..])
    };
    let raw = after("\"sql\": \"")
        .or_else(|| after("\"sql\":\""))
        .expect("sql field");
    let mut sql = String::new();
    let mut chars = raw.chars();
    while let Some(c) = chars.next() {
        match c {
            '"' => break,
            '\\' => match chars.next() {
                Some('n') => sql.push('\n'),
                Some('t') => sql.push('\t'),
                Some('u') => {
                    let hex: String = chars.by_ref().take(4).collect();
                    if let Some(ch) = u32::from_str_radix(&hex, 16).ok().and_then(char::from_u32) {
                        sql.push(ch);
                    }
                }
                Some(other) => sql.push(other),
                None => break,
            },
            c => sql.push(c),
        }
    }
    let accept =
        line.contains("\"verdict\": \"accept\"") || line.contains("\"verdict\":\"accept\"");
    (sql, accept)
}
