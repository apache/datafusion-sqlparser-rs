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
use test_utils::*;

#[macro_use]
mod test_utils;

fn trino() -> TestedDialects {
    TestedDialects::new(vec![Box::new(TrinoDialect {})])
}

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
fn execute_immediate() {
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
}

#[test]
fn unicode_string_literal() {
    let select = trino().verified_only_select_with_canonical("SELECT U&'\\0041'", "SELECT U&'A'");
    assert_eq!(
        expr_from_projection(only(&select.projection)),
        &Expr::value(Value::UnicodeStringLiteral("A".to_string()))
    );
}

#[test]
fn numeric_literals() {
    for sql in [
        "SELECT 1_000_000",
        "SELECT 0x1F",
        "SELECT 0o17",
        "SELECT 0b101",
    ] {
        // How it prints depends on `bigdecimal`; `TRINO_PARSES_NUMBERS` checks that.
        let select = trino().verified_only_select_with_canonical(sql, "");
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
}

#[test]
fn joins_nest_to_the_right() {
    let select = trino().verified_only_select_with_canonical(
        "SELECT * FROM a JOIN b JOIN c ON c.k = b.k ON b.k = a.k",
        "SELECT * FROM a JOIN (b JOIN c ON c.k = b.k) ON b.k = a.k",
    );
    let from = only(&select.from);
    assert_eq!(from.relation, table("a"));
    match &only(&from.joins).relation {
        TableFactor::NestedJoin {
            table_with_joins, ..
        } => {
            assert_eq!(table_with_joins.relation, table("b"));
            assert_eq!(only(&table_with_joins.joins).relation, table("c"));
        }
        other => panic!("expected a nested join, got {other:?}"),
    }
}

// --------------------------------
// Agreement with Trino
// --------------------------------
//
// Every statement below, and every printed form, was given to Trino 483 as
// `EXPLAIN (TYPE VALIDATE) …`. A syntax error is a reject; any other answer
// (a plan, or a semantic error such as a missing table) means Trino parsed it.

/// Trino parses these, and the dialect prints each back unchanged.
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
    r#"COMMENT ON TABLE orders IS 'customer orders'"#,
    r#"COMMENT ON COLUMN orders.status IS 'state'"#,
    r#"COMMENT ON VIEW v IS 'x'"#,
    r#"SHOW TABLES IN demo LIKE 'ord%'"#,
    r#"SHOW TABLES FROM demo LIKE 'ord%'"#,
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
    r#"EXECUTE IMMEDIATE 'SELECT 1'"#,
    r#"EXECUTE IMMEDIATE 'SELECT ?' USING 1"#,
    r#"EXECUTE stmt USING 1"#,
    r#"SELECT U&'Hello winter \2603 !'"#,
    r#"SELECT * FROM a JOIN b ON b.k = a.k JOIN c ON c.k = b.k"#,
    r#"SELECT * FROM a CROSS JOIN b JOIN c ON c.k = a.k"#,
    r#"SELECT * FROM a JOIN b ON true CROSS JOIN c"#,
    r#"SELECT X'1F'"#,
    r#"SELECT count(*) FROM orders WHERE status LIKE 'a\_%' ESCAPE '\'"#,
    r#"EXPLAIN (TYPE VALIDATE) SELECT * FROM orders"#,
    r#"EXECUTE IMMEDIATE 'SELECT ssn FROM customers'"#,
];

/// Trino parses these, and the dialect prints each in another form that
/// Trino parses to the same meaning.
const TRINO_PARSES_PRINTED_AS: &[(&str, &str)] = &[
    (
        r#"SELECT substr(name, 1, 3) FROM orders"#,
        r#"SELECT SUBSTR(name, 1, 3) FROM orders"#,
    ),
    (
        r#"SELECT 1 EXCLUDE FROM orders"#,
        r#"SELECT 1 AS EXCLUDE FROM orders"#,
    ),
    (
        r#"SELECT 1 TOP FROM orders"#,
        r#"SELECT 1 AS TOP FROM orders"#,
    ),
    (
        r#"SELECT 1 VIEW FROM orders"#,
        r#"SELECT 1 AS VIEW FROM orders"#,
    ),
    (
        r#"SELECT 1 RETURNING FROM orders"#,
        r#"SELECT 1 AS RETURNING FROM orders"#,
    ),
    (
        r#"SELECT CAST(x AS ARRAY(VARCHAR)) FROM orders"#,
        r#"SELECT CAST(x AS Array(VARCHAR)) FROM orders"#,
    ),
    (
        r#"SELECT CAST(x AS ARRAY(ARRAY(INTEGER))) FROM orders"#,
        r#"SELECT CAST(x AS Array(Array(INTEGER))) FROM orders"#,
    ),
    (
        r#"CREATE TABLE t (tags ARRAY(VARCHAR))"#,
        r#"CREATE TABLE t (tags Array(VARCHAR))"#,
    ),
    (r#"SELECT U&'\0041'"#, r#"SELECT U&'A'"#),
    (r#"SELECT u&'\0041'"#, r#"SELECT U&'A'"#),
    (
        r#"SELECT * FROM a JOIN b JOIN c ON c.k = b.k ON b.k = a.k"#,
        r#"SELECT * FROM a JOIN (b JOIN c ON c.k = b.k) ON b.k = a.k"#,
    ),
    (
        r#"SELECT * FROM a LEFT JOIN b LEFT JOIN c ON c.k = b.k ON b.k = a.k"#,
        r#"SELECT * FROM a LEFT JOIN (b LEFT JOIN c ON c.k = b.k) ON b.k = a.k"#,
    ),
    (
        r#"SELECT CAST(x AS VARCHAR(0x10)) FROM orders"#,
        r#"SELECT CAST(x AS VARCHAR(16)) FROM orders"#,
    ),
    (
        r#"SELECT CAST(x AS DECIMAL(0x5, 0b10)) FROM orders"#,
        r#"SELECT CAST(x AS DECIMAL(5,2)) FROM orders"#,
    ),
    (
        r#"SELECT CAST(x AS CHAR(0x3)) FROM orders"#,
        r#"SELECT CAST(x AS CHAR(3)) FROM orders"#,
    ),
    (
        r#"SELECT CAST(x AS TIMESTAMP(0x3)) FROM orders"#,
        r#"SELECT CAST(x AS TIMESTAMP(3)) FROM orders"#,
    ),
];

/// Trino parses these. They print as written, or as their value with the
/// `bigdecimal` feature.
const TRINO_PARSES_NUMBERS: &[(&str, &str)] = &[
    (r#"SELECT 1_000_000"#, r#"SELECT 1000000"#),
    (r#"SELECT 1_000.5"#, r#"SELECT 1000.5"#),
    (r#"SELECT 1.000_5"#, r#"SELECT 1.0005"#),
    (
        r#"SELECT count(*) FROM orders WHERE total > 1_000"#,
        r#"SELECT count(*) FROM orders WHERE total > 1000"#,
    ),
    (r#"SELECT 0x1F"#, r#"SELECT 31"#),
    (r#"SELECT 0X1f"#, r#"SELECT 31"#),
    (r#"SELECT 0x1_F"#, r#"SELECT 31"#),
    (r#"SELECT 0x_1"#, r#"SELECT 1"#),
    (r#"SELECT 0b101"#, r#"SELECT 5"#),
    (r#"SELECT 0B1_0"#, r#"SELECT 2"#),
    (r#"SELECT 0o17"#, r#"SELECT 15"#),
    (r#"SELECT 0O1_7"#, r#"SELECT 15"#),
    (r#"SELECT -0x1F"#, r#"SELECT -31"#),
    (
        r#"SELECT * FROM orders LIMIT 0x10"#,
        r#"SELECT * FROM orders LIMIT 16"#,
    ),
    (
        r#"SELECT * FROM orders OFFSET 0x2"#,
        r#"SELECT * FROM orders OFFSET 2"#,
    ),
    (
        r#"SELECT * FROM orders ORDER BY 1 FETCH FIRST 0x2 ROWS ONLY"#,
        r#"SELECT * FROM orders ORDER BY 1 FETCH FIRST 2 ROWS ONLY"#,
    ),
    (
        r#"SELECT * FROM orders TABLESAMPLE BERNOULLI (0x10)"#,
        r#"SELECT * FROM orders TABLESAMPLE BERNOULLI (16)"#,
    ),
    (r#"SELECT ARRAY[1, 2][0x1]"#, r#"SELECT ARRAY[1, 2][1]"#),
    (r#"SELECT 0x_1_F"#, r#"SELECT 31"#),
    (
        r#"SELECT 0x7FFFFFFFFFFFFFFF"#,
        r#"SELECT 9223372036854775807"#,
    ),
];

/// Trino parses these, but the dialect prints SQL that Trino rejects or reads
/// differently: `LimitClause` does not keep the order of `OFFSET` and
/// `LIMIT`, and `ROW` field names print as types. Neither can be fixed in a
/// dialect. Listed so the gap is stated; the assertion flips the day one is
/// fixed.
const TRINO_PARSES_PRINTED_WRONG: &[(&str, &str)] = &[
    (
        r#"SELECT * FROM orders OFFSET 5 LIMIT 10"#,
        r#"SELECT * FROM orders LIMIT 10 OFFSET 5"#,
    ),
    (
        r#"SELECT CAST(x AS ROW(x INTEGER)) FROM orders"#,
        r#"SELECT CAST(x AS ROW(x, INTEGER)) FROM orders"#,
    ),
    (
        r#"SELECT CAST(x AS ROW(a INTEGER, b VARCHAR)) FROM orders"#,
        r#"SELECT CAST(x AS ROW(a, INTEGER, b, VARCHAR)) FROM orders"#,
    ),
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
        trino().verified_stmt(sql);
    }
    for (sql, printed) in TRINO_PARSES_PRINTED_AS {
        trino().one_statement_parses_to(sql, printed);
    }
    for (sql, value) in TRINO_PARSES_NUMBERS {
        let printed = if cfg!(feature = "bigdecimal") {
            value
        } else {
            sql
        };
        trino().one_statement_parses_to(sql, printed);
    }
}

#[test]
fn known_misprints_are_the_listed_ones() {
    for (sql, printed) in TRINO_PARSES_PRINTED_WRONG {
        let statements = trino().parse_sql_statements(sql).expect(sql);
        assert_eq!(
            only(&statements).to_string(),
            *printed,
            "now printed differently; check it against Trino: {sql}"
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
