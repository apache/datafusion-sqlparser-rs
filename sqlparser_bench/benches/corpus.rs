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

use core::convert::TryFrom;
use core::hint::black_box;
use std::path::Path;

use criterion::{criterion_group, criterion_main, Criterion, Throughput};
use sqlparser::dialect::{
    BigQueryDialect, ClickHouseDialect, Dialect, DuckDbDialect, GenericDialect, HiveDialect,
    MsSqlDialect, MySqlDialect, OracleDialect, PostgreSqlDialect, RedshiftSqlDialect,
    SQLiteDialect, SparkSqlDialect,
};
use sqlparser::parser::Parser;
use sqlparser::tokenizer::Tokenizer;

const DIALECTS: [(&str, &dyn Dialect); 13] = [
    ("postgresql", &PostgreSqlDialect {}),
    ("mysql", &MySqlDialect {}),
    ("sqlite", &SQLiteDialect {}),
    ("clickhouse", &ClickHouseDialect {}),
    ("hive", &HiveDialect {}),
    ("trino", &GenericDialect {}),
    ("duckdb", &DuckDbDialect {}),
    ("spark_sql", &SparkSqlDialect {}),
    ("tsql", &MsSqlDialect {}),
    ("oracle", &OracleDialect {}),
    ("bigquery", &BigQueryDialect {}),
    ("redshift", &RedshiftSqlDialect {}),
    ("multi", &GenericDialect {}),
];

/// Concatenates every `.txt` file of a corpus directory in file name order.
fn read_corpus(dir: &Path) -> String {
    let mut files: Vec<_> = std::fs::read_dir(dir)
        .unwrap_or_else(|error| panic!("{}: {error}", dir.display()))
        .map(|entry| entry.unwrap().path())
        .filter(|path| path.extension().is_some_and(|extension| extension == "txt"))
        .collect();
    files.sort();
    files
        .iter()
        .map(|path| std::fs::read_to_string(path).unwrap() + "\n")
        .collect()
}

fn corpus(c: &mut Criterion) {
    let root = Path::new(env!("CARGO_MANIFEST_DIR")).join("corpus/datasets");
    if !root.is_dir() {
        eprintln!(
            "{} is missing, run sqlparser_bench/fetch_corpus.sh",
            root.display()
        );
        return;
    }

    let mut group = c.benchmark_group("corpus");
    group.sample_size(10);
    for (name, dialect) in DIALECTS {
        let text = read_corpus(&root.join(name));
        let statements: Vec<&str> = text
            .lines()
            .filter(|line| !line.trim().is_empty())
            .collect();
        let parsed = statements
            .iter()
            .filter(|sql| Parser::parse_sql(dialect, sql).is_ok())
            .count();
        eprintln!(
            "{name}: {parsed} of {} statements parse, {} bytes",
            statements.len(),
            text.len()
        );

        group.throughput(Throughput::Bytes(
            u64::try_from(text.len()).expect("corpus size fits in u64"),
        ));
        group.bench_function(format!("tokenize/{name}"), |b| {
            b.iter(|| {
                for sql in &statements {
                    let _ =
                        black_box(Tokenizer::new(dialect, black_box(sql)).tokenize_with_location());
                }
            });
        });
        group.bench_function(format!("parse/{name}"), |b| {
            b.iter(|| {
                for sql in &statements {
                    let _ = black_box(Parser::parse_sql(dialect, black_box(sql)));
                }
            });
        });
    }
    group.finish();
}

criterion_group!(benches, corpus);
criterion_main!(benches);
