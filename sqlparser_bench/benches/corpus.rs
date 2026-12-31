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
use core::time::Duration;
use std::path::Path;

use criterion::measurement::WallTime;
use criterion::{
    criterion_group, criterion_main, BenchmarkGroup, Criterion, SamplingMode, Throughput,
};
use sqlparser::dialect::{
    dialect_from_str, BigQueryDialect, ClickHouseDialect, Dialect, DuckDbDialect, GenericDialect,
    HiveDialect, MsSqlDialect, MySqlDialect, OracleDialect, PostgreSqlDialect, RedshiftSqlDialect,
    SQLiteDialect, SparkSqlDialect,
};
use sqlparser::parser::Parser;
use sqlparser::tokenizer::Tokenizer;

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

/// Benches the `dir` corpus with a dialect resolved at runtime and with the concrete `D`, which a dialect-generic parser can specialize.
fn bench_dialect<D: Dialect>(
    group: &mut BenchmarkGroup<WallTime>,
    root: &Path,
    dir: &str,
    dialect_name: &str,
    dialect: D,
) {
    let text = read_corpus(&root.join(dir));
    let statements: Vec<&str> = text
        .lines()
        .filter(|line| !line.trim().is_empty())
        .collect();
    let dynamic = dialect_from_str(dialect_name).expect("known dialect name");
    let parsed = statements
        .iter()
        .filter(|sql| Parser::parse_sql(&dialect, sql).is_ok())
        .count();
    eprintln!(
        "{dir}: {parsed} of {} statements parse, {} bytes",
        statements.len(),
        text.len()
    );

    group.throughput(Throughput::Bytes(
        u64::try_from(text.len()).expect("corpus size fits in u64"),
    ));
    group.bench_function(format!("tokenize/dynamic/{dir}"), |b| {
        b.iter(|| {
            let dynamic = black_box(&*dynamic);
            for sql in &statements {
                let _ = black_box(Tokenizer::new(dynamic, black_box(sql)).tokenize_with_location());
            }
        });
    });
    group.bench_function(format!("tokenize/static/{dir}"), |b| {
        b.iter(|| {
            for sql in &statements {
                let _ =
                    black_box(Tokenizer::new(&dialect, black_box(sql)).tokenize_with_location());
            }
        });
    });
    group.bench_function(format!("parse/dynamic/{dir}"), |b| {
        b.iter(|| {
            let dynamic = black_box(&*dynamic);
            for sql in &statements {
                let _ = black_box(Parser::parse_sql(dynamic, black_box(sql)));
            }
        });
    });
    group.bench_function(format!("parse/static/{dir}"), |b| {
        b.iter(|| {
            for sql in &statements {
                let _ = black_box(Parser::parse_sql(&dialect, black_box(sql)));
            }
        });
    });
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
    // One pass over a corpus takes up to seconds, too long for linear sampling.
    group
        .sample_size(10)
        .sampling_mode(SamplingMode::Flat)
        .warm_up_time(Duration::from_secs(1));
    bench_dialect(
        &mut group,
        &root,
        "postgresql",
        "postgresql",
        PostgreSqlDialect {},
    );
    bench_dialect(&mut group, &root, "mysql", "mysql", MySqlDialect {});
    bench_dialect(&mut group, &root, "sqlite", "sqlite", SQLiteDialect {});
    bench_dialect(
        &mut group,
        &root,
        "clickhouse",
        "clickhouse",
        ClickHouseDialect {},
    );
    bench_dialect(&mut group, &root, "hive", "hive", HiveDialect {});
    bench_dialect(&mut group, &root, "trino", "generic", GenericDialect {});
    bench_dialect(&mut group, &root, "duckdb", "duckdb", DuckDbDialect {});
    bench_dialect(&mut group, &root, "spark_sql", "spark", SparkSqlDialect {});
    bench_dialect(&mut group, &root, "tsql", "mssql", MsSqlDialect {});
    bench_dialect(&mut group, &root, "oracle", "oracle", OracleDialect {});
    bench_dialect(
        &mut group,
        &root,
        "bigquery",
        "bigquery",
        BigQueryDialect {},
    );
    bench_dialect(
        &mut group,
        &root,
        "redshift",
        "redshift",
        RedshiftSqlDialect {},
    );
    bench_dialect(&mut group, &root, "multi", "generic", GenericDialect {});
    group.finish();
}

criterion_group!(benches, corpus);
criterion_main!(benches);
