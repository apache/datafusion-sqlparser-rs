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
//! Runs the Spark SQL dialect over statements from the golden files of Spark's
//! `SQLQueryTestSuite` (v4.1.3), vendored under `tests/queries/spark`. See the README
//! there for the file format.

use std::collections::BTreeMap;
use std::fs;
use std::panic::{catch_unwind, AssertUnwindSafe};
use std::path::{Path, PathBuf};

use sqlparser::dialect::SparkSqlDialect;
use sqlparser::parser::Parser;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum SparkOutcome {
    /// Spark parsed the statement (it may still have failed analysis or execution).
    Accepted,
    /// Spark reported `PARSE_SYNTAX_ERROR`.
    SyntaxError,
    /// Spark reported a `ParseException` that is not a plain syntax error, such as
    /// a semantic check performed while building the plan.
    OtherParseError,
}

struct GoldenQuery {
    sql: String,
    outcome: SparkOutcome,
}

fn parse_golden_file(contents: &str) -> Vec<GoldenQuery> {
    contents
        .split("\n-- !query\n")
        .map(|block| block.strip_prefix("-- !query\n").unwrap_or(block))
        .filter(|block| !block.trim().is_empty())
        .map(|block| {
            let (sql, outcome) = block.rsplit_once("\n-- !outcome ").unwrap();
            let outcome = match outcome.trim() {
                "ACCEPTED" => SparkOutcome::Accepted,
                "PARSE_SYNTAX_ERROR" => SparkOutcome::SyntaxError,
                "OTHER_PARSE_ERROR" => SparkOutcome::OtherParseError,
                other => panic!("unknown outcome {other:?}"),
            };
            GoldenQuery {
                sql: sql.to_string(),
                outcome,
            }
        })
        .collect()
}

fn golden_files(dir: &Path, out: &mut Vec<PathBuf>) {
    let mut entries: Vec<_> = fs::read_dir(dir)
        .unwrap()
        .map(|e| e.unwrap().path())
        .collect();
    entries.sort();
    for path in entries {
        if path.is_dir() {
            golden_files(&path, out);
        } else if path.to_string_lossy().ends_with(".golden") {
            out.push(path);
        }
    }
}

#[derive(Default)]
struct FileStats {
    /// Accepted by Spark, rejected by us.
    rejected: usize,
    /// `PARSE_SYNTAX_ERROR` in Spark, accepted by us.
    accepted: usize,
}

/// Per-file counts of known mismatches, one `<file> <rejected> <accepted>` line each.
/// Regenerate with `SPARK_GOLDEN_UPDATE=1 cargo test --test sqlparser_spark_golden`.
const BASELINE: &str = "tests/queries/spark/BASELINE.txt";

#[test]
fn spark_golden_files() {
    let manifest = Path::new(env!("CARGO_MANIFEST_DIR"));
    let root = manifest.join("tests/queries/spark");
    let mut files = Vec::new();
    golden_files(&root, &mut files);
    assert!(!files.is_empty(), "no golden files found in {root:?}");

    let dialect = SparkSqlDialect {};
    let mut stats: BTreeMap<String, FileStats> = BTreeMap::new();
    let mut panics = Vec::new();
    let mut total = 0;
    for file in &files {
        let name = file
            .strip_prefix(&root)
            .unwrap()
            .to_string_lossy()
            .trim_end_matches(".golden")
            .to_string();
        let contents = fs::read_to_string(file).unwrap();
        let entry = stats.entry(name.clone()).or_default();
        for q in parse_golden_file(&contents) {
            if q.outcome == SparkOutcome::OtherParseError {
                continue;
            }
            total += 1;
            let result = catch_unwind(AssertUnwindSafe(|| Parser::parse_sql(&dialect, &q.sql)));
            match (q.outcome, result) {
                (SparkOutcome::Accepted, Ok(Err(_))) => entry.rejected += 1,
                (SparkOutcome::SyntaxError, Ok(Ok(_))) => entry.accepted += 1,
                (_, Err(_)) => panics.push(format!("{name}: {}", q.sql)),
                _ => {}
            }
        }
    }
    stats.retain(|_, s| s.rejected + s.accepted > 0);

    let rejected: usize = stats.values().map(|s| s.rejected).sum();
    let accepted: usize = stats.values().map(|s| s.accepted).sum();
    println!(
        "{} files, {total} statements: {rejected} wrongly rejected, {accepted} wrongly accepted",
        files.len()
    );
    assert!(
        panics.is_empty(),
        "parser panicked on:\n{}",
        panics.join("\n")
    );

    let actual: String = stats
        .iter()
        .map(|(name, s)| format!("{name} {} {}\n", s.rejected, s.accepted))
        .collect();
    let baseline_path = manifest.join(BASELINE);
    if std::env::var_os("SPARK_GOLDEN_UPDATE").is_some() {
        fs::write(&baseline_path, &actual).unwrap();
        return;
    }
    let expected = fs::read_to_string(&baseline_path).unwrap_or_default();
    if actual != expected {
        let expected_lines: Vec<_> = expected.lines().collect();
        let actual_lines: Vec<_> = actual.lines().collect();
        let diff: Vec<String> = expected_lines
            .iter()
            .filter(|l| !actual_lines.contains(l))
            .map(|l| format!("- {l}"))
            .chain(
                actual_lines
                    .iter()
                    .filter(|l| !expected_lines.contains(l))
                    .map(|l| format!("+ {l}")),
            )
            .collect();
        panic!(
            "Spark golden file results differ from {BASELINE} (- baseline, + actual). \
             If this is an improvement, run with SPARK_GOLDEN_UPDATE=1.\n{}",
            diff.join("\n")
        );
    }
}
