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

//! Two crates calling every derived method on a large enum link two copies of core's impls and one of waistline's.

use std::{collections::HashMap, env, path::Path, process::Command};

const INHERITED_BUILD_VARIABLES: [&str; 10] = [
    "RUSTFLAGS",
    "CARGO_ENCODED_RUSTFLAGS",
    "CARGO_BUILD_RUSTFLAGS",
    "RUSTC_WRAPPER",
    "RUSTC_WORKSPACE_WRAPPER",
    "CARGO_BUILD_RUSTC_WRAPPER",
    "CARGO_BUILD_RUSTC_WORKSPACE_WRAPPER",
    "CARGO_TARGET_DIR",
    "CARGO_BUILD_TARGET_DIR",
    "LLVM_PROFILE_FILE",
];

#[test]
fn waistline_impls_are_linked_once() {
    let fixture = Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/copy-count");
    let target = Path::new(env!("CARGO_TARGET_TMPDIR")).join("copy-count");
    let mut build = Command::new(env::var_os("CARGO").unwrap_or_else(|| "cargo".into()));
    build
        .args(["build", "--release", "--bin", "app", "--manifest-path"])
        .arg(fixture.join("Cargo.toml"))
        .arg("--target-dir")
        .arg(&target);
    for variable in INHERITED_BUILD_VARIABLES {
        build.env_remove(variable);
    }
    let status = build.status().expect("cargo runs");
    assert!(status.success(), "the fixture builds");

    let symbols = Command::new("nm")
        .args(["-S", "--demangle=rust"])
        .arg(target.join("release/app"))
        .output()
        .expect("nm runs");
    assert!(symbols.status.success(), "nm reads the fixture binary");
    let mut copies: HashMap<&str, usize> = HashMap::new();
    for line in std::str::from_utf8(&symbols.stdout)
        .expect("nm prints UTF-8")
        .lines()
    {
        if let Some(name) = line.splitn(4, ' ').nth(3) {
            *copies.entry(name).or_default() += 1;
        }
    }
    let count = |name: &str| copies.get(name).copied().unwrap_or_default();

    // Core's `partial_cmp` is inlined into both callers, so it leaves no symbol to count.
    for method in [
        "core::clone::Clone>::clone",
        "core::cmp::PartialEq>::eq",
        "core::cmp::Ord>::cmp",
        "core::fmt::Debug>::fmt",
    ] {
        assert_eq!(
            count(&format!("<shapes::CoreLarge as {method}")),
            2,
            "{method}"
        );
    }
    for method in [
        "core::clone::Clone>::clone",
        "core::cmp::PartialEq>::eq",
        "core::cmp::PartialOrd>::partial_cmp",
        "core::cmp::Ord>::cmp",
        "core::fmt::Debug>::fmt",
    ] {
        assert_eq!(
            count(&format!("<shapes::WaistlineLarge as {method}")),
            1,
            "{method}"
        );
    }
}
