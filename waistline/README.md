<!---
  Licensed to the Apache Software Foundation (ASF) under one
  or more contributor license agreements.  See the NOTICE file
  distributed with this work for additional information
  regarding copyright ownership.  The ASF licenses this file
  to you under the Apache License, Version 2.0 (the
  "License"); you may not use this file except in compliance
  with the License.  You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

  Unless required by applicable law or agreed to in writing,
  software distributed under the License is distributed on an
  "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
  KIND, either express or implied.  See the License for the
  specific language governing permissions and limitations
  under the License.
-->

# waistline

[![crates.io](https://img.shields.io/crates/v/waistline.svg)](https://crates.io/crates/waistline)
[![docs.rs](https://docs.rs/waistline/badge.svg)](https://docs.rs/waistline)

`Clone`, `PartialEq`, `PartialOrd`, `Ord` and `Debug` derives that generate the impls of core's derives without `#[inline]`.

Core marks every derived method `#[inline]`, so each crate calling `clone` or `eq` on a large type compiles and links its own copy of the body. Derived with `waistline`, a non-generic type's body is compiled once, in the crate defining it, while a generic type's body is still compiled in each crate that instantiates it. Switching a type is an edit of its derive list.

```rust
#[derive(
    waistline::Clone,
    waistline::PartialEq,
    Eq,
    waistline::PartialOrd,
    waistline::Ord,
    waistline::Debug,
    Hash,
)]
pub enum Expr {
    Identifier(String),
    Call { function: String, arguments: Vec<Expr> },
}

let call = Expr::Call { function: "f".into(), arguments: vec![Expr::Identifier("x".into())] };
assert_eq!(call.clone(), call);
assert!(Expr::Identifier("x".into()) < call);
assert_eq!(format!("{call:?}"), r#"Call { function: "f", arguments: [Identifier("x")] }"#);
```

Keep core's derives for `Eq`, `Hash` and `Default`, and for `Copy` types and fieldless enums, whose small bodies gain from inlining.

## Differences from core

The output of `{:?}` and `{:#?}`, the ordering of variants and the bounds on generic parameters are those of core.

- Unions and `#[repr(packed)]` types are rejected.
- A field read only by `waistline::Clone` or `waistline::Debug` may escape the `dead_code` lint, which ignores the field reads of core's derives.
- `waistline::PartialEq` does not implement `StructuralPartialEq`, so a constant of the type cannot be a match pattern.

```rust,compile_fail
#[derive(waistline::PartialEq, Eq)]
pub struct Name(&'static str);

const ADMIN: Name = Name("admin");

fn is_admin(name: &Name) -> bool {
    matches!(name, &ADMIN)
}
```
