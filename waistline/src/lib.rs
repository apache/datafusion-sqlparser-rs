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

#![doc = include_str!("../README.md")]

mod bounds;
mod expand;

use expand::Derive;
use proc_macro::TokenStream;
use syn::{parse_macro_input, DeriveInput};

/// Derives `Clone` with core's semantics, without `#[inline]`.
#[proc_macro_derive(Clone)]
pub fn derive_clone(input: TokenStream) -> TokenStream {
    expand(input, Derive::Clone)
}

/// Derives `PartialEq` with core's semantics, without `#[inline]`.
#[proc_macro_derive(PartialEq)]
pub fn derive_partial_eq(input: TokenStream) -> TokenStream {
    expand(input, Derive::PartialEq)
}

/// Derives `PartialOrd` with core's semantics, without `#[inline]`.
#[proc_macro_derive(PartialOrd)]
pub fn derive_partial_ord(input: TokenStream) -> TokenStream {
    expand(input, Derive::PartialOrd)
}

/// Derives `Ord` with core's semantics, without `#[inline]`.
#[proc_macro_derive(Ord)]
pub fn derive_ord(input: TokenStream) -> TokenStream {
    expand(input, Derive::Ord)
}

/// Derives `Debug` with core's output, without `#[inline]`.
#[proc_macro_derive(Debug)]
pub fn derive_debug(input: TokenStream) -> TokenStream {
    expand(input, Derive::Debug)
}

fn expand(input: TokenStream, derive: Derive) -> TokenStream {
    let input = parse_macro_input!(input as DeriveInput);
    derive
        .expand(&input)
        .unwrap_or_else(syn::Error::into_compile_error)
        .into()
}
