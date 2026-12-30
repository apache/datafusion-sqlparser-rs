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

use proc_macro2::{Span, TokenStream};
use quote::quote;
use syn::{
    parse_quote,
    spanned::Spanned,
    visit::{self, Visit},
    GenericParam, Generics, Ident, TraitBound, Type, TypeMacro, TypePath,
};

/// Adds core's derive bounds, `bound` on every type parameter and on every field type projecting one.
pub(crate) fn add<'a>(
    generics: &mut Generics,
    field_types: impl IntoIterator<Item = &'a Type>,
    bound: &TokenStream,
) -> Result<(), Span> {
    let parameters: Vec<Ident> = generics
        .type_params()
        .map(|param| param.ident.clone())
        .collect();
    if parameters.is_empty() {
        return Ok(());
    }
    let mut projections = Projections {
        parameters: &parameters,
        binders: Vec::new(),
        found: Vec::new(),
        type_macro: None,
    };
    for field_type in field_types {
        projections.visit_type(field_type);
    }
    if let Some(span) = projections.type_macro {
        return Err(span);
    }
    for param in generics.type_params_mut() {
        param.bounds.push(parse_quote!(#bound));
    }
    let where_clause = generics.make_where_clause();
    for (binders, projection) in projections.found {
        let binder = (!binders.is_empty()).then(|| quote!(for<#(#binders),*>));
        where_clause
            .predicates
            .push(parse_quote!(#binder #projection: #bound));
    }
    Ok(())
}

struct Projections<'a> {
    parameters: &'a [Ident],
    binders: Vec<GenericParam>,
    found: Vec<(Vec<GenericParam>, TypePath)>,
    type_macro: Option<Span>,
}

impl<'ast> Visit<'ast> for Projections<'_> {
    fn visit_type(&mut self, ty: &'ast Type) {
        let depth = self.binders.len();
        match ty {
            Type::FnPtr(fn_ptr) => {
                if let Some(lifetimes) = &fn_ptr.lifetimes {
                    self.binders.extend(lifetimes.lifetimes.iter().cloned());
                }
            }
            Type::Path(path)
                if path.path.segments.len() > 1
                    && self.parameters.contains(&path.path.segments[0].ident) =>
            {
                self.found.push((self.binders.clone(), path.clone()));
            }
            _ => {}
        }
        visit::visit_type(self, ty);
        self.binders.truncate(depth);
    }

    fn visit_trait_bound(&mut self, bound: &'ast TraitBound) {
        let depth = self.binders.len();
        if let Some(lifetimes) = &bound.lifetimes {
            self.binders.extend(lifetimes.lifetimes.iter().cloned());
        }
        visit::visit_trait_bound(self, bound);
        self.binders.truncate(depth);
    }

    fn visit_type_macro(&mut self, type_macro: &'ast TypeMacro) {
        self.type_macro
            .get_or_insert_with(|| type_macro.mac.path.span());
    }
}
