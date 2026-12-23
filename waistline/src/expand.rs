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

use proc_macro2::{Group, Span, TokenStream, TokenTree};
use quote::{format_ident, quote, quote_spanned, ToTokens};
use syn::{
    ext::IdentExt, punctuated::Punctuated, spanned::Spanned, Attribute, Data, DeriveInput, Error,
    Expr, Fields, Ident, Meta, Result, Token,
};

use crate::bounds;

const INTEGER_REPRS: [&str; 12] = [
    "u8", "u16", "u32", "u64", "u128", "usize", "i8", "i16", "i32", "i64", "i128", "isize",
];

#[derive(Clone, Copy)]
pub(crate) enum Derive {
    Clone,
    PartialEq,
    PartialOrd,
    Ord,
    Debug,
}

impl Derive {
    fn name(self) -> &'static str {
        match self {
            Self::Clone => "Clone",
            Self::PartialEq => "PartialEq",
            Self::PartialOrd => "PartialOrd",
            Self::Ord => "Ord",
            Self::Debug => "Debug",
        }
    }

    fn trait_path(self) -> TokenStream {
        match self {
            Self::Clone => quote!(::core::clone::Clone),
            Self::PartialEq => quote!(::core::cmp::PartialEq),
            Self::PartialOrd => quote!(::core::cmp::PartialOrd),
            Self::Ord => quote!(::core::cmp::Ord),
            Self::Debug => quote!(::core::fmt::Debug),
        }
    }

    pub(crate) fn expand(self, input: &DeriveInput) -> Result<TokenStream> {
        let ident = &input.ident;
        let refuse = |what: String| {
            Error::new(
                ident.span(),
                format!("`waistline::{}` cannot be derived for {what}", self.name()),
            )
        };
        let repr = Repr::parse(&input.attrs)?;
        if repr.packed {
            return Err(refuse(format!("the packed type `{ident}`")));
        }
        let arms = match &input.data {
            Data::Union(_) => return Err(refuse(format!("the union `{ident}`"))),
            Data::Struct(data) => vec![Arm {
                path: quote!(Self),
                name: ident,
                fields: &data.fields,
                discriminant: None,
            }],
            Data::Enum(data) => data
                .variants
                .iter()
                .map(|variant| {
                    let name = &variant.ident;
                    let path_name = at_call_site_ident(name);
                    Arm {
                        path: quote!(Self::#path_name),
                        name,
                        fields: &variant.fields,
                        discriminant: variant.discriminant.as_ref().map(|(_, value)| value),
                    }
                })
                .collect(),
        };
        let shape = Shape {
            arms,
            integer: repr.integer,
        };

        let trait_path = self.trait_path();
        let mut generics = input.generics.clone();
        let field_types = shape
            .arms
            .iter()
            .flat_map(|arm| arm.fields.iter().map(|field| &field.ty));
        bounds::add(&mut generics, field_types, &trait_path).map_err(|span| {
            Error::new(
                span,
                format!(
                    "`waistline::{}` cannot be derived for `{ident}` with a type macro in a field",
                    self.name()
                ),
            )
        })?;
        let (impl_generics, type_generics, where_clause) = generics.split_for_impl();
        let self_type = at_call_site_ident(ident);

        let method = match self {
            Self::Clone => {
                let body = shape.clone_body();
                quote!(fn clone(&self) -> Self { #body })
            }
            Self::PartialEq => {
                let body = shape.eq_body();
                quote!(fn eq(&self, other: &Self) -> ::core::primitive::bool { #body })
            }
            Self::PartialOrd => {
                let body = shape.order_body(
                    &quote!(::core::cmp::PartialOrd::partial_cmp),
                    &quote!(::core::option::Option::Some(::core::cmp::Ordering::Equal)),
                );
                quote! {
                    fn partial_cmp(&self, other: &Self)
                        -> ::core::option::Option<::core::cmp::Ordering> { #body }
                }
            }
            Self::Ord => {
                let body = shape.order_body(
                    &quote!(::core::cmp::Ord::cmp),
                    &quote!(::core::cmp::Ordering::Equal),
                );
                quote!(fn cmp(&self, other: &Self) -> ::core::cmp::Ordering { #body })
            }
            Self::Debug => {
                let body = shape.debug_body();
                quote! {
                    fn fmt(&self, f: &mut ::core::fmt::Formatter<'_>) -> ::core::fmt::Result {
                        #body
                    }
                }
            }
        };
        Ok(quote! {
            #[automatically_derived]
            impl #impl_generics #trait_path for #self_type #type_generics #where_clause {
                #method
            }
        })
    }
}

#[derive(Default)]
struct Repr {
    packed: bool,
    integer: Option<Ident>,
}

impl Repr {
    fn parse(attrs: &[Attribute]) -> Result<Self> {
        let mut repr = Self::default();
        for attr in attrs.iter().filter(|attr| attr.path().is_ident("repr")) {
            for meta in attr.parse_args_with(Punctuated::<Meta, Token![,]>::parse_terminated)? {
                let path = meta.path();
                if path.is_ident("packed") {
                    repr.packed = true;
                } else if let Some(ident) = path
                    .get_ident()
                    .filter(|ident| INTEGER_REPRS.contains(&ident.to_string().as_str()))
                {
                    repr.integer = Some(ident.clone());
                }
            }
        }
        Ok(repr)
    }
}

/// A struct, or one variant of an enum.
struct Arm<'a> {
    path: TokenStream,
    name: &'a Ident,
    fields: &'a Fields,
    discriminant: Option<&'a Expr>,
}

impl Arm<'_> {
    /// One binding per field, located at the field's type so errors about it point there.
    fn bindings(&self, prefix: &str) -> Vec<Ident> {
        self.fields
            .iter()
            .enumerate()
            .map(|(index, field)| {
                format_ident!(
                    "__{prefix}_{index}",
                    span = Span::call_site().located_at(field.ty.span())
                )
            })
            .collect()
    }

    /// Builds the pattern or the constructor of this arm with one part per field.
    fn build(&self, parts: &[impl ToTokens]) -> TokenStream {
        let path = &self.path;
        match self.fields {
            Fields::Named(fields) => {
                let names = fields
                    .named
                    .iter()
                    .filter_map(|field| field.ident.as_ref())
                    .map(at_call_site_ident);
                quote!(#path { #(#names: #parts),* })
            }
            Fields::Unnamed(_) => quote!(#path(#(#parts),*)),
            Fields::Unit => path.clone(),
        }
    }

    /// The `match (self, other)` arm of this arm's fields, folded by `combine` from the last pair.
    fn pair_arm(
        &self,
        last: impl FnOnce(&Ident, &Ident) -> TokenStream,
        combine: impl Fn(&Ident, &Ident, TokenStream) -> TokenStream,
    ) -> Option<TokenStream> {
        let (lefts, rights) = (self.bindings("self"), self.bindings("arg1"));
        let mut pairs = lefts.iter().zip(&rights).rev();
        let (last_left, last_right) = pairs.next()?;
        let body = pairs.fold(last(last_left, last_right), |rest, (left, right)| {
            combine(left, right, rest)
        });
        let (left, right) = (self.build(&lefts), self.build(&rights));
        Some(quote!((#left, #right) => #body,))
    }
}

struct Shape<'a> {
    arms: Vec<Arm<'a>>,
    integer: Option<Ident>,
}

impl Shape<'_> {
    fn match_self(&self, arm: impl Fn(&Arm) -> TokenStream) -> TokenStream {
        if self.arms.is_empty() {
            return quote!(match *self {});
        }
        let arms = self.arms.iter().map(arm);
        quote!(match self { #(#arms)* })
    }

    fn clone_body(&self) -> TokenStream {
        self.match_self(|arm| {
            let bindings = arm.bindings("self");
            let pattern = arm.build(&bindings);
            let clones: Vec<TokenStream> = bindings
                .iter()
                .map(|binding| quote_spanned!(binding.span()=> ::core::clone::Clone::clone(#binding)))
                .collect();
            let value = arm.build(&clones);
            quote!(#pattern => #value,)
        })
    }

    fn eq_body(&self) -> TokenStream {
        let pair_arms: Vec<TokenStream> = self
            .arms
            .iter()
            .filter_map(|arm| {
                arm.pair_arm(
                    |left, right| quote_spanned!(left.span()=> *#left == *#right),
                    |left, right, rest| {
                        let equal = quote_spanned!(left.span()=> *#left == *#right);
                        quote!(#equal && #rest)
                    },
                )
            })
            .collect();
        match (self.arms.len(), pair_arms.is_empty()) {
            (0, _) => quote!(match *self {}),
            (1, true) => quote!(true),
            (1, false) => quote!(match (self, other) { #(#pair_arms)* }),
            (_, empty) => {
                let same_variant =
                    quote!(::core::mem::discriminant(self) == ::core::mem::discriminant(other));
                if empty {
                    same_variant
                } else {
                    quote!(#same_variant && match (self, other) { #(#pair_arms)* _ => true })
                }
            }
        }
    }

    /// Compares fields in order and returns at the first one not `equal`, variants by discriminant.
    fn order_body(&self, method: &TokenStream, equal: &TokenStream) -> TokenStream {
        let pair_arms: Vec<TokenStream> = self
            .arms
            .iter()
            .filter_map(|arm| {
                arm.pair_arm(
                    |left, right| quote_spanned!(left.span()=> #method(#left, #right)),
                    |left, right, rest| {
                        let compare = quote_spanned!(left.span()=> #method(#left, #right));
                        quote! {
                            match #compare {
                                #equal => #rest,
                                __cmp => __cmp,
                            }
                        }
                    },
                )
            })
            .collect();
        match (self.arms.len(), pair_arms.is_empty()) {
            (0, _) => quote!(match *self {}),
            (1, true) => equal.clone(),
            (1, false) => quote!(match (self, other) { #(#pair_arms)* }),
            (_, empty) => {
                let (discriminants, keys) = self.discriminants();
                let key_arms: Vec<TokenStream> = self
                    .arms
                    .iter()
                    .zip(keys)
                    .map(|(arm, key)| {
                        let path = &arm.path;
                        quote!(#path { .. } => #key,)
                    })
                    .collect();
                let by_discriminant = quote! {{
                    #discriminants
                    #method(&match self { #(#key_arms)* }, &match other { #(#key_arms)* })
                }};
                if empty {
                    by_discriminant
                } else {
                    quote! {
                        match (self, other) {
                            #(#pair_arms)*
                            _ => #by_discriminant,
                        }
                    }
                }
            }
        }
    }

    /// Bindings for explicit discriminants and the ordering key of every variant.
    fn discriminants(&self) -> (TokenStream, Vec<TokenStream>) {
        if self.arms.iter().all(|arm| arm.discriminant.is_none()) {
            let keys = (0..self.arms.len()).map(|index| quote!(#index)).collect();
            return (TokenStream::new(), keys);
        }
        let integer = self.integer.as_ref().map_or_else(
            || quote!(::core::primitive::isize),
            |integer| quote!(::core::primitive::#integer),
        );
        let names: Vec<Ident> = (0..self.arms.len())
            .map(|index| format_ident!("__discriminant_{index}"))
            .collect();
        let bindings = self.arms.iter().enumerate().map(|(index, arm)| {
            let name = &names[index];
            let value = match (arm.discriminant, index.checked_sub(1)) {
                (Some(value), _) => at_call_site(value.to_token_stream()),
                (None, None) => quote!(0),
                (None, Some(previous)) => {
                    let previous = &names[previous];
                    quote!(#previous + 1)
                }
            };
            quote!(let #name: #integer = #value;)
        });
        let bindings = quote!(#(#bindings)*);
        (
            bindings,
            names.iter().map(ToTokens::to_token_stream).collect(),
        )
    }

    fn debug_body(&self) -> TokenStream {
        self.match_self(|arm| {
            let bindings = arm.bindings("self");
            let pattern = arm.build(&bindings);
            let name = arm.name.unraw().to_string();
            // `&&` on the last field keeps an unsized last field printable, as in core.
            let values = bindings.iter().enumerate().map(|(index, binding)| {
                if index + 1 == bindings.len() {
                    quote_spanned!(binding.span()=> &#binding)
                } else {
                    binding.to_token_stream()
                }
            });
            let body = match arm.fields {
                _ if bindings.is_empty() => {
                    quote!(::core::fmt::Formatter::write_str(f, #name))
                }
                Fields::Named(fields) => {
                    let names = fields
                        .named
                        .iter()
                        .filter_map(|field| field.ident.as_ref())
                        .map(|ident| ident.unraw().to_string());
                    quote! {
                        ::core::fmt::Formatter::debug_struct(f, #name)
                            #(.field(#names, #values))*
                            .finish()
                    }
                }
                _ => quote! {
                    ::core::fmt::Formatter::debug_tuple(f, #name)
                        #(.field(#values))*
                        .finish()
                },
            };
            quote!(#pattern => #body,)
        })
    }
}

/// Gives a copied discriminant the derive's span, as lints already check it where the user wrote it.
///
/// `$crate` keeps its span, which names the crate of the macro that wrote it.
fn at_call_site(tokens: TokenStream) -> TokenStream {
    tokens
        .into_iter()
        .map(|token| match token {
            TokenTree::Group(group) => {
                let mut copy = Group::new(group.delimiter(), at_call_site(group.stream()));
                copy.set_span(Span::call_site());
                TokenTree::Group(copy)
            }
            TokenTree::Ident(ident) if ident == "$crate" => TokenTree::Ident(ident),
            mut token => {
                token.set_span(Span::call_site());
                token
            }
        })
        .collect()
}

/// Names a user's item at the derive's span, which keeps lints such as `deprecated` off the generated code.
fn at_call_site_ident(ident: &Ident) -> Ident {
    let mut ident = ident.clone();
    ident.set_span(Span::call_site());
    ident
}
