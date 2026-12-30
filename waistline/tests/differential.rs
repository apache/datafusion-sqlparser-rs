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

//! Every shape is declared twice, with core's derives and with waistline's, and the twins must agree.

#![deny(unused_parens)]

use core::fmt::Debug;

pub trait Family {
    type Item;
    type View<'a>;
}

pub trait Visitor<T> {}

/// Imported under a primitive's name next to derived types, which must still mean the primitive.
#[derive(Clone, PartialEq, Eq, PartialOrd, Ord, Debug)]
pub struct Shadow;

impl Shadow {
    pub const LOW: u8 = 3;
    pub const FIRST: isize = 1;
}

#[derive(Clone, PartialEq, Eq, PartialOrd, Ord, Debug)]
pub struct Strings;

impl Family for Strings {
    type Item = String;
    type View<'a> = &'a str;
}

macro_rules! twins {
    (total $test:ident: $ty:ty, { $($item:tt)* }, [$($value:expr),* $(,)?] $(,)?) => {
        mod $test {
            pub mod core_derives {
                #[derive(Clone, PartialEq, Eq, PartialOrd, Ord, Debug)]
                $($item)*

                pub fn values() -> Vec<$ty> {
                    vec![$($value),*]
                }
            }

            pub mod waistline_derives {
                #[derive(
                    waistline::Clone,
                    waistline::PartialEq,
                    Eq,
                    waistline::PartialOrd,
                    waistline::Ord,
                    waistline::Debug,
                )]
                $($item)*

                pub fn values() -> Vec<$ty> {
                    vec![$($value),*]
                }
            }
        }

        #[test]
        fn $test() {
            check_total(&$test::core_derives::values(), &$test::waistline_derives::values());
        }
    };
    (partial $test:ident: $ty:ty, { $($item:tt)* }, [$($value:expr),* $(,)?] $(,)?) => {
        mod $test {
            pub mod core_derives {
                #[derive(Clone, PartialEq, PartialOrd, Debug)]
                $($item)*

                pub fn values() -> Vec<$ty> {
                    vec![$($value),*]
                }
            }

            pub mod waistline_derives {
                #[derive(
                    waistline::Clone,
                    waistline::PartialEq,
                    waistline::PartialOrd,
                    waistline::Debug,
                )]
                $($item)*

                pub fn values() -> Vec<$ty> {
                    vec![$($value),*]
                }
            }
        }

        #[test]
        fn $test() {
            check_partial(&$test::core_derives::values(), &$test::waistline_derives::values());
        }
    };
}

fn check_partial<C, W>(core: &[C], waistline: &[W])
where
    C: Clone + PartialOrd + Debug,
    W: Clone + PartialOrd + Debug,
{
    assert_eq!(core.len(), waistline.len());
    for (left_core, left_waistline) in core.iter().zip(waistline) {
        assert_eq!(format!("{left_core:?}"), format!("{left_waistline:?}"));
        assert_eq!(format!("{left_core:#?}"), format!("{left_waistline:#?}"));
        let (clone_core, clone_waistline) = (left_core.clone(), left_waistline.clone());
        assert_eq!(format!("{clone_core:#?}"), format!("{clone_waistline:#?}"));
        assert_eq!(
            clone_core.partial_cmp(left_core),
            clone_waistline.partial_cmp(left_waistline),
            "clone of {left_core:?}",
        );
        for (right_core, right_waistline) in core.iter().zip(waistline) {
            assert_eq!(
                left_core == right_core,
                left_waistline == right_waistline,
                "{left_core:?} == {right_core:?}",
            );
            assert_eq!(
                left_core.partial_cmp(right_core),
                left_waistline.partial_cmp(right_waistline),
                "{left_core:?} partial_cmp {right_core:?}",
            );
        }
    }
}

fn check_total<C, W>(core: &[C], waistline: &[W])
where
    C: Clone + Ord + Debug,
    W: Clone + Ord + Debug,
{
    check_partial(core, waistline);
    for (left_core, left_waistline) in core.iter().zip(waistline) {
        for (right_core, right_waistline) in core.iter().zip(waistline) {
            assert_eq!(
                left_core.cmp(right_core),
                left_waistline.cmp(right_waistline),
                "{left_core:?} cmp {right_core:?}",
            );
        }
    }
}

twins!(total unit_struct: Unit, { pub struct Unit; }, [Unit]);

twins!(total braced_struct: Braced, { pub struct Braced {} }, [Braced {}]);

twins!(total empty_tuple_struct: EmptyTuple, { pub struct EmptyTuple(); }, [EmptyTuple()]);

twins!(
    total tuple_struct: Pair,
    { pub struct Pair(pub u8, pub String); },
    [Pair(1, "a".into()), Pair(1, "b".into()), Pair(2, "a".into()), Pair(0, "z".into())],
);

twins!(
    total named_struct: Named,
    {
        pub struct Named {
            pub id: u32,
            pub name: String,
            pub tags: Vec<String>,
        }
    },
    [
        Named { id: 1, name: "a".into(), tags: vec![] },
        Named { id: 1, name: "a".into(), tags: vec!["x".into()] },
        Named { id: 1, name: "b".into(), tags: vec![] },
        Named { id: 0, name: "z".into(), tags: vec!["y".into(), "x".into()] },
    ],
);

twins!(
    total mixed_enum: Mixed,
    {
        pub enum Mixed {
            Unit,
            Tuple(u8, String),
            Struct { id: u32, name: String },
            Other,
        }
    },
    [
        Mixed::Unit,
        Mixed::Tuple(1, "a".into()),
        Mixed::Tuple(1, "b".into()),
        Mixed::Tuple(0, "b".into()),
        Mixed::Struct { id: 2, name: "a".into() },
        Mixed::Struct { id: 2, name: String::new() },
        Mixed::Other,
    ],
);

twins!(
    total single_variant: Single,
    { pub enum Single { Only(String) } },
    [Single::Only("a".into()), Single::Only("b".into())],
);

twins!(
    total recursive_enum: Tree,
    {
        pub enum Tree {
            Leaf(i64),
            Node(Box<Tree>, Vec<Tree>),
            Labelled { label: String, children: Vec<Tree> },
        }
    },
    [
        Tree::Leaf(-1),
        Tree::Leaf(3),
        Tree::Node(Box::new(Tree::Leaf(1)), vec![]),
        Tree::Node(Box::new(Tree::Leaf(1)), vec![Tree::Leaf(2), Tree::Leaf(1)]),
        Tree::Node(
            Box::new(Tree::Node(Box::new(Tree::Leaf(0)), vec![Tree::Leaf(5)])),
            vec![Tree::Labelled { label: "inner".into(), children: vec![] }],
        ),
        Tree::Labelled { label: "a".into(), children: vec![Tree::Leaf(7)] },
        Tree::Labelled { label: "a".into(), children: vec![] },
    ],
);

twins!(
    total generic_projection: Holder<crate::Strings>,
    {
        pub struct Holder<F: crate::Family> {
            pub item: F::Item,
            pub items: Vec<<F as crate::Family>::Item>,
            pub family: Option<F>,
        }
    },
    [
        Holder { item: "a".into(), items: vec![], family: None },
        Holder { item: "a".into(), items: vec!["b".into()], family: Some(crate::Strings) },
        Holder { item: "b".into(), items: vec![], family: Some(crate::Strings) },
    ],
);

twins!(
    total higher_ranked_projection: Views<crate::Strings>,
    {
        pub struct Views<F: crate::Family> {
            pub name: String,
            pub reader: core::marker::PhantomData<for<'a> fn(F::View<'a>)>,
            pub visitor: core::marker::PhantomData<dyn for<'a> crate::Visitor<F::View<'a>>>,
        }
    },
    [
        Views { name: "a".into(), reader: core::marker::PhantomData, visitor: core::marker::PhantomData },
        Views { name: "b".into(), reader: core::marker::PhantomData, visitor: core::marker::PhantomData },
    ],
);

twins!(
    total generic_enum: Either<u8, String>,
    { pub enum Either<L, R> { Left(L), Right(R) } },
    [Either::Left(1), Either::Left(0), Either::Right("a".into()), Either::Right(String::new())],
);

twins!(
    total lifetime_and_const: Window<'static, 2>,
    {
        pub struct Window<'a, const N: usize> {
            pub data: &'a [u8; N],
            pub name: String,
        }
    },
    [
        Window { data: &[1, 2], name: "a".into() },
        Window { data: &[1, 2], name: "b".into() },
        Window { data: &[0, 9], name: "a".into() },
    ],
);

twins!(
    total raw_identifiers: Raw,
    {
        pub struct Raw {
            pub r#type: String,
            pub r#match: u8,
        }
    },
    [
        Raw { r#type: "a".into(), r#match: 1 },
        Raw { r#type: "a".into(), r#match: 0 },
        Raw { r#type: "b".into(), r#match: 0 },
    ],
);

twins!(
    total raw_identifier_variant_fields: Keyword,
    {
        pub enum Keyword {
            Pair { r#type: String, r#in: u8 },
            Bare(String),
        }
    },
    [
        Keyword::Pair { r#type: "a".into(), r#in: 1 },
        Keyword::Pair { r#type: "a".into(), r#in: 2 },
        Keyword::Bare("a".into()),
    ],
);

twins!(
    total explicit_discriminants: Ranked,
    {
        #[repr(u8)]
        pub enum Ranked {
            High(String) = 9,
            Low(u8) = 1,
            Middle = 5,
            Next,
        }
    },
    [
        Ranked::High("a".into()),
        Ranked::High("b".into()),
        Ranked::Low(3),
        Ranked::Low(2),
        Ranked::Middle,
        Ranked::Next,
    ],
);

twins!(
    total negative_discriminants: Signed,
    {
        #[repr(i8)]
        pub enum Signed {
            Negative(u8) = -1,
            Zero(u8) = 0,
            Lowest = -5,
            AfterLowest,
        }
    },
    [Signed::Negative(1), Signed::Zero(0), Signed::Zero(1), Signed::Lowest, Signed::AfterLowest],
);

twins!(
    total fieldless_discriminants: Code,
    { pub enum Code { Start, A = 3, B = 1, C, Top = 1 << 20, Bottom = -7 } },
    [Code::Start, Code::A, Code::B, Code::C, Code::Top, Code::Bottom],
);

twins!(
    total linted_discriminants: Linted,
    {
        #[repr(u8)]
        pub enum Linted {
            Parenthesized(String) = (5),
            Sum(u8) = 1 + 2,
        }
    },
    [Linted::Parenthesized("a".into()), Linted::Sum(1), Linted::Sum(0)],
);

twins!(
    total shadowed_primitives: Shadowed,
    {
        #[repr(u8)]
        pub enum Shadowed {
            Low(String) = u8::LOW,
            High { flag: core::primitive::bool, marker: bool } = 1,
        }

        pub use crate::Shadow as u8;
        pub use crate::Shadow as bool;
    },
    [
        Shadowed::Low("a".into()),
        Shadowed::High { flag: true, marker: crate::Shadow },
        Shadowed::High { flag: false, marker: crate::Shadow },
    ],
);

twins!(
    total shadowed_isize: Ranks,
    {
        pub enum Ranks {
            Second = 2,
            First = isize::FIRST,
        }

        pub use crate::Shadow as isize;
    },
    [Ranks::Second, Ranks::First],
);

twins!(
    total expression_in_type: Buffer,
    {
        pub struct Buffer {
            pub bytes: [core::primitive::u8; {
                const LEN: usize = 2;
                LEN
            }],
        }
    },
    [Buffer { bytes: [1, 2] }, Buffer { bytes: [0, 9] }],
);

twins!(
    total self_discriminant: Selfish,
    {
        #[repr(u8)]
        pub enum Selfish {
            Above(String) = Self::BASE + 2,
            Base(String) = Self::BASE,
            Below(String),
        }

        impl Selfish {
            const BASE: u8 = 4;
        }
    },
    [Selfish::Above("a".into()), Selfish::Base("a".into()), Selfish::Base("b".into()), Selfish::Below("a".into())],
);

mod foreign_discriminants {
    pub mod core_derives {
        waistline_foreign::ranked!(Ranked, Clone, PartialEq, Eq, PartialOrd, Ord, Debug);

        pub fn values() -> Vec<Ranked> {
            vec![Ranked::High(0), Ranked::Low(1), Ranked::Low(0)]
        }
    }

    pub mod waistline_derives {
        waistline_foreign::ranked!(
            Ranked,
            waistline::Clone,
            waistline::PartialEq,
            Eq,
            waistline::PartialOrd,
            waistline::Ord,
            waistline::Debug
        );

        pub fn values() -> Vec<Ranked> {
            vec![Ranked::High(0), Ranked::Low(1), Ranked::Low(0)]
        }
    }
}

#[test]
fn foreign_discriminants() {
    check_total(
        &foreign_discriminants::core_derives::values(),
        &foreign_discriminants::waistline_derives::values(),
    );
}

twins!(
    total unsigned_fieldless_discriminants: Wide,
    { #[repr(u8)] pub enum Wide { Top = 255, Bottom = 0 } },
    [Wide::Top, Wide::Bottom],
);

twins!(
    partial float_struct: Measure,
    {
        pub struct Measure {
            pub label: String,
            pub value: f64,
        }
    },
    [
        Measure { label: "a".into(), value: 1.0 },
        Measure { label: "a".into(), value: f64::NAN },
        Measure { label: "a".into(), value: -0.0 },
        Measure { label: "a".into(), value: 0.0 },
        Measure { label: "b".into(), value: f64::NAN },
    ],
);

twins!(
    partial float_enum: Reading,
    {
        pub enum Reading {
            Value(f64),
            Pair(f64, f64),
            Missing,
        }
    },
    [
        Reading::Value(1.0),
        Reading::Value(f64::NAN),
        Reading::Pair(f64::NAN, 1.0),
        Reading::Pair(1.0, f64::NAN),
        Reading::Pair(1.0, 2.0),
        Reading::Missing,
    ],
);

mod unsized_tail {
    pub mod core_derives {
        #[derive(PartialEq, PartialOrd, Debug)]
        pub struct Tail<T: ?Sized> {
            pub len: u8,
            pub rest: T,
        }
    }

    pub mod waistline_derives {
        #[derive(waistline::PartialEq, waistline::PartialOrd, waistline::Debug)]
        pub struct Tail<T: ?Sized> {
            pub len: u8,
            pub rest: T,
        }
    }
}

#[test]
fn unsized_tail() {
    use unsized_tail::{core_derives, waistline_derives};
    let core: [&core_derives::Tail<[u8]>; 3] = [
        &core_derives::Tail {
            len: 2,
            rest: [1, 2],
        },
        &core_derives::Tail { len: 1, rest: [1] },
        &core_derives::Tail {
            len: 2,
            rest: [0, 7],
        },
    ];
    let waistline: [&waistline_derives::Tail<[u8]>; 3] = [
        &waistline_derives::Tail {
            len: 2,
            rest: [1, 2],
        },
        &waistline_derives::Tail { len: 1, rest: [1] },
        &waistline_derives::Tail {
            len: 2,
            rest: [0, 7],
        },
    ];
    for (left_core, left_waistline) in core.iter().zip(&waistline) {
        assert_eq!(format!("{left_core:#?}"), format!("{left_waistline:#?}"));
        for (right_core, right_waistline) in core.iter().zip(&waistline) {
            assert_eq!(left_core == right_core, left_waistline == right_waistline);
            assert_eq!(
                left_core.partial_cmp(right_core),
                left_waistline.partial_cmp(right_waistline),
            );
        }
    }
}

#[derive(
    waistline::Clone,
    waistline::PartialEq,
    Eq,
    waistline::PartialOrd,
    waistline::Ord,
    waistline::Debug,
)]
pub enum Never {}

#[test]
fn empty_enum_implements_every_trait() {
    fn implements<T: Clone + Ord + Debug>() {}
    implements::<Never>();
}

/// Clippy accepts core's `Hash` and `Ord` next to waistline's `PartialEq` and `PartialOrd` only on derived impls.
#[derive(waistline::Clone, waistline::PartialEq, Eq, Hash, waistline::PartialOrd, Ord)]
pub struct CoreHashAndOrd(String);

/// Clippy accepts core's `Copy` next to waistline's `Clone` only on a derived impl.
#[derive(waistline::Clone, Copy)]
pub struct CoreCopy(u8);

/// Clippy accepts core's `PartialOrd` next to waistline's `Ord` only on derived impls.
#[derive(Clone, PartialEq, Eq, PartialOrd, waistline::Ord)]
pub struct CorePartialOrd(String);

#[test]
fn mixed_derives_agree() {
    use std::hash::BuildHasher;

    fn duplicate<T: Clone>(value: &T) -> T {
        value.clone()
    }

    let hasher = std::collections::hash_map::RandomState::new();
    let (left, right) = (CoreHashAndOrd("a".into()), CoreHashAndOrd("a".into()));
    assert!(left == right.clone());
    assert_eq!(hasher.hash_one(&left), hasher.hash_one(&right));
    assert_eq!(left.partial_cmp(&right), Some(left.cmp(&right)));

    let (low, high) = (CorePartialOrd("a".into()), CorePartialOrd("b".into()));
    assert_eq!(low.partial_cmp(&high), Some(low.cmp(&high)));
    let copy = CoreCopy(1);
    assert_eq!(duplicate(&copy).0, copy.0);
}
