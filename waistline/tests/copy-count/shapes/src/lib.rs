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

//! The same large recursive enum with core's derives and with waistline's.

macro_rules! large_enum {
    ($name:ident, $($derive:tt)*) => {
        #[derive($($derive)*)]
        pub enum $name {
            Leaf(String),
            Number(u64),
            Pair(String, Vec<u32>),
            Node { label: String, children: Vec<$name> },
            Boxed(Box<$name>),
            Named { name: String, aliases: Vec<String>, weight: u64 },
            Optional(Option<Box<$name>>, Option<String>),
            Table { columns: Vec<String>, rows: Vec<Vec<String>> },
            Call { function: String, arguments: Vec<$name>, distinct: bool },
            Range { low: Box<$name>, high: Box<$name>, inclusive: bool },
            Text(String, String, String),
            Empty,
        }
    };
}

large_enum!(CoreLarge, Clone, PartialEq, Eq, PartialOrd, Ord, Debug);
large_enum!(
    WaistlineLarge,
    waistline::Clone,
    waistline::PartialEq,
    Eq,
    waistline::PartialOrd,
    waistline::Ord,
    waistline::Debug
);
