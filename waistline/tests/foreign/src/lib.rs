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

//! A macro from another crate whose enum names its discriminants through `$crate`.

pub const BASE: u8 = 4;

#[macro_export]
macro_rules! ranked {
    ($name:ident, $($derive:tt)*) => {
        #[derive($($derive)*)]
        #[repr(u8)]
        pub enum $name {
            High(u8) = $crate::BASE + 1,
            Low(u8) = $crate::BASE,
        }
    };
}
