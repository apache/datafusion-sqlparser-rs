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

use shapes::{CoreLarge, WaistlineLarge};

fn main() {
    let label = std::env::args().nth(1).unwrap_or_default();
    let core = CoreLarge::Leaf(label.clone());
    let waistline = WaistlineLarge::Leaf(label);
    println!("{:?}", first::core_calls(&core, &CoreLarge::Empty));
    println!("{:?}", second::core_calls(&CoreLarge::Empty, &core));
    println!("{:?}", first::waistline_calls(&waistline, &WaistlineLarge::Empty));
    println!("{:?}", second::waistline_calls(&WaistlineLarge::Empty, &waistline));
}
