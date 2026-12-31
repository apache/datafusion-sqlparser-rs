#!/bin/bash
#
# Licensed to the Apache Software Foundation (ASF) under one
# or more contributor license agreements.  See the NOTICE file
# distributed with this work for additional information
# regarding copyright ownership.  The ASF licenses this file
# to you under the Apache License, Version 2.0 (the
# "License"); you may not use this file except in compliance
# with the License.  You may obtain a copy of the License at
#
#   http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing,
# software distributed under the License is distributed on an
# "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
# KIND, either express or implied.  See the License for the
# specific language governing permissions and limitations
# under the License.

set -euo pipefail

revision=5a8a3855a626bb15c1a9a37e0ce08f6f01b574aa
sha256=3472308a48439937b48923bb7f572b3d53c4da54dced980f8e0cd02f49b0ee58
url="https://raw.githubusercontent.com/LucaCappelletti94/sql_ast_benchmark/$revision/datasets.tar.zst"

corpus="$(dirname "$0")/corpus"
mkdir -p "$corpus"
archive="$corpus/datasets.tar.zst"

curl -sSfL -o "$archive" "$url"
echo "$sha256  $archive" | sha256sum -c --quiet
rm -rf "$corpus/datasets"
tar --zstd -xf "$archive" -C "$corpus"
rm "$archive"
