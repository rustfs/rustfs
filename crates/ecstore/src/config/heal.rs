// Copyright 2024 RustFS Team
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

use super::kv;
use rustfs_config::server_config::KVS;
use rustfs_config::{DEFAULT_HEAL_BITROT_CYCLE_SECS, HEAL_BITROT_CYCLE};
use std::sync::LazyLock;

pub static DEFAULT_KVS: LazyLock<KVS> =
    LazyLock::new(|| KVS(vec![kv(HEAL_BITROT_CYCLE, DEFAULT_HEAL_BITROT_CYCLE_SECS.to_string(), false)]));
