// Copyright 2026 RustFS Team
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

#[cfg(test)]
pub(crate) use rustfs_vector_lance::fault_test;
pub(crate) use rustfs_vector_lance::{filter, lance, model};

pub(crate) mod access_core;
pub(crate) mod engine;
pub(crate) mod pagination;
pub(crate) mod protocol;
#[cfg(test)]
mod protocol_access_tests;
pub(crate) mod service;
