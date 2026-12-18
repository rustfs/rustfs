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

pub(crate) use rustfs_table_catalog::*;
pub(crate) use rustfs_table_iceberg::*;

#[cfg(test)]
pub(crate) mod test_support {
    pub(crate) use rustfs_table_catalog::test_support::*;
    pub(crate) use rustfs_table_iceberg::test_support::*;
}

#[cfg(test)]
#[path = "table_catalog/vector_retirement_app_tests.rs"]
mod retirement_app_tests;

#[cfg(test)]
#[path = "table_catalog/maintenance_tests.rs"]
mod maintenance;

#[cfg(test)]
#[path = "table_catalog/store_tests.rs"]
mod store;

#[cfg(test)]
#[path = "table_catalog/tests.rs"]
mod tests;
