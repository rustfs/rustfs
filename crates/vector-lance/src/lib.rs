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

//! Lance S3 Vectors storage engine and shared vector engine contracts.

use rustfs_storage_api as storage_contracts;

#[cfg(any(test, feature = "test-support"))]
pub mod fault_test;
pub mod filter;
pub mod lance;
pub mod model;

pub(crate) mod storage_api {
    pub(crate) mod vector {
        #[cfg(test)]
        pub(crate) use super::super::storage_contracts::bucket::{
            AccountNamespaceId, BucketIncarnation, BucketPublicName, StorageBucketId,
        };
        #[cfg(test)]
        pub(crate) use super::super::storage_contracts::bucket::{BucketHandle, BucketKind, ManagedTableId};
        pub(crate) use super::super::storage_contracts::bucket::{
            BucketIdentityError, ManagedObjectAccess, ManagedObjectOperation,
        };
    }
}

pub(crate) use rustfs_table_catalog as table_catalog;
