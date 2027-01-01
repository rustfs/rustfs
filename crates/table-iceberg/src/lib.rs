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

use std::{
    collections::{BTreeMap, BTreeSet},
    num::NonZeroUsize,
    sync::Arc,
};

use bytes::Bytes;
use rustfs_table_catalog::*;
pub(crate) use rustfs_table_catalog::{identifier, store};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
#[cfg(test)]
use std::time::Duration as StdDuration;
use time::{Duration, OffsetDateTime};
use uuid::Uuid;

#[cfg(test)]
pub(crate) mod catalog_test_support {
    pub(crate) use crate::test_support::*;
    pub(crate) use rustfs_table_catalog::test_support::*;
}

mod backup;
mod backup_operations;
mod cleanup;
mod cleanup_metadata;
mod commit;
mod graph_proof;
mod maintenance;
mod manifest;
mod metadata;
#[cfg(any(test, feature = "test-support"))]
pub mod test_support;
mod validation;

pub use backup::*;
pub use backup_operations::*;
pub use cleanup::*;
pub use commit::*;
pub use graph_proof::*;
pub use maintenance::*;
pub use manifest::*;
pub use metadata::*;
pub use validation::*;

pub const TABLE_METADATA_DIGEST_REQUIREMENT_TYPE: &str = "assert-rustfs-metadata-sha256";
pub const TABLE_MANIFEST_AVRO_MAX_SIZE: usize = 128 * 1024 * 1024;
pub const TABLE_MANIFEST_AVRO_MAX_DECODED_SIZE: usize = 128 * 1024 * 1024;
pub const TABLE_MANIFEST_AVRO_MAX_RECORDS: usize = 1_000_000;
pub const TABLE_MANIFEST_AVRO_MAX_HEADER_ENTRIES: usize = 1_024;
pub const TABLE_COMMIT_MAX_MANIFESTS: usize = 10_000;
pub const TABLE_COMMIT_MAX_MANIFEST_TRAVERSALS: usize = 20_000;
pub const TABLE_COMMIT_MAX_AVRO_BYTES: usize = 512 * 1024 * 1024;
pub const TABLE_COMMIT_MAX_FILE_REFERENCES: usize = 1_000_000;
pub const TABLE_COMMIT_MAX_STATISTICS_OBJECTS: usize = 1_024;
pub const TABLE_COMMIT_MAX_STATISTICS_BYTES: usize = 512 * 1024 * 1024;
pub const TABLE_COMPACTION_MAX_STORED_BYTES: usize = 512 * 1024 * 1024;
pub const TABLE_COMPACTION_MAX_DECODED_BYTES: usize = 512 * 1024 * 1024;
pub const TABLE_STATISTICS_FILE_MAX_SIZE: usize = 128 * 1024 * 1024;
pub const TABLE_COMMIT_OBJECT_VALIDATION_CONCURRENCY: usize = 16;
pub const ICEBERG_MAIN_REF: &str = "main";
pub const ICEBERG_METADATA_PREVIOUS_VERSIONS_MAX_PROPERTY: &str = "write.metadata.previous-versions-max";
pub const ICEBERG_METADATA_PREVIOUS_VERSIONS_MAX_DEFAULT: usize = 100;
pub const ICEBERG_METADATA_DELETE_AFTER_COMMIT_ENABLED_PROPERTY: &str = "write.metadata.delete-after-commit.enabled";
pub const ICEBERG_METADATA_DELETE_AFTER_COMMIT_ENABLED_DEFAULT: bool = false;
pub const ICEBERG_MIN_SNAPSHOTS_TO_KEEP_PROPERTY: &str = "history.expire.min-snapshots-to-keep";
pub const ICEBERG_MAX_SNAPSHOT_AGE_MS_PROPERTY: &str = "history.expire.max-snapshot-age-ms";
pub const ICEBERG_MAX_REF_AGE_MS_PROPERTY: &str = "history.expire.max-ref-age-ms";
pub const ICEBERG_REF_MIN_SNAPSHOTS_TO_KEEP_FIELD: &str = "min-snapshots-to-keep";
pub const ICEBERG_REF_MAX_SNAPSHOT_AGE_MS_FIELD: &str = "max-snapshot-age-ms";
pub const ICEBERG_REF_MAX_REF_AGE_MS_FIELD: &str = "max-ref-age-ms";

fn invalid(message: impl Into<String>) -> TableCatalogStoreError {
    TableCatalogStoreError::Invalid(message.into())
}

#[cfg(test)]
mod tests;
