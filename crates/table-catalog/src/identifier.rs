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

use super::*;
use futures::future::BoxFuture;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CatalogName(String);

impl CatalogName {
    pub fn parse(value: impl Into<String>) -> Result<Self, CatalogIdentifierError> {
        let value = value.into();
        if value.is_empty() {
            return Err(CatalogIdentifierError::Empty);
        }
        if value.len() > IdentifierSegment::MAX_LEN {
            return Err(CatalogIdentifierError::TooLong {
                max: IdentifierSegment::MAX_LEN,
            });
        }
        if matches!(value.as_str(), "." | "..") || value.chars().any(|ch| ch.is_control() || matches!(ch, '/' | '\\' | '%')) {
            return Err(CatalogIdentifierError::InvalidCharacter);
        }
        Ok(Self(value))
    }

    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl From<&IdentifierSegment> for CatalogName {
    fn from(value: &IdentifierSegment) -> Self {
        Self(value.as_str().to_string())
    }
}

impl AsRef<str> for CatalogName {
    fn as_ref(&self) -> &str {
        self.as_str()
    }
}

/// Validated S3 Vectors index-name prefix that can match at least one valid index name.
///
/// Valid S3 Vectors index names are `3..=63` ASCII bytes matching
/// `[a-z0-9][a-z0-9-.]{1,61}[a-z0-9]`. Any prefix capable of matching at least one valid
/// index name is therefore `1..=63` bytes starting with `[a-z0-9]`, containing only
/// `[a-z0-9-.]`, and ending with `[a-z0-9]` when already 63 bytes long.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct VectorIndexNamePrefix(String);

impl VectorIndexNamePrefix {
    pub const MAX_LEN: usize = 63;

    pub fn try_new(value: impl Into<String>) -> Option<Self> {
        let value = value.into();
        let alphanumeric = |byte: u8| byte.is_ascii_lowercase() || byte.is_ascii_digit();
        let bytes = value.as_bytes();
        if bytes.is_empty()
            || bytes.len() > Self::MAX_LEN
            || !bytes.first().copied().is_some_and(alphanumeric)
            || (bytes.len() == Self::MAX_LEN && !bytes.last().copied().is_some_and(alphanumeric))
            || !bytes.iter().all(|byte| alphanumeric(*byte) || *byte == b'-' || *byte == b'.')
        {
            return None;
        }
        Some(Self(value))
    }

    pub fn as_str(&self) -> &str {
        &self.0
    }

    pub fn matches(&self, index_name: &str) -> bool {
        index_name.starts_with(&self.0)
    }

    /// Computes the exclusive lexicographical upper bound for `format!("{table_entries_prefix}{self}")`.
    pub fn exclusive_upper_bound_for_object_prefix(&self, table_entries_prefix: &str) -> String {
        let mut combined = Vec::with_capacity(table_entries_prefix.len() + self.0.len());
        combined.extend_from_slice(table_entries_prefix.as_bytes());
        combined.extend_from_slice(self.0.as_bytes());
        if let Some(last) = combined.last_mut() {
            *last = last.saturating_add(1);
        }
        String::from_utf8(combined).expect("incrementing [a-z0-9-.] remains 7-bit ASCII")
    }
}

impl AsRef<str> for VectorIndexNamePrefix {
    fn as_ref(&self) -> &str {
        self.as_str()
    }
}

/// Validated `ListIndexes` prefix filter passed into Vector Catalog pagination.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum VectorIndexListPrefix {
    /// Prefix can match valid S3 Vectors index names and maps directly to an ordered key sub-range.
    Match(VectorIndexNamePrefix),
    /// Prefix satisfies protocol length bounds (`1..=63` chars) but cannot match any valid index name.
    Unmatchable,
}

impl VectorIndexListPrefix {
    pub fn from_requested(value: &str) -> TableCatalogStoreResult<Self> {
        let char_len = value.chars().count();
        if !(1..=VectorIndexNamePrefix::MAX_LEN).contains(&char_len) {
            return Err(TableCatalogStoreError::Invalid(format!(
                "Vector index list prefix length must be between 1 and {}",
                VectorIndexNamePrefix::MAX_LEN
            )));
        }
        Ok(match VectorIndexNamePrefix::try_new(value) {
            Some(prefix) => Self::Match(prefix),
            None => Self::Unmatchable,
        })
    }
}

impl AsRef<str> for IdentifierSegment {
    fn as_ref(&self) -> &str {
        self.as_str()
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct IdentifierSegment(String);

impl IdentifierSegment {
    pub const MAX_LEN: usize = 64;

    pub fn parse(value: impl Into<String>) -> Result<Self, CatalogIdentifierError> {
        let value = value.into();
        validate_identifier_segment(&value)?;
        Ok(Self(value))
    }

    pub fn as_str(&self) -> &str {
        &self.0
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Namespace {
    segments: Vec<IdentifierSegment>,
}

impl Namespace {
    pub const MAX_LEN: usize = 512;

    pub fn parse(value: &str) -> Result<Self, CatalogIdentifierError> {
        if value.len() > Self::MAX_LEN {
            return Err(CatalogIdentifierError::NamespaceTooLong { max: Self::MAX_LEN });
        }
        Self::from_segments(value.split('.').map(str::to_string).collect())
    }

    pub fn from_segments(values: Vec<String>) -> Result<Self, CatalogIdentifierError> {
        if values.is_empty() {
            return Err(CatalogIdentifierError::Empty);
        }
        let value_len = values
            .iter()
            .try_fold(values.len().saturating_sub(1), |length, value| length.checked_add(value.len()))
            .ok_or(CatalogIdentifierError::NamespaceTooLong { max: Self::MAX_LEN })?;
        if value_len > Self::MAX_LEN {
            return Err(CatalogIdentifierError::NamespaceTooLong { max: Self::MAX_LEN });
        }

        let segments = values
            .into_iter()
            .map(IdentifierSegment::parse)
            .collect::<Result<Vec<_>, _>>()?;
        Ok(Self { segments })
    }

    pub fn segments(&self) -> &[IdentifierSegment] {
        &self.segments
    }

    pub fn storage_id(&self) -> String {
        self.segments
            .iter()
            .map(IdentifierSegment::as_str)
            .collect::<Vec<_>>()
            .join("/")
    }

    pub fn public_name(&self) -> String {
        self.segments
            .iter()
            .map(IdentifierSegment::as_str)
            .collect::<Vec<_>>()
            .join(".")
    }
}

#[cfg(any(test, feature = "test-support"))]
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TableIdentifier {
    warehouse: IdentifierSegment,
    namespace: Namespace,
    name: IdentifierSegment,
}

#[cfg(any(test, feature = "test-support"))]
impl TableIdentifier {
    pub fn new(warehouse: IdentifierSegment, namespace: Namespace, name: IdentifierSegment) -> Self {
        Self {
            warehouse,
            namespace,
            name,
        }
    }

    pub fn warehouse(&self) -> &IdentifierSegment {
        &self.warehouse
    }

    pub fn namespace(&self) -> &Namespace {
        &self.namespace
    }

    pub fn name(&self) -> &IdentifierSegment {
        &self.name
    }
}

#[cfg(any(test, feature = "test-support"))]
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TablePathResolver {
    reserved_prefix: &'static str,
}

#[cfg(any(test, feature = "test-support"))]
impl Default for TablePathResolver {
    fn default() -> Self {
        Self {
            reserved_prefix: TABLE_RESERVED_PREFIX,
        }
    }
}

#[cfg(any(test, feature = "test-support"))]
impl TablePathResolver {
    pub fn current_pointer_path(&self, table: &TableIdentifier) -> String {
        format!("{}/{}", self.table_root(table), CURRENT_POINTER_FILE)
    }

    pub fn metadata_dir_path(&self, table: &TableIdentifier) -> String {
        format!("{}/{}", self.table_root(table), METADATA_DIR)
    }

    pub fn metadata_file_path(&self, table: &TableIdentifier, metadata_file_name: &str) -> String {
        format!("{}/{}", self.metadata_dir_path(table), metadata_file_name)
    }

    fn table_root(&self, table: &TableIdentifier) -> String {
        format!(
            "{}/{}/{}/{}/{}/{}/{}",
            self.reserved_prefix,
            WAREHOUSE_ROOT,
            table.warehouse().as_str(),
            NAMESPACE_ROOT,
            table.namespace().storage_id(),
            TABLE_ROOT,
            table.name().as_str()
        )
    }
}

pub fn is_reserved_table_object_key(object_key: &str) -> bool {
    let normalized = object_key.trim_start_matches('/');
    normalized == TABLE_RESERVED_PREFIX
        || normalized
            .strip_prefix(TABLE_RESERVED_PREFIX)
            .is_some_and(|rest| rest.starts_with('/'))
}

pub fn default_namespace_root_prefix() -> String {
    format!(
        "{}/{}/{}/{}/",
        TABLE_RESERVED_PREFIX, WAREHOUSE_ROOT, DEFAULT_WAREHOUSE_ID, NAMESPACE_ROOT
    )
}

#[cfg(any(test, feature = "test-support"))]
pub fn default_namespace_marker_path(namespace: &Namespace) -> String {
    format!("{}{}/{}", default_namespace_root_prefix(), namespace.storage_id(), NAMESPACE_MARKER_FILE)
}

pub fn default_table_root_prefix(namespace: &Namespace) -> String {
    format!("{}{}/{}/", default_namespace_root_prefix(), namespace.storage_id(), TABLE_ROOT)
}

pub fn default_table_publication_lock_path(namespace: &Namespace, table: &IdentifierSegment) -> String {
    format!("{}{}/publication.lock", default_table_root_prefix(namespace), table.as_str())
}

pub fn default_table_bucket_publication_lock_path() -> String {
    rustfs_common::table_catalog::TABLE_BUCKET_PUBLICATION_LOCK_PATH.to_string()
}

#[cfg(any(test, feature = "test-support"))]
pub fn default_table_marker_path(namespace: &Namespace, table: &IdentifierSegment) -> String {
    format!("{}{}/{}", default_table_root_prefix(namespace), table.as_str(), TABLE_MARKER_FILE)
}

pub fn default_table_metadata_dir_path(namespace: &Namespace, table: &IdentifierSegment) -> String {
    format!("{}{}/{}", default_table_root_prefix(namespace), table.as_str(), METADATA_DIR)
}

pub fn default_table_data_dir_path(namespace: &Namespace, table: &IdentifierSegment) -> String {
    format!("{}{}/{}", default_table_root_prefix(namespace), table.as_str(), DATA_DIR)
}

pub fn default_table_delete_dir_path(namespace: &Namespace, table: &IdentifierSegment) -> String {
    format!("{}{}/{}", default_table_root_prefix(namespace), table.as_str(), DELETE_DIR)
}

pub fn default_view_root_prefix(namespace: &Namespace) -> String {
    format!("{}{}/{}/", default_namespace_root_prefix(), namespace.storage_id(), VIEW_ROOT)
}

pub fn default_view_metadata_dir_path(namespace: &Namespace, view: &IdentifierSegment) -> String {
    format!("{}{}/{}", default_view_root_prefix(namespace), view.as_str(), METADATA_DIR)
}

pub fn default_view_metadata_file_path(namespace: &Namespace, view: &IdentifierSegment, metadata_file_name: &str) -> String {
    format!("{}/{}", default_view_metadata_dir_path(namespace, view), metadata_file_name)
}

pub fn default_table_metadata_file_path(namespace: &Namespace, table: &IdentifierSegment, metadata_file_name: &str) -> String {
    format!("{}/{}", default_table_metadata_dir_path(namespace, table), metadata_file_name)
}

#[cfg(any(test, feature = "test-support"))]
pub fn default_table_current_pointer_path(namespace: &Namespace, table: &IdentifierSegment) -> String {
    format!("{}{}/{}", default_table_root_prefix(namespace), table.as_str(), CURRENT_POINTER_FILE)
}

#[cfg(any(test, feature = "test-support"))]
pub fn default_table_lifecycle_path(namespace: &Namespace, table: &IdentifierSegment) -> String {
    format!("{}{}/{}", default_table_root_prefix(namespace), table.as_str(), LIFECYCLE_FILE)
}

#[cfg(any(test, feature = "test-support"))]
pub fn namespace_name_from_marker_path(object_key: &str) -> Option<String> {
    let prefix = default_namespace_root_prefix();
    let suffix = format!("/{NAMESPACE_MARKER_FILE}");

    object_key
        .strip_prefix(prefix.as_str())
        .and_then(|value| value.strip_suffix(suffix.as_str()))
        .filter(|value| !value.is_empty())
        .map(|value| value.replace('/', "."))
}

#[cfg(any(test, feature = "test-support"))]
pub fn table_name_from_marker_path(namespace: &Namespace, object_key: &str) -> Option<String> {
    let prefix = default_table_root_prefix(namespace);
    let suffix = format!("/{TABLE_MARKER_FILE}");

    object_key
        .strip_prefix(prefix.as_str())
        .and_then(|value| value.strip_suffix(suffix.as_str()))
        .filter(|value| !value.is_empty() && !value.contains('/'))
        .map(ToString::to_string)
}

pub fn metadata_location_from_metadata_file_path(
    namespace: &Namespace,
    table: &IdentifierSegment,
    object_key: &str,
) -> Option<String> {
    let prefix = format!("{}/", default_table_metadata_dir_path(namespace, table));

    object_key
        .strip_prefix(prefix.as_str())
        .filter(|value| is_valid_table_metadata_file_name(value))
        .map(|_| object_key.to_string())
}

pub fn table_identity_from_metadata_object_key(object_key: &str) -> Option<(Namespace, IdentifierSegment)> {
    let namespace_root = default_namespace_root_prefix();
    let relative = object_key.strip_prefix(&namespace_root)?;
    let (namespace_storage_id, table_path) = relative.rsplit_once(&format!("/{TABLE_ROOT}/"))?;
    let namespace = Namespace::from_segments(namespace_storage_id.split('/').map(str::to_string).collect()).ok()?;
    let (table_name, metadata_file_name) = table_path.split_once(&format!("/{METADATA_DIR}/"))?;
    let table = IdentifierSegment::parse(table_name).ok()?;
    if !is_valid_table_metadata_file_name(metadata_file_name) {
        return None;
    }
    Some((namespace, table))
}

fn table_metadata_dir_from_object_key(object_key: &str) -> Option<String> {
    let namespace_root = default_namespace_root_prefix();
    let relative = object_key.strip_prefix(&namespace_root)?;
    let (namespace_storage_id, table_path) = relative.rsplit_once(&format!("/{TABLE_ROOT}/"))?;
    Namespace::from_segments(namespace_storage_id.split('/').map(str::to_string).collect()).ok()?;
    let (table_name, metadata_file_name) = table_path.split_once(&format!("/{METADATA_DIR}/"))?;
    IdentifierSegment::parse(table_name).ok()?;
    if !is_valid_table_metadata_file_name(metadata_file_name) {
        return None;
    }
    Some(format!("{namespace_root}{namespace_storage_id}/{TABLE_ROOT}/{table_name}/{METADATA_DIR}"))
}

pub fn table_metadata_dir_path_for_entry(entry: &TableEntry) -> TableCatalogStoreResult<String> {
    let object_key = table_catalog_object_key_from_location(&entry.table_bucket, &entry.metadata_location).ok_or_else(|| {
        TableCatalogStoreError::Invalid("current metadata location must be inside a table metadata directory".to_string())
    })?;
    if let Some(metadata_dir) = table_metadata_dir_from_object_key(&object_key) {
        return Ok(metadata_dir);
    }
    if is_reserved_table_object_key(&object_key) {
        return Err(TableCatalogStoreError::Invalid(
            "current metadata location has an invalid protected table metadata path".to_string(),
        ));
    }
    let (metadata_dir, metadata_file_name) = object_key.rsplit_once('/').ok_or_else(|| {
        TableCatalogStoreError::Invalid("current metadata location must be inside a table metadata directory".to_string())
    })?;
    if metadata_dir
        .strip_suffix(&format!("/{METADATA_DIR}"))
        .is_none_or(str::is_empty)
        || !is_valid_table_metadata_file_name(metadata_file_name)
    {
        return Err(TableCatalogStoreError::Invalid(
            "current metadata location must be inside a table metadata directory".to_string(),
        ));
    }
    Ok(metadata_dir.to_string())
}

pub fn is_valid_table_metadata_location_for_entry(entry: &TableEntry, metadata_location: &str) -> bool {
    let Ok(metadata_dir) = table_metadata_dir_path_for_entry(entry) else {
        return false;
    };
    let Some(object_key) = table_catalog_object_key_from_location(&entry.table_bucket, metadata_location) else {
        return false;
    };
    object_key
        .strip_prefix(&format!("{metadata_dir}/"))
        .is_some_and(is_valid_table_metadata_file_name)
}

pub fn table_metadata_file_path_for_entry(entry: &TableEntry, metadata_file_name: &str) -> TableCatalogStoreResult<String> {
    if !is_valid_table_metadata_file_name(metadata_file_name) {
        return Err(TableCatalogStoreError::Invalid("invalid table metadata file name".to_string()));
    }
    Ok(format!("{}/{}", table_metadata_dir_path_for_entry(entry)?, metadata_file_name))
}

pub fn is_valid_table_metadata_location(namespace: &Namespace, table: &IdentifierSegment, metadata_location: &str) -> bool {
    if metadata_location.is_empty() {
        return false;
    }

    let metadata_prefix = format!("{}/", default_table_metadata_dir_path(namespace, table));
    metadata_location
        .strip_prefix(&metadata_prefix)
        .is_some_and(is_valid_table_metadata_file_name)
}

pub fn is_valid_view_metadata_location(namespace: &Namespace, view: &IdentifierSegment, metadata_location: &str) -> bool {
    if metadata_location.is_empty() {
        return false;
    }

    let metadata_prefix = format!("{}/", default_view_metadata_dir_path(namespace, view));
    metadata_location
        .strip_prefix(&metadata_prefix)
        .is_some_and(is_valid_table_metadata_file_name)
}

pub fn is_valid_table_metadata_file_name(metadata_file_name: &str) -> bool {
    if metadata_file_name.is_empty()
        || metadata_file_name.len() > TABLE_METADATA_FILE_NAME_MAX_LEN
        || !(metadata_file_name.ends_with(".json") || metadata_file_name.ends_with(".json.gz"))
        || metadata_file_name.contains("..")
        || metadata_file_name.contains('%')
        || metadata_file_name.contains('/')
        || metadata_file_name.contains('\\')
        || metadata_file_name.bytes().any(|byte| byte.is_ascii_control())
    {
        return false;
    }

    let bytes = metadata_file_name.as_bytes();
    if !is_lower_ascii_alnum(bytes[0]) || !is_lower_ascii_alnum(bytes[bytes.len() - 1]) {
        return false;
    }

    bytes
        .iter()
        .all(|byte| is_lower_ascii_alnum(*byte) || matches!(*byte, b'.' | b'_' | b'-'))
}

/// Whether `object_key` names the bucket-wide publication fence.
///
/// The fence is a namespace-lock identity, not a writable object: every content
/// mutation holds it shared in every bucket, table-enabled or not, so mutating
/// that key would wait on its own shared lock for the object write lock and
/// stall concurrent mutations in the bucket until the lock timeout.
pub fn is_table_bucket_publication_lock_key(object_key: &str) -> bool {
    object_key.trim_start_matches('/') == rustfs_common::table_catalog::TABLE_BUCKET_PUBLICATION_LOCK_PATH
}

pub fn validate_object_mutation(table_bucket_enabled: bool, object_key: &str) -> Result<(), TableObjectMutationError> {
    if is_table_bucket_publication_lock_key(object_key) {
        return Err(TableObjectMutationError::ReservedCatalogObject);
    }

    if table_bucket_enabled && is_reserved_table_object_key(object_key) {
        return Err(TableObjectMutationError::ReservedCatalogObject);
    }

    Ok(())
}

pub fn validate_bucket_object_mutation<'a>(
    bucket: &'a str,
    object_key: &'a str,
) -> BoxFuture<'a, Result<(), TableObjectMutationError>> {
    Box::pin(async move {
        if is_table_bucket_publication_lock_key(object_key) {
            return Err(TableObjectMutationError::ReservedCatalogObject);
        }

        if !is_reserved_table_object_key(object_key) {
            return Ok(());
        }

        let table_bucket_enabled = get_bucket_metadata(bucket)
            .await
            .map(|metadata| metadata.table_bucket_enabled())
            .unwrap_or(true);

        validate_object_mutation(table_bucket_enabled, object_key)
    })
}

fn validate_identifier_segment(value: &str) -> Result<(), CatalogIdentifierError> {
    if value.is_empty() {
        return Err(CatalogIdentifierError::Empty);
    }

    if value.len() > IdentifierSegment::MAX_LEN {
        return Err(CatalogIdentifierError::TooLong {
            max: IdentifierSegment::MAX_LEN,
        });
    }

    if matches!(value, "." | "..") || value.contains('%') || value.contains('/') || value.contains('\\') {
        return Err(CatalogIdentifierError::Ambiguous);
    }

    let bytes = value.as_bytes();
    if !is_lower_ascii_alnum(bytes[0]) || !is_lower_ascii_alnum(bytes[bytes.len() - 1]) {
        return Err(CatalogIdentifierError::InvalidBoundary);
    }

    if bytes
        .iter()
        .any(|byte| !is_lower_ascii_alnum(*byte) && !matches!(*byte, b'_' | b'-'))
    {
        return Err(CatalogIdentifierError::InvalidCharacter);
    }

    Ok(())
}

fn is_lower_ascii_alnum(value: u8) -> bool {
    value.is_ascii_lowercase() || value.is_ascii_digit()
}

pub fn table_catalog_object_key_from_location(table_bucket: &str, location: &str) -> Option<String> {
    let object = if let Some(location) = location.strip_prefix("s3://") {
        let (bucket, object) = location.split_once('/')?;
        if bucket != table_bucket {
            return None;
        }
        object
    } else {
        location
    };

    if object.is_empty()
        || object.starts_with('/')
        || object.contains("..")
        || object.contains('\\')
        || object.bytes().any(|byte| byte.is_ascii_control())
    {
        return None;
    }

    Some(object.to_string())
}
