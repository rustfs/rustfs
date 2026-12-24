// Copyright 2026 RustFS Team
// SPDX-License-Identifier: Apache-2.0

//! Ordered Vector Bucket Directory indexed by `(account, region, public_bucket_name)`.
//!
//! Directory entries live in `RUSTFS_META_BUCKET` under
//! `s3vectors/catalog/bucket-directory/v1/<scope_hash>/<public_bucket_name>`.
//! Because `<public_bucket_name>` contains only `[a-z0-9-]` (never `/`) and has
//! no trailing file extension, full object keys sort in exact byte-lexicographical
//! order of `<public_bucket_name>`, allowing direct prefix and cursor range scans
//! without enumerating physical S3 or system buckets.

use super::*;
use crate::storage_api::BucketMetadata;
use crate::storage_api::table::BUCKET_VECTOR_STORAGE_PREFIX;
use crate::storage_api::table::managed::{
    AccountNamespaceId, BucketHandle, BucketIdentityError, BucketIncarnation, BucketKind, BucketPublicName, StorageBucketId,
};
use futures::future::BoxFuture;
use std::sync::RwLock;

pub const VECTOR_BUCKET_DIRECTORY_VERSION: u16 = 1;
pub const VECTOR_BUCKET_DIRECTORY_RECORD_MAX_BYTES: usize = 16 * 1024;
pub const VECTOR_BUCKET_DIRECTORY_ROOT: &str = "s3vectors/catalog/bucket-directory/v1/";
pub const VECTOR_BUCKET_PENDING_RETIREMENT_VERSION: u16 = 1;
pub const VECTOR_BUCKET_PENDING_RETIREMENT_RECORD_MAX_BYTES: usize = 16 * 1024;
pub const VECTOR_BUCKET_PENDING_RETIREMENT_ROOT: &str = "s3vectors/catalog/bucket-pending-retirements/v1/";
pub const DEFAULT_VECTOR_BUCKET_RESERVATION_LEASE: StdDuration = StdDuration::from_secs(30);

fn is_lower_ascii_alphanumeric(byte: u8) -> bool {
    byte.is_ascii_lowercase() || byte.is_ascii_digit()
}

/// Canonical AWS S3 Vectors `VectorBucketName` validation (`3..=63` lowercase
/// ASCII letters, digits, or hyphens, starting and ending with alphanumeric).
pub fn is_valid_vector_bucket_public_name(name: &str) -> bool {
    let bytes = name.as_bytes();
    (3..=63).contains(&bytes.len())
        && bytes.first().copied().is_some_and(is_lower_ascii_alphanumeric)
        && bytes.last().copied().is_some_and(is_lower_ascii_alphanumeric)
        && bytes.iter().all(|byte| is_lower_ascii_alphanumeric(*byte) || *byte == b'-')
}

/// Returns `true` when at least one valid `VectorBucketName` can start with `prefix`.
/// Any prefix outside `[a-z0-9-]` or starting with `'-'` or exceeding 63 bytes can
/// never match a valid `VectorBucketName` and may short-circuit before storage I/O.
pub fn is_valid_vector_bucket_prefix(prefix: &str) -> bool {
    let bytes = prefix.as_bytes();
    (1..=63).contains(&bytes.len())
        && bytes.first().copied().is_some_and(is_lower_ascii_alphanumeric)
        && bytes.iter().all(|byte| is_lower_ascii_alphanumeric(*byte) || *byte == b'-')
}

/// Single DRY validator for a `BucketKind::Vector` handle's public name,
/// physical storage bucket ID (`rustfs-v-<32|48 lowercase hex>`), and incarnation.
pub fn validate_vector_bucket_handle_syntax(handle: &BucketHandle) -> Result<(), BucketIdentityError> {
    if !is_valid_vector_bucket_public_name(handle.public_name().as_str()) {
        return Err(BucketIdentityError::InvalidPublicName);
    }
    if !BucketMetadata::is_canonical_vector_storage_bucket_id(handle.storage_bucket_id().as_str()) {
        return Err(BucketIdentityError::InvalidStorageBucketId);
    }
    if handle.incarnation().as_uuid().is_nil() {
        return Err(BucketIdentityError::NilIncarnation);
    }
    Ok(())
}

/// Allocate a fresh physical `StorageBucketId` and `BucketIncarnation` for a new
/// Vector bucket creation attempt.
pub fn allocate_vector_bucket_handle(
    account_namespace_id: AccountNamespaceId,
    region: String,
    public_name: BucketPublicName,
) -> Result<BucketHandle, BucketIdentityError> {
    if !is_valid_vector_bucket_public_name(public_name.as_str()) {
        return Err(BucketIdentityError::InvalidPublicName);
    }
    let physical_uuid = Uuid::new_v4();
    if physical_uuid.is_nil() {
        return Err(BucketIdentityError::InvalidStorageBucketId);
    }
    let storage_bucket_id = StorageBucketId::try_new(format!("{BUCKET_VECTOR_STORAGE_PREFIX}{}", physical_uuid.simple()))?;
    let incarnation = BucketIncarnation::try_new(Uuid::new_v4())?;
    let handle = BucketHandle::try_from_parts(
        BucketKind::Vector,
        account_namespace_id,
        region,
        public_name,
        storage_bucket_id,
        incarnation,
    )?;
    validate_vector_bucket_handle_syntax(&handle)?;
    Ok(handle)
}

fn validate_directory_region(region: &str) -> TableCatalogStoreResult<()> {
    if region.is_empty() || region.len() > 255 || region.chars().any(|ch| ch.is_whitespace() || ch.is_control()) {
        return Err(TableCatalogStoreError::Invalid("invalid Vector bucket directory region".to_string()));
    }
    Ok(())
}

pub fn vector_bucket_directory_scope_hash(account: &AccountNamespaceId, region: &str) -> TableCatalogStoreResult<String> {
    validate_directory_region(region)?;
    let mut digest = Sha256::new();
    digest.update(b"rustfs.s3vectors.bucket-directory-scope.v1");
    for part in [account.as_str(), region] {
        let len = u32::try_from(part.len())
            .map_err(|_| TableCatalogStoreError::Invalid("Vector bucket directory scope component overflow".to_string()))?;
        digest.update(len.to_be_bytes());
        digest.update(part.as_bytes());
    }
    let bytes: [u8; 32] = digest.finalize().into();
    Ok(hex_simd::encode_to_string(bytes, hex_simd::AsciiCase::Lower))
}

pub fn vector_bucket_directory_scope_prefix(account: &AccountNamespaceId, region: &str) -> TableCatalogStoreResult<String> {
    Ok(format!(
        "{VECTOR_BUCKET_DIRECTORY_ROOT}{}/",
        vector_bucket_directory_scope_hash(account, region)?
    ))
}

pub fn vector_bucket_directory_entry_path(
    account: &AccountNamespaceId,
    region: &str,
    public_name: &BucketPublicName,
) -> TableCatalogStoreResult<String> {
    if !is_valid_vector_bucket_public_name(public_name.as_str()) {
        return Err(TableCatalogStoreError::Invalid("invalid Vector bucket public name".to_string()));
    }
    Ok(format!(
        "{}{}",
        vector_bucket_directory_scope_prefix(account, region)?,
        public_name.as_str()
    ))
}

fn format_utc_rfc3339(timestamp: OffsetDateTime) -> TableCatalogStoreResult<String> {
    let utc = timestamp.to_offset(time::UtcOffset::UTC);
    utc.format(&time::format_description::well_known::Rfc3339)
        .map_err(|err| TableCatalogStoreError::Invalid(format!("invalid Vector bucket directory timestamp: {err}")))
}

fn parse_utc_rfc3339(value: &str, label: &str) -> TableCatalogStoreResult<OffsetDateTime> {
    let parsed = OffsetDateTime::parse(value, &time::format_description::well_known::Rfc3339)
        .map_err(|err| TableCatalogStoreError::Invalid(format!("invalid Vector bucket directory {label}: {err}")))?;
    if parsed.offset() != time::UtcOffset::UTC {
        return Err(TableCatalogStoreError::Invalid(format!("Vector bucket directory {label} must use UTC")));
    }
    Ok(parsed)
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum VectorBucketDirectoryPhase {
    Reserved,
    Committed,
    /// Creation has been fenced. Only cleanup of the matching incomplete intent is permitted.
    Aborting,
    /// Catalog retirement has completed. Keep the binding until physical cleanup succeeds.
    Deleting,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct VectorBucketDirectoryRecordV1 {
    pub version: u16,
    pub phase: VectorBucketDirectoryPhase,
    pub bucket: VectorBucketBindingV1,
    pub reservation_id: Uuid,
    pub owner_boot_id: Uuid,
    pub lease_expires_at: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub created_at: Option<String>,
    pub reserved_at: String,
    pub updated_at: String,
}

impl VectorBucketDirectoryRecordV1 {
    pub fn validate(&self) -> TableCatalogStoreResult<BucketHandle> {
        if self.version != VECTOR_BUCKET_DIRECTORY_VERSION {
            return Err(TableCatalogStoreError::Unsupported(format!(
                "unsupported Vector bucket directory version: {}",
                self.version
            )));
        }
        let handle = self.bucket.to_handle()?;
        validate_vector_bucket_handle_syntax(&handle)
            .map_err(|err| TableCatalogStoreError::Invalid(format!("invalid Vector bucket directory handle: {err}")))?;
        if self.reservation_id.is_nil() || self.owner_boot_id.is_nil() {
            return Err(TableCatalogStoreError::Invalid(
                "Vector bucket directory reservation identity cannot be nil".to_string(),
            ));
        }
        parse_utc_rfc3339(&self.lease_expires_at, "lease_expires_at")?;
        parse_utc_rfc3339(&self.reserved_at, "reserved_at")?;
        parse_utc_rfc3339(&self.updated_at, "updated_at")?;
        match self.phase {
            VectorBucketDirectoryPhase::Reserved | VectorBucketDirectoryPhase::Aborting => {
                if self.created_at.is_some() {
                    return Err(TableCatalogStoreError::Invalid(
                        "reserved Vector bucket directory entry must not carry created_at".to_string(),
                    ));
                }
            }
            VectorBucketDirectoryPhase::Committed | VectorBucketDirectoryPhase::Deleting => {
                let created_at = self.created_at.as_deref().ok_or_else(|| {
                    TableCatalogStoreError::Invalid("committed Vector bucket directory entry requires created_at".to_string())
                })?;
                parse_utc_rfc3339(created_at, "created_at")?;
            }
        }
        Ok(handle)
    }

    pub fn lease_expires_at_utc(&self) -> TableCatalogStoreResult<OffsetDateTime> {
        parse_utc_rfc3339(&self.lease_expires_at, "lease_expires_at")
    }

    pub fn created_at_utc(&self) -> TableCatalogStoreResult<OffsetDateTime> {
        let created = self.created_at.as_deref().ok_or_else(|| {
            TableCatalogStoreError::Invalid("Vector bucket directory entry has no committed creation time".to_string())
        })?;
        parse_utc_rfc3339(created, "created_at")
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct VectorBucketDirectorySnapshot {
    pub record: VectorBucketDirectoryRecordV1,
    pub handle: BucketHandle,
    pub reference: CatalogMetadataRef,
}

impl VectorBucketDirectorySnapshot {
    fn from_stored_object(expected_path: &str, object: &TableCatalogObject) -> TableCatalogStoreResult<Self> {
        let record: VectorBucketDirectoryRecordV1 = serde_json::from_slice(&object.data).map_err(|err| {
            TableCatalogStoreError::Invalid(format!("invalid Vector bucket directory record at {expected_path}: {err}"))
        })?;
        let handle = record.validate()?;
        let canonical_path =
            vector_bucket_directory_entry_path(handle.account_namespace_id(), handle.region(), handle.public_name())?;
        if canonical_path != expected_path {
            return Err(TableCatalogStoreError::Invalid(
                "Vector bucket directory record identity does not match its object path".to_string(),
            ));
        }
        let reference = CatalogMetadataRef::from_read(CatalogObjectKey::try_new(expected_path.to_owned())?, object)?;
        if reference.etag().is_none_or(str::is_empty) {
            return Err(TableCatalogStoreError::Unavailable(
                "Vector bucket directory record has no conditional-write ETag".to_string(),
            ));
        }
        Ok(Self {
            record,
            handle,
            reference,
        })
    }

    pub fn is_committed(&self) -> bool {
        self.record.phase == VectorBucketDirectoryPhase::Committed
    }

    pub fn bucket_handle(&self) -> &BucketHandle {
        &self.handle
    }

    pub fn created_at(&self) -> TableCatalogStoreResult<OffsetDateTime> {
        self.record.created_at_utc()
    }

    pub fn etag(&self) -> TableCatalogStoreResult<&str> {
        self.reference.etag().filter(|etag| !etag.is_empty()).ok_or_else(|| {
            TableCatalogStoreError::Unavailable("Vector bucket directory snapshot lacks an exact ETag".to_string())
        })
    }
}

type ActiveCleanups = Arc<parking_lot::Mutex<BTreeMap<(String, Uuid), usize>>>;

/// Per-node / per-AppContext boot and active-reservation tracker so interrupted
/// local creations can be recovered immediately on drop while active local or
/// peer creations stay protected from premature takeover.
#[derive(Debug)]
pub struct VectorBucketDirectoryRuntime {
    boot_id: Uuid,
    /// Shared by request admission and background recovery for this server instance.
    pub startup: tokio::sync::OnceCell<()>,
    lease_duration: RwLock<StdDuration>,
    active_reservations: Arc<parking_lot::Mutex<BTreeSet<Uuid>>>,
    active_cleanups: ActiveCleanups,
    bucket_retirement_notify: tokio::sync::Notify,
}

impl Default for VectorBucketDirectoryRuntime {
    fn default() -> Self {
        Self::new(DEFAULT_VECTOR_BUCKET_RESERVATION_LEASE)
    }
}

impl VectorBucketDirectoryRuntime {
    pub fn new(lease_duration: StdDuration) -> Self {
        Self {
            boot_id: Uuid::new_v4(),
            startup: tokio::sync::OnceCell::new(),
            lease_duration: RwLock::new(lease_duration),
            active_reservations: Arc::new(parking_lot::Mutex::new(BTreeSet::new())),
            active_cleanups: ActiveCleanups::default(),
            bucket_retirement_notify: tokio::sync::Notify::new(),
        }
    }

    pub fn notify_bucket_retirement(&self) {
        self.bucket_retirement_notify.notify_one();
    }

    pub fn bucket_retirement_notified(&self) -> tokio::sync::futures::Notified<'_> {
        self.bucket_retirement_notify.notified()
    }

    pub fn boot_id(&self) -> Uuid {
        self.boot_id
    }

    pub fn lease_duration(&self) -> StdDuration {
        *self.lease_duration.read().expect("vector bucket lease duration")
    }

    #[cfg(any(test, feature = "test-support"))]
    pub fn set_lease_duration_for_test(&self, duration: StdDuration) {
        *self.lease_duration.write().expect("vector bucket lease duration") = duration;
    }

    pub fn register_active_reservation(&self, reservation_id: Uuid) -> ActiveVectorBucketReservationGuard {
        self.active_reservations.lock().insert(reservation_id);
        ActiveVectorBucketReservationGuard {
            reservation_id,
            active: Arc::clone(&self.active_reservations),
        }
    }

    pub fn is_active_reservation(&self, reservation_id: Uuid) -> bool {
        self.active_reservations.lock().contains(&reservation_id)
    }

    pub fn register_active_cleanup(&self, handle: &BucketHandle) -> ActiveVectorBucketCleanupGuard {
        let key = (handle.storage_bucket_id().as_str().to_owned(), handle.incarnation().as_uuid());
        *self.active_cleanups.lock().entry(key.clone()).or_default() += 1;
        ActiveVectorBucketCleanupGuard {
            key,
            active: Arc::clone(&self.active_cleanups),
        }
    }

    pub fn is_active_cleanup(&self, handle: &BucketHandle) -> bool {
        let key = (handle.storage_bucket_id().as_str().to_owned(), handle.incarnation().as_uuid());
        self.active_cleanups.lock().contains_key(&key)
    }

    /// Determines whether a `Reserved` directory record belongs to an abandoned
    /// or crashed creator and is eligible for recovery or cleanup.
    pub fn is_reservation_abandoned(
        &self,
        record: &VectorBucketDirectoryRecordV1,
        now: OffsetDateTime,
        single_node_restart: bool,
    ) -> TableCatalogStoreResult<bool> {
        if record.phase != VectorBucketDirectoryPhase::Reserved {
            return Ok(false);
        }
        if record.owner_boot_id == self.boot_id {
            return Ok(!self.is_active_reservation(record.reservation_id));
        }
        if single_node_restart {
            return Ok(true);
        }
        Ok(now >= record.lease_expires_at_utc()?)
    }
}

pub struct ActiveVectorBucketReservationGuard {
    reservation_id: Uuid,
    active: Arc<parking_lot::Mutex<BTreeSet<Uuid>>>,
}

impl Drop for ActiveVectorBucketReservationGuard {
    fn drop(&mut self) {
        self.active.lock().remove(&self.reservation_id);
    }
}

pub struct ActiveVectorBucketCleanupGuard {
    key: (String, Uuid),
    active: ActiveCleanups,
}

impl Drop for ActiveVectorBucketCleanupGuard {
    fn drop(&mut self) {
        let mut active = self.active.lock();
        if let Some(count) = active.get_mut(&self.key) {
            *count -= 1;
            if *count == 0 {
                active.remove(&self.key);
            }
        }
    }
}

/// Conditional directory update modes for `DeleteVectorBucket` (PR 02 & PR 03)
/// and controlled directory transitions.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum VectorBucketDirectoryUpdate {
    /// Atomically unbind the committed public name when it still points to the
    /// expected `(storage_bucket_id, bucket_incarnation)` (and optional ETag).
    UnbindCommitted,
    /// Atomically replace the committed record for the same `(account, region, public_name)`
    /// via `IfMatch(current_etag)`.
    ReplaceCommitted(Box<VectorBucketDirectoryRecordV1>),
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct VectorBucketDirectoryListStats {
    pub catalog_list_pages: usize,
    pub catalog_keys_listed: usize,
    pub catalog_records_read: usize,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct VectorBucketDirectoryRawPage {
    pub entries: Vec<VectorBucketDirectorySnapshot>,
    pub last_key_name: Option<String>,
    pub is_truncated: bool,
    pub stats: VectorBucketDirectoryListStats,
}

/// Point-lookup the directory entry in any phase for
/// `(account, region, public_name)`.
pub fn lookup_vector_bucket_directory_entry<'a, B: TableCatalogObjectBackend>(
    backend: &'a B,
    account: &'a AccountNamespaceId,
    region: &'a str,
    public_name: &'a BucketPublicName,
) -> BoxFuture<'a, TableCatalogStoreResult<Option<VectorBucketDirectorySnapshot>>> {
    Box::pin(async move {
        let path = vector_bucket_directory_entry_path(account, region, public_name)?;
        let Some(object) = backend
            .read_object_limited(RUSTFS_META_BUCKET, &path, VECTOR_BUCKET_DIRECTORY_RECORD_MAX_BYTES)
            .await?
        else {
            return Ok(None);
        };
        Ok(Some(VectorBucketDirectorySnapshot::from_stored_object(&path, &object)?))
    })
}

/// Resolve the active `Committed` Vector bucket directory snapshot for
/// `(account, region, public_name)`. Uncommitted `Reserved` records are never
/// returned (`Ok(None)`).
pub fn resolve_committed_vector_bucket<'a, B: TableCatalogObjectBackend>(
    backend: &'a B,
    account: &'a AccountNamespaceId,
    region: &'a str,
    public_name: &'a BucketPublicName,
) -> BoxFuture<'a, TableCatalogStoreResult<Option<VectorBucketDirectorySnapshot>>> {
    Box::pin(async move {
        let Some(snapshot) = lookup_vector_bucket_directory_entry(backend, account, region, public_name).await? else {
            return Ok(None);
        };
        if !snapshot.is_committed() {
            return Ok(None);
        }
        Ok(Some(snapshot))
    })
}

/// Verify that `expected` is the currently committed Vector bucket instance in
/// the Catalog directory AND matches physical `BucketMetadata`.
pub fn verify_committed_vector_bucket<'a, B: TableCatalogObjectBackend>(
    backend: &'a B,
    expected: &'a BucketHandle,
) -> BoxFuture<'a, TableCatalogStoreResult<VectorBucketDirectorySnapshot>> {
    Box::pin(async move {
        if expected.kind() != BucketKind::Vector {
            return Err(TableCatalogStoreError::Invalid(
                "Vector bucket verification requires Vector kind".to_string(),
            ));
        }
        validate_vector_bucket_handle_syntax(expected)
            .map_err(|err| TableCatalogStoreError::Invalid(format!("invalid Vector bucket handle: {err}")))?;
        let Some(snapshot) =
            resolve_committed_vector_bucket(backend, expected.account_namespace_id(), expected.region(), expected.public_name())
                .await?
        else {
            return Err(TableCatalogStoreError::NotFound(format!(
                "Vector bucket {}",
                expected.public_name().as_str()
            )));
        };
        if snapshot.bucket_handle() != expected {
            return Err(TableCatalogStoreError::NotFound(format!(
                "Vector bucket {} instance changed",
                expected.public_name().as_str()
            )));
        }
        backend.revalidate_bucket_handle(expected).await?;
        Ok(snapshot)
    })
}

/// Reserve `(account, region, public_name)` in the Vector Bucket Directory via
/// conditional `IfAbsent` write before creating the physical bucket.
pub fn reserve_vector_bucket<'a, B: TableCatalogObjectBackend>(
    backend: &'a B,
    handle: &'a BucketHandle,
    reservation_id: Uuid,
    owner_boot_id: Uuid,
    lease_duration: StdDuration,
) -> BoxFuture<'a, TableCatalogStoreResult<VectorBucketDirectorySnapshot>> {
    insert_vector_bucket(backend, handle, reservation_id, owner_boot_id, lease_duration, None)
}

/// Register a physical bucket created before the directory existed. The caller
/// holds the incarnation guard and checks the legacy storage ID before import.
///
/// # Errors
/// A conflicting identity cannot be overwritten. Repeated imports of the same
/// incarnation are safe, including a concurrent retirement.
pub async fn import_legacy_vector_bucket<B: TableCatalogObjectBackend>(
    backend: &B,
    handle: &BucketHandle,
    created_at: OffsetDateTime,
    owner_boot_id: Uuid,
) -> TableCatalogStoreResult<()> {
    backend.revalidate_bucket_handle(handle).await?;
    insert_vector_bucket(backend, handle, Uuid::new_v4(), owner_boot_id, StdDuration::ZERO, Some(created_at)).await?;
    Ok(())
}

fn insert_vector_bucket<'a, B: TableCatalogObjectBackend>(
    backend: &'a B,
    handle: &'a BucketHandle,
    reservation_id: Uuid,
    owner_boot_id: Uuid,
    lease_duration: StdDuration,
    created_at: Option<OffsetDateTime>,
) -> BoxFuture<'a, TableCatalogStoreResult<VectorBucketDirectorySnapshot>> {
    Box::pin(async move {
        if handle.kind() != BucketKind::Vector {
            return Err(TableCatalogStoreError::Invalid(
                "Vector bucket reservation requires Vector kind".to_string(),
            ));
        }
        validate_vector_bucket_handle_syntax(handle)
            .map_err(|err| TableCatalogStoreError::Invalid(format!("invalid Vector bucket handle: {err}")))?;
        if reservation_id.is_nil() || owner_boot_id.is_nil() {
            return Err(TableCatalogStoreError::Invalid(
                "Vector bucket reservation requires non-nil reservation and boot IDs".to_string(),
            ));
        }
        let path = vector_bucket_directory_entry_path(handle.account_namespace_id(), handle.region(), handle.public_name())?;
        let lock = backend.acquire_write_lock(RUSTFS_META_BUCKET, &path).await?;
        let fence = TableCatalogObjectMutationFence::from_signals([lock.lock_lost_signal()]);
        fence.ensure_held()?;

        if let Some(existing_obj) = backend
            .read_object_unlocked_limited(RUSTFS_META_BUCKET, &path, VECTOR_BUCKET_DIRECTORY_RECORD_MAX_BYTES)
            .await?
        {
            let existing = VectorBucketDirectorySnapshot::from_stored_object(&path, &existing_obj)?;
            if created_at.is_some()
                && existing.bucket_handle() == handle
                && matches!(
                    existing.record.phase,
                    VectorBucketDirectoryPhase::Committed | VectorBucketDirectoryPhase::Deleting
                )
            {
                return Ok(existing);
            }
            return match existing.record.phase {
                VectorBucketDirectoryPhase::Committed => Err(TableCatalogStoreError::AlreadyExists(format!(
                    "Vector bucket {}",
                    handle.public_name().as_str()
                ))),
                VectorBucketDirectoryPhase::Reserved
                | VectorBucketDirectoryPhase::Aborting
                | VectorBucketDirectoryPhase::Deleting => Err(TableCatalogStoreError::Conflict(format!(
                    "Vector bucket {} creation is already in progress",
                    handle.public_name().as_str()
                ))),
            };
        }

        let now = OffsetDateTime::now_utc();
        let lease_delta = Duration::try_from(lease_duration).unwrap_or_else(|_| {
            Duration::seconds(i64::try_from(DEFAULT_VECTOR_BUCKET_RESERVATION_LEASE.as_secs()).unwrap_or(30))
        });
        let now_str = format_utc_rfc3339(now)?;
        let lease_expires_at = format_utc_rfc3339(now.saturating_add(lease_delta))?;
        let record = VectorBucketDirectoryRecordV1 {
            version: VECTOR_BUCKET_DIRECTORY_VERSION,
            phase: if created_at.is_some() {
                VectorBucketDirectoryPhase::Committed
            } else {
                VectorBucketDirectoryPhase::Reserved
            },
            bucket: VectorBucketBindingV1::from_handle(handle)?,
            reservation_id,
            owner_boot_id,
            lease_expires_at,
            created_at: created_at.map(format_utc_rfc3339).transpose()?,
            reserved_at: now_str.clone(),
            updated_at: now_str,
        };
        record.validate()?;
        let bytes = serde_json::to_vec(&record)
            .map_err(|err| TableCatalogStoreError::Internal(format!("serialize Vector bucket reservation: {err}")))?;

        backend
            .put_object_unlocked_fenced(
                RUSTFS_META_BUCKET,
                &path,
                bytes.clone(),
                TableCatalogPutPrecondition::IfAbsent,
                lock.write_commit_guards(),
                &fence,
            )
            .await?;

        let stored = backend
            .read_object_unlocked_limited(RUSTFS_META_BUCKET, &path, VECTOR_BUCKET_DIRECTORY_RECORD_MAX_BYTES)
            .await?
            .ok_or_else(|| {
                TableCatalogStoreError::Unavailable("Vector bucket reservation write has no read-back confirmation".to_string())
            })?;
        if stored.data != bytes {
            return Err(TableCatalogStoreError::Conflict(
                "Vector bucket reservation changed concurrently".to_string(),
            ));
        }
        fence.ensure_held()?;
        VectorBucketDirectorySnapshot::from_stored_object(&path, &stored)
    })
}

/// Transition a `Reserved` directory entry to `Committed` via conditional
/// `IfMatch(reservation_etag)` after the physical bucket and its configuration
/// have been durably committed.
pub fn publish_vector_bucket<'a, B: TableCatalogObjectBackend>(
    backend: &'a B,
    reservation: &'a VectorBucketDirectorySnapshot,
    created_at: OffsetDateTime,
) -> BoxFuture<'a, TableCatalogStoreResult<VectorBucketDirectorySnapshot>> {
    Box::pin(async move {
        let handle = reservation.bucket_handle();
        let expected_etag = reservation.etag()?;
        let path = vector_bucket_directory_entry_path(handle.account_namespace_id(), handle.region(), handle.public_name())?;
        backend.revalidate_bucket_handle(handle).await?;

        let lock = backend.acquire_write_lock(RUSTFS_META_BUCKET, &path).await?;
        let fence = TableCatalogObjectMutationFence::from_signals([lock.lock_lost_signal()]);
        fence.ensure_held()?;
        backend.revalidate_bucket_handle(handle).await?;

        let current_obj = backend
            .read_object_unlocked_limited(RUSTFS_META_BUCKET, &path, VECTOR_BUCKET_DIRECTORY_RECORD_MAX_BYTES)
            .await?
            .ok_or_else(|| {
                TableCatalogStoreError::Conflict("Vector bucket reservation disappeared before publication".to_string())
            })?;
        let current = VectorBucketDirectorySnapshot::from_stored_object(&path, &current_obj)?;
        if current.record.reservation_id != reservation.record.reservation_id || current.handle != *handle {
            return Err(TableCatalogStoreError::Conflict(
                "Vector bucket reservation was superseded before publication".to_string(),
            ));
        }
        if current.is_committed() {
            fence.ensure_held()?;
            return Ok(current);
        }
        if current.record.phase != VectorBucketDirectoryPhase::Reserved || current.etag()? != expected_etag {
            return Err(TableCatalogStoreError::Conflict(
                "Vector bucket reservation ETag changed before publication".to_string(),
            ));
        }

        let mut published = current.record.clone();
        published.phase = VectorBucketDirectoryPhase::Committed;
        published.created_at = Some(format_utc_rfc3339(created_at)?);
        write_directory_transition(backend, &path, &current, published, lock, &fence).await
    })
}

/// Check the exact directory record under the physical bucket lifecycle lock.
///
/// # Errors
/// A missing or replaced entry cannot authorize a create or cleanup.
pub async fn verify_vector_bucket_snapshot<B: TableCatalogObjectBackend>(
    backend: &B,
    expected: &VectorBucketDirectorySnapshot,
) -> TableCatalogStoreResult<()> {
    let handle = expected.bucket_handle();
    let current =
        lookup_vector_bucket_directory_entry(backend, handle.account_namespace_id(), handle.region(), handle.public_name())
            .await?;
    if current.as_ref() != Some(expected) {
        return Err(TableCatalogStoreError::Conflict("Vector bucket directory entry changed".into()));
    }
    Ok(())
}

/// Claim cleanup under the physical lifecycle lock. The new ETag fences
/// publication and reserves the name until storage confirms deletion.
///
/// # Errors
/// Rejects stale snapshots or an invalid transition. A failed write can be
/// retried by reading the current snapshot and resuming its pending phase.
pub async fn begin_vector_bucket_cleanup<B: TableCatalogObjectBackend>(
    backend: &B,
    expected: &VectorBucketDirectorySnapshot,
) -> TableCatalogStoreResult<VectorBucketDirectorySnapshot> {
    begin_vector_bucket_cleanup_if_present(backend, expected)
        .await?
        .ok_or_else(|| TableCatalogStoreError::Conflict("Vector bucket directory entry disappeared".into()))
}

/// Claim cleanup under the physical lifecycle lock and directory entry lock,
/// returning `Ok(None)` when a concurrent cleanup has already removed the
/// directory entry completely.
pub async fn begin_vector_bucket_cleanup_if_present<B: TableCatalogObjectBackend>(
    backend: &B,
    expected: &VectorBucketDirectorySnapshot,
) -> TableCatalogStoreResult<Option<VectorBucketDirectorySnapshot>> {
    use VectorBucketDirectoryPhase as Phase;
    let handle = expected.bucket_handle();
    let path = vector_bucket_directory_entry_path(handle.account_namespace_id(), handle.region(), handle.public_name())?;
    let lock = backend.acquire_write_lock(RUSTFS_META_BUCKET, &path).await?;
    let fence = TableCatalogObjectMutationFence::from_signals([lock.lock_lost_signal()]);
    fence.ensure_held()?;
    let Some(current_obj) = backend
        .read_object_unlocked_limited(RUSTFS_META_BUCKET, &path, VECTOR_BUCKET_DIRECTORY_RECORD_MAX_BYTES)
        .await?
    else {
        fence.ensure_held()?;
        return Ok(None);
    };
    let current = VectorBucketDirectorySnapshot::from_stored_object(&path, &current_obj)?;
    if current != *expected {
        return Err(TableCatalogStoreError::Conflict(
            "Vector bucket directory entry changed before cleanup".into(),
        ));
    }
    let phase = match expected.record.phase {
        Phase::Reserved => Phase::Aborting,
        Phase::Committed => Phase::Deleting,
        Phase::Aborting | Phase::Deleting => {
            fence.ensure_held()?;
            return Ok(Some(current));
        }
    };
    let mut next = expected.record.clone();
    next.phase = phase;
    write_directory_transition(backend, &path, expected, next, lock, &fence)
        .await
        .map(Some)
}

/// Release the public name after physical deletion, retirement and metadata cleanup.
///
/// # Errors
/// Only the pending record's ETag may be removed. Concurrent completion (including
/// subsequent reservation or publication of a new bucket generation under the freed
/// public name) is idempotent and leaves newer entries untouched.
pub async fn finish_vector_bucket_cleanup<B: TableCatalogObjectBackend>(
    backend: &B,
    pending: &VectorBucketDirectorySnapshot,
) -> TableCatalogStoreResult<()> {
    if !matches!(
        pending.record.phase,
        VectorBucketDirectoryPhase::Aborting | VectorBucketDirectoryPhase::Deleting
    ) {
        return Err(TableCatalogStoreError::Conflict("Vector bucket has no pending cleanup".into()));
    }
    let expected_etag = pending.etag()?;
    let handle = pending.bucket_handle();
    let path = vector_bucket_directory_entry_path(handle.account_namespace_id(), handle.region(), handle.public_name())?;
    let lock = backend.acquire_write_lock(RUSTFS_META_BUCKET, &path).await?;
    let fence = TableCatalogObjectMutationFence::from_signals([lock.lock_lost_signal()]);
    fence.ensure_held()?;
    let Some(current_obj) = backend
        .read_object_unlocked_limited(RUSTFS_META_BUCKET, &path, VECTOR_BUCKET_DIRECTORY_RECORD_MAX_BYTES)
        .await?
    else {
        fence.ensure_held()?;
        return Ok(());
    };
    let current = VectorBucketDirectorySnapshot::from_stored_object(&path, &current_obj)?;
    if current.bucket_handle() != handle || current.record.reservation_id != pending.record.reservation_id {
        fence.ensure_held()?;
        return Ok(());
    }
    if current != *pending {
        return Err(TableCatalogStoreError::Conflict("Vector bucket cleanup snapshot ETag changed".into()));
    }
    match backend
        .delete_object_unlocked_if_match_fenced(RUSTFS_META_BUCKET, &path, expected_etag, lock.write_commit_guards(), &fence)
        .await
    {
        Ok(()) => Ok(()),
        Err(TableCatalogStoreError::Conflict(err)) => {
            let Some(after_obj) = backend
                .read_object_unlocked_limited(RUSTFS_META_BUCKET, &path, VECTOR_BUCKET_DIRECTORY_RECORD_MAX_BYTES)
                .await?
            else {
                return fence.ensure_held();
            };
            let after = VectorBucketDirectorySnapshot::from_stored_object(&path, &after_obj)?;
            if after.bucket_handle() != handle || after.record.reservation_id != pending.record.reservation_id {
                fence.ensure_held()
            } else {
                Err(TableCatalogStoreError::Conflict(err))
            }
        }
        Err(err) => Err(err),
    }
}

async fn write_directory_transition<B: TableCatalogObjectBackend>(
    backend: &B,
    path: &str,
    current: &VectorBucketDirectorySnapshot,
    mut next: VectorBucketDirectoryRecordV1,
    lock: TableCatalogLockGuard,
    fence: &TableCatalogObjectMutationFence,
) -> TableCatalogStoreResult<VectorBucketDirectorySnapshot> {
    next.updated_at = object::next_table_catalog_update_time(Some(&current.record.updated_at));
    next.validate()?;
    let bytes = serde_json::to_vec(&next)
        .map_err(|err| TableCatalogStoreError::Internal(format!("serialize Vector bucket directory update: {err}")))?;
    backend
        .put_object_unlocked_fenced(
            RUSTFS_META_BUCKET,
            path,
            bytes.clone(),
            TableCatalogPutPrecondition::IfMatch(current.etag()?.to_owned()),
            lock.write_commit_guards(),
            fence,
        )
        .await?;
    let stored = backend
        .read_object_unlocked_limited(RUSTFS_META_BUCKET, path, VECTOR_BUCKET_DIRECTORY_RECORD_MAX_BYTES)
        .await?
        .ok_or_else(|| TableCatalogStoreError::Unavailable("Vector bucket update has no read-back confirmation".into()))?;
    if stored.data != bytes {
        return Err(TableCatalogStoreError::Conflict("Vector bucket directory changed concurrently".into()));
    }
    fence.ensure_held()?;
    VectorBucketDirectorySnapshot::from_stored_object(path, &stored)
}

/// Conditionally update or unbind a `Committed` Vector bucket directory record.
///
/// Callers must hold the bucket lifecycle lock and complete any physical
/// cleanup before removing the binding.
pub fn conditionally_update_vector_bucket_directory<'a, B: TableCatalogObjectBackend>(
    backend: &'a B,
    expected: &'a BucketHandle,
    expected_etag: Option<&'a str>,
    lifecycle: Option<Arc<BucketIncarnationFenceGuard>>,
    update: VectorBucketDirectoryUpdate,
) -> BoxFuture<'a, TableCatalogStoreResult<Option<VectorBucketDirectorySnapshot>>> {
    Box::pin(async move {
        if expected.kind() != BucketKind::Vector {
            return Err(TableCatalogStoreError::Invalid(
                "Vector bucket directory conditional update requires Vector kind".to_string(),
            ));
        }
        validate_vector_bucket_handle_syntax(expected)
            .map_err(|err| TableCatalogStoreError::Invalid(format!("invalid Vector bucket handle: {err}")))?;
        let path =
            vector_bucket_directory_entry_path(expected.account_namespace_id(), expected.region(), expected.public_name())?;

        let lifecycle_guard = match lifecycle {
            Some(native) => Some(backend.reuse_bucket_lifecycle_read(expected, native).await?),
            None => None,
        };
        let mut fence = TableCatalogObjectMutationFence::from_signals([lifecycle_guard
            .as_ref()
            .and_then(TableCatalogLockGuard::lock_lost_signal)]);
        fence.ensure_held()?;

        match update {
            VectorBucketDirectoryUpdate::UnbindCommitted => {
                let Some(current_obj) = backend
                    .read_object_limited(RUSTFS_META_BUCKET, &path, VECTOR_BUCKET_DIRECTORY_RECORD_MAX_BYTES)
                    .await?
                else {
                    if expected_etag.is_some() {
                        return Err(TableCatalogStoreError::Conflict(
                            "Vector bucket directory entry disappeared before conditional unbind".to_string(),
                        ));
                    }
                    return Ok(None);
                };
                let current = VectorBucketDirectorySnapshot::from_stored_object(&path, &current_obj)?;
                if !current.is_committed() || current.bucket_handle() != expected {
                    return Err(TableCatalogStoreError::Conflict(
                        "Vector bucket directory entry no longer binds the expected instance".to_string(),
                    ));
                }
                let current_etag = current.etag()?.to_owned();
                if let Some(expected_etag) = expected_etag
                    && current_etag != expected_etag
                {
                    return Err(TableCatalogStoreError::Conflict(
                        "Vector bucket directory ETag changed before conditional unbind".to_string(),
                    ));
                }
                fence.ensure_held()?;
                backend
                    .delete_object_if_match_fenced(RUSTFS_META_BUCKET, &path, &current_etag, &fence)
                    .await?;
                fence.ensure_held()?;
                Ok(None)
            }
            VectorBucketDirectoryUpdate::ReplaceCommitted(next) => {
                let next_handle = next.validate()?;
                if next_handle.account_namespace_id() != expected.account_namespace_id()
                    || next_handle.region() != expected.region()
                    || next_handle.public_name() != expected.public_name()
                    || next.phase != VectorBucketDirectoryPhase::Committed
                {
                    return Err(TableCatalogStoreError::Invalid(
                        "replacement Vector bucket directory record must remain Committed for the same public name".to_string(),
                    ));
                }
                let lock = backend.acquire_write_lock(RUSTFS_META_BUCKET, &path).await?;
                fence.extend_signals([lock.lock_lost_signal()]);
                fence.ensure_held()?;

                let current_obj = backend
                    .read_object_unlocked_limited(RUSTFS_META_BUCKET, &path, VECTOR_BUCKET_DIRECTORY_RECORD_MAX_BYTES)
                    .await?
                    .ok_or_else(|| {
                        TableCatalogStoreError::Conflict(
                            "Vector bucket directory entry disappeared before conditional replacement".to_string(),
                        )
                    })?;
                let current = VectorBucketDirectorySnapshot::from_stored_object(&path, &current_obj)?;
                if !current.is_committed() || current.bucket_handle() != expected {
                    return Err(TableCatalogStoreError::Conflict(
                        "Vector bucket directory entry no longer binds the expected instance".to_string(),
                    ));
                }
                let current_etag = current.etag()?.to_owned();
                if let Some(expected_etag) = expected_etag
                    && current_etag != expected_etag
                {
                    return Err(TableCatalogStoreError::Conflict(
                        "Vector bucket directory ETag changed before conditional replacement".to_string(),
                    ));
                }

                write_directory_transition(backend, &path, &current, *next, lock, &fence)
                    .await
                    .map(Some)
            }
        }
    })
}

/// Read one ordered batch of committed Vector bucket directory entries starting
/// from `prefix` and/or strictly after `start_after`.
///
/// Uncommitted `Reserved` entries are skipped in-place without returning them to
/// callers; corrupted records or versioned/delete-marked catalog metadata fail closed.
pub fn list_committed_vector_buckets_raw_page<'a, B: TableCatalogObjectBackend>(
    backend: &'a B,
    account: &'a AccountNamespaceId,
    region: &'a str,
    prefix: Option<&'a str>,
    start_after: Option<&'a str>,
    limit: NonZeroUsize,
) -> BoxFuture<'a, TableCatalogStoreResult<VectorBucketDirectoryRawPage>> {
    Box::pin(async move {
        let scope_prefix = vector_bucket_directory_scope_prefix(account, region)?;
        if let Some(after) = start_after
            && (!is_valid_vector_bucket_public_name(after) || prefix.is_some_and(|p| !after.starts_with(p)))
        {
            return Err(TableCatalogStoreError::Invalid(
                "Vector bucket directory continuation cursor is invalid".to_string(),
            ));
        }
        if let Some(prefix) = prefix
            && !is_valid_vector_bucket_prefix(prefix)
        {
            return Ok(VectorBucketDirectoryRawPage {
                entries: Vec::new(),
                last_key_name: None,
                is_truncated: false,
                stats: VectorBucketDirectoryListStats::default(),
            });
        }

        let scan_prefix = match prefix {
            Some(prefix) => format!("{scope_prefix}{prefix}"),
            None => scope_prefix.clone(),
        };
        let marker = start_after.map(|after| format!("{scope_prefix}{after}"));
        let batch_limit = NonZeroUsize::new(limit.get().min(TABLE_CATALOG_LIST_MAX_KEYS)).unwrap_or(NonZeroUsize::MIN);

        let mut stats = VectorBucketDirectoryListStats {
            catalog_list_pages: 1,
            catalog_keys_listed: 0,
            catalog_records_read: 0,
        };
        let page = backend
            .list_catalog_objects_page(RUSTFS_META_BUCKET, &scan_prefix, marker.as_deref(), batch_limit)
            .await?;
        if page.objects.len() > batch_limit.get() || (page.is_truncated && page.objects.is_empty()) {
            return Err(TableCatalogStoreError::Unavailable(
                "Vector bucket directory listing received an invalid page".to_string(),
            ));
        }
        stats.catalog_keys_listed = page.objects.len();

        let mut entries = Vec::with_capacity(page.objects.len());
        let mut previous_key = marker;
        let mut last_key_name = None;
        let mut left_prefix = false;

        for object in page.objects {
            if !object.key.starts_with(&scan_prefix) || previous_key.as_ref().is_some_and(|prev| object.key <= *prev) {
                return Err(TableCatalogStoreError::Invalid(
                    "Vector bucket directory scan did not advance monotonically within its prefix".to_string(),
                ));
            }
            if object.delete_marker || object.version_id.is_some() {
                return Err(TableCatalogStoreError::Invalid(
                    "Vector bucket directory encountered versioned or delete-marked Catalog metadata".to_string(),
                ));
            }
            let name = object.key.strip_prefix(&scope_prefix).ok_or_else(|| {
                TableCatalogStoreError::Invalid("Vector bucket directory key escaped its scope prefix".to_string())
            })?;
            if !is_valid_vector_bucket_public_name(name) {
                return Err(TableCatalogStoreError::Invalid(format!(
                    "Vector bucket directory contains unexpected object path: {}",
                    object.key
                )));
            }
            if prefix.is_some_and(|p| !name.starts_with(p)) {
                left_prefix = true;
                break;
            }
            previous_key = Some(object.key.clone());
            last_key_name = Some(name.to_owned());

            stats.catalog_records_read += 1;
            let Some(stored) = backend
                .read_object_limited(RUSTFS_META_BUCKET, &object.key, VECTOR_BUCKET_DIRECTORY_RECORD_MAX_BYTES)
                .await?
            else {
                continue;
            };
            let snapshot = VectorBucketDirectorySnapshot::from_stored_object(&object.key, &stored)?;
            if !snapshot.is_committed() {
                continue;
            }
            entries.push(snapshot);
        }

        Ok(VectorBucketDirectoryRawPage {
            entries,
            last_key_name,
            is_truncated: !left_prefix && page.is_truncated,
            stats,
        })
    })
}

/// A bounded recovery page. Failed reads do not hide later records.
pub struct VectorBucketRecoveryPage {
    pub entries: Vec<TableCatalogStoreResult<VectorBucketDirectorySnapshot>>,
    pub next_marker: Option<String>,
}

/// Enumerate pending creates and deletes in one directory page.
///
/// # Errors
/// A listing error or a non-advancing marker ends the scan. Individual
/// errors are returned with the page so healthy buckets can still recover.
pub async fn list_pending_vector_buckets<B: TableCatalogObjectBackend>(
    backend: &B,
    account: &AccountNamespaceId,
    region: &str,
    marker: Option<&str>,
) -> TableCatalogStoreResult<VectorBucketRecoveryPage> {
    let scope = vector_bucket_directory_scope_prefix(account, region)?;
    let limit = NonZeroUsize::new(128).unwrap_or(NonZeroUsize::MIN);
    let page = backend
        .list_catalog_objects_page(RUSTFS_META_BUCKET, &scope, marker, limit)
        .await?;
    if page.objects.len() > limit.get() || (page.is_truncated && page.objects.is_empty()) {
        return Err(TableCatalogStoreError::Unavailable("Invalid Vector bucket recovery page".into()));
    }
    let mut entries = Vec::new();
    let mut previous = marker.map(str::to_owned);
    for object in page.objects {
        if !object.key.starts_with(&scope) || previous.as_ref().is_some_and(|prev| object.key <= *prev) {
            return Err(TableCatalogStoreError::Invalid("Vector bucket recovery scan did not advance".into()));
        }
        previous = Some(object.key.clone());
        let read = async {
            if object.delete_marker
                || object.version_id.is_some()
                || !is_valid_vector_bucket_public_name(&object.key[scope.len()..])
            {
                return Err(TableCatalogStoreError::Invalid("Invalid Vector bucket directory object".into()));
            }
            backend
                .read_object_limited(RUSTFS_META_BUCKET, &object.key, VECTOR_BUCKET_DIRECTORY_RECORD_MAX_BYTES)
                .await?
                .map(|stored| VectorBucketDirectorySnapshot::from_stored_object(&object.key, &stored))
                .transpose()
        }
        .await;
        match read {
            Ok(Some(entry)) if !entry.is_committed() => entries.push(Ok(entry)),
            Ok(_) => {}
            Err(error) => entries.push(Err(error)),
        }
    }
    Ok(VectorBucketRecoveryPage {
        entries,
        next_marker: if page.is_truncated { previous } else { None },
    })
}

pub fn vector_bucket_pending_retirement_scope_prefix(
    account: &AccountNamespaceId,
    region: &str,
) -> TableCatalogStoreResult<String> {
    Ok(format!(
        "{VECTOR_BUCKET_PENDING_RETIREMENT_ROOT}{}/",
        vector_bucket_directory_scope_hash(account, region)?
    ))
}

pub fn vector_bucket_pending_retirement_entry_path(handle: &BucketHandle) -> TableCatalogStoreResult<String> {
    if handle.kind() != BucketKind::Vector {
        return Err(TableCatalogStoreError::Invalid(
            "Vector bucket pending retirement requires Vector kind".to_string(),
        ));
    }
    validate_vector_bucket_handle_syntax(handle)
        .map_err(|err| TableCatalogStoreError::Invalid(format!("invalid Vector bucket pending retirement handle: {err}")))?;
    Ok(format!(
        "{}{}/{}.json",
        vector_bucket_pending_retirement_scope_prefix(handle.account_namespace_id(), handle.region())?,
        handle.storage_bucket_id().as_str(),
        handle.incarnation().as_uuid()
    ))
}

fn is_valid_pending_retirement_relative_path(relative: &str) -> bool {
    let Some((storage_id, file)) = relative.split_once('/') else {
        return false;
    };
    !file.contains('/')
        && BucketMetadata::is_canonical_vector_storage_bucket_id(storage_id)
        && file
            .strip_suffix(".json")
            .and_then(|raw| Uuid::try_parse(raw).ok())
            .is_some_and(|id| !id.is_nil() && id.hyphenated().to_string() == file[..file.len() - 5])
}

/// Durable pending physical retirement reference keyed by `(storage_bucket_id, incarnation)`.
///
/// Written before the single conditional directory unbind in `DeleteVectorBucket`.
/// The directory entry itself is the atomic commit point: if a crash occurs before
/// the directory entry is unbound, the directory still binds `(storage_bucket_id, incarnation)`
/// in `Committed` phase and recovery discards this staged record while preserving the bucket;
/// once the conditional directory unbind commits, `(storage_bucket_id, incarnation)` can never
/// be rebound and background maintenance reclaims the retired physical bucket.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct VectorBucketPendingRetirementRecordV1 {
    pub version: u16,
    pub bucket: VectorBucketBindingV1,
    pub directory_reservation_id: Uuid,
    pub directory_etag: String,
    pub requested_at: String,
}

impl VectorBucketPendingRetirementRecordV1 {
    pub fn validate(&self) -> TableCatalogStoreResult<BucketHandle> {
        if self.version != VECTOR_BUCKET_PENDING_RETIREMENT_VERSION {
            return Err(TableCatalogStoreError::Unsupported(format!(
                "unsupported Vector bucket pending retirement version: {}",
                self.version
            )));
        }
        let handle = self.bucket.to_handle()?;
        validate_vector_bucket_handle_syntax(&handle)
            .map_err(|err| TableCatalogStoreError::Invalid(format!("invalid Vector bucket retirement handle: {err}")))?;
        if self.directory_reservation_id.is_nil() || self.directory_etag.is_empty() {
            return Err(TableCatalogStoreError::Invalid(
                "Vector bucket pending retirement requires non-empty directory reservation and ETag".to_string(),
            ));
        }
        parse_utc_rfc3339(&self.requested_at, "requested_at")?;
        Ok(handle)
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct VectorBucketPendingRetirementSnapshot {
    pub record: VectorBucketPendingRetirementRecordV1,
    pub handle: BucketHandle,
    pub reference: CatalogMetadataRef,
}

impl VectorBucketPendingRetirementSnapshot {
    fn from_stored_object(expected_path: &str, object: &TableCatalogObject) -> TableCatalogStoreResult<Self> {
        let record: VectorBucketPendingRetirementRecordV1 = serde_json::from_slice(&object.data).map_err(|err| {
            TableCatalogStoreError::Invalid(format!("invalid Vector bucket pending retirement record at {expected_path}: {err}"))
        })?;
        let handle = record.validate()?;
        let canonical_path = vector_bucket_pending_retirement_entry_path(&handle)?;
        if canonical_path != expected_path {
            return Err(TableCatalogStoreError::Invalid(
                "Vector bucket pending retirement identity does not match its object path".to_string(),
            ));
        }
        let reference = CatalogMetadataRef::from_read(CatalogObjectKey::try_new(expected_path.to_owned())?, object)?;
        if reference.etag().is_none_or(str::is_empty) {
            return Err(TableCatalogStoreError::Unavailable(
                "Vector bucket pending retirement record has no conditional-write ETag".to_string(),
            ));
        }
        Ok(Self {
            record,
            handle,
            reference,
        })
    }

    pub fn bucket_handle(&self) -> &BucketHandle {
        &self.handle
    }

    pub fn etag(&self) -> TableCatalogStoreResult<&str> {
        self.reference.etag().filter(|etag| !etag.is_empty()).ok_or_else(|| {
            TableCatalogStoreError::Unavailable("Vector bucket pending retirement snapshot lacks an exact ETag".to_string())
        })
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum PendingVectorBucketRetirementStatus {
    /// No pending retirement record exists for this `(storage_bucket_id, incarnation)`.
    Absent,
    /// A staged retirement record from an earlier attempt that crashed before directory
    /// unbind committed was cleaned up, leaving the live committed bucket intact.
    RolledBackPreCommit,
    /// Directory unbind has committed; background cleanup owns physical deletion.
    Committed(Box<VectorBucketPendingRetirementSnapshot>),
}

pub struct VectorBucketPendingRetirementPage {
    pub entries: Vec<TableCatalogStoreResult<VectorBucketPendingRetirementSnapshot>>,
    pub next_marker: Option<String>,
}

pub fn lookup_pending_vector_bucket_retirement<'a, B: TableCatalogObjectBackend>(
    backend: &'a B,
    handle: &'a BucketHandle,
) -> BoxFuture<'a, TableCatalogStoreResult<Option<VectorBucketPendingRetirementSnapshot>>> {
    Box::pin(async move {
        let path = vector_bucket_pending_retirement_entry_path(handle)?;
        let Some(object) = backend
            .read_object_limited(RUSTFS_META_BUCKET, &path, VECTOR_BUCKET_PENDING_RETIREMENT_RECORD_MAX_BYTES)
            .await?
        else {
            return Ok(None);
        };
        Ok(Some(VectorBucketPendingRetirementSnapshot::from_stored_object(&path, &object)?))
    })
}

/// Returns `true` when `handle` has a durable pending retirement record AND the
/// Vector Bucket Directory no longer binds `handle` as `Committed`.
pub fn is_committed_pending_vector_bucket_retirement<'a, B: TableCatalogObjectBackend>(
    backend: &'a B,
    handle: &'a BucketHandle,
) -> BoxFuture<'a, TableCatalogStoreResult<bool>> {
    Box::pin(async move {
        if handle.kind() != BucketKind::Vector || validate_vector_bucket_handle_syntax(handle).is_err() {
            return Ok(false);
        }
        let Some(_pending) = lookup_pending_vector_bucket_retirement(backend, handle).await? else {
            return Ok(false);
        };
        let directory =
            lookup_vector_bucket_directory_entry(backend, handle.account_namespace_id(), handle.region(), handle.public_name())
                .await?;
        Ok(!directory
            .as_ref()
            .is_some_and(|entry| entry.is_committed() && entry.bucket_handle() == handle))
    })
}

/// Durably stage the pending retirement record for `expected` keyed by
/// `(storage_bucket_id, incarnation)` and unbind `(account, region, public_name)`
/// through one conditional directory `IfMatch` delete under the held bucket
/// lifecycle guard and directory entry write lock.
///
/// Lock order: physical `storage_bucket_id` locks -> `directory_path` write lock
/// -> `retirement_path` write lock.
pub fn unbind_vector_bucket_for_retirement<'a, B, F, Fut>(
    backend: &'a B,
    expected: &'a BucketHandle,
    expected_etag: Option<&'a str>,
    lifecycle: Option<Arc<BucketIncarnationFenceGuard>>,
    before_directory_unbind: F,
) -> BoxFuture<'a, TableCatalogStoreResult<VectorBucketPendingRetirementSnapshot>>
where
    B: TableCatalogObjectBackend,
    F: FnOnce(VectorBucketPendingRetirementSnapshot) -> Fut + Send + 'a,
    Fut: std::future::Future<Output = TableCatalogStoreResult<()>> + Send + 'a,
{
    Box::pin(async move {
        let retirement_path = vector_bucket_pending_retirement_entry_path(expected)?;
        let directory_path =
            vector_bucket_directory_entry_path(expected.account_namespace_id(), expected.region(), expected.public_name())?;

        let lifecycle_guard = match lifecycle {
            Some(native) => Some(backend.reuse_bucket_lifecycle_read(expected, native).await?),
            None => None,
        };
        let directory_lock = backend.acquire_write_lock(RUSTFS_META_BUCKET, &directory_path).await?;
        let fence = TableCatalogObjectMutationFence::from_signals([
            lifecycle_guard.as_ref().and_then(TableCatalogLockGuard::lock_lost_signal),
            directory_lock.lock_lost_signal(),
        ]);
        fence.ensure_held()?;

        let Some(current_obj) = backend
            .read_object_unlocked_limited(RUSTFS_META_BUCKET, &directory_path, VECTOR_BUCKET_DIRECTORY_RECORD_MAX_BYTES)
            .await?
        else {
            return Err(TableCatalogStoreError::NotFound(format!(
                "Vector bucket {}",
                expected.public_name().as_str()
            )));
        };
        let current = VectorBucketDirectorySnapshot::from_stored_object(&directory_path, &current_obj)?;
        if current.bucket_handle() != expected {
            return Err(TableCatalogStoreError::NotFound(format!(
                "Vector bucket {} instance changed",
                expected.public_name().as_str()
            )));
        }
        if !current.is_committed() {
            return Err(TableCatalogStoreError::Conflict(
                "Vector bucket directory entry is not in Committed phase".to_string(),
            ));
        }
        let current_etag = current.etag()?.to_owned();
        if let Some(expected_etag) = expected_etag
            && current_etag != expected_etag
        {
            return Err(TableCatalogStoreError::Conflict(
                "Vector bucket directory ETag changed before conditional unbind".to_string(),
            ));
        }

        let retirement_snapshot = {
            let retirement_lock = backend.acquire_write_lock(RUSTFS_META_BUCKET, &retirement_path).await?;
            let mut retirement_fence = fence.clone();
            retirement_fence.extend_signals([retirement_lock.lock_lost_signal()]);
            retirement_fence.ensure_held()?;

            let existing = backend
                .read_object_unlocked_limited(
                    RUSTFS_META_BUCKET,
                    &retirement_path,
                    VECTOR_BUCKET_PENDING_RETIREMENT_RECORD_MAX_BYTES,
                )
                .await?;
            let precondition = match existing {
                Some(existing_obj) => {
                    let parsed = VectorBucketPendingRetirementSnapshot::from_stored_object(&retirement_path, &existing_obj)?;
                    if parsed.bucket_handle() != expected {
                        return Err(TableCatalogStoreError::Conflict(
                            "Vector bucket pending retirement belongs to another handle".to_string(),
                        ));
                    }
                    TableCatalogPutPrecondition::IfMatch(parsed.etag()?.to_owned())
                }
                None => TableCatalogPutPrecondition::IfAbsent,
            };

            let record = VectorBucketPendingRetirementRecordV1 {
                version: VECTOR_BUCKET_PENDING_RETIREMENT_VERSION,
                bucket: VectorBucketBindingV1::from_handle(expected)?,
                directory_reservation_id: current.record.reservation_id,
                directory_etag: current_etag.clone(),
                requested_at: format_utc_rfc3339(OffsetDateTime::now_utc())?,
            };
            record.validate()?;
            let bytes = serde_json::to_vec(&record)
                .map_err(|err| TableCatalogStoreError::Internal(format!("serialize Vector bucket pending retirement: {err}")))?;
            backend
                .put_object_unlocked_fenced(
                    RUSTFS_META_BUCKET,
                    &retirement_path,
                    bytes.clone(),
                    precondition,
                    retirement_lock.write_commit_guards(),
                    &retirement_fence,
                )
                .await?;
            let stored = backend
                .read_object_unlocked_limited(
                    RUSTFS_META_BUCKET,
                    &retirement_path,
                    VECTOR_BUCKET_PENDING_RETIREMENT_RECORD_MAX_BYTES,
                )
                .await?
                .ok_or_else(|| {
                    TableCatalogStoreError::Unavailable(
                        "Vector bucket pending retirement write has no read-back confirmation".to_string(),
                    )
                })?;
            if stored.data != bytes {
                return Err(TableCatalogStoreError::Conflict(
                    "Vector bucket pending retirement changed concurrently".to_string(),
                ));
            }
            retirement_fence.ensure_held()?;
            VectorBucketPendingRetirementSnapshot::from_stored_object(&retirement_path, &stored)?
        };

        before_directory_unbind(retirement_snapshot.clone()).await?;
        fence.ensure_held()?;

        backend.set_vector_bucket_retiring_state(expected, true).await?;
        fence.ensure_held()?;

        backend
            .delete_object_unlocked_if_match_fenced(
                RUSTFS_META_BUCKET,
                &directory_path,
                &current_etag,
                directory_lock.write_commit_guards(),
                &fence,
            )
            .await?;
        fence.ensure_held()?;
        Ok(retirement_snapshot)
    })
}

/// Reconcile a pending bucket retirement record under the physical bucket deletion locks
/// before touching physical volume or metadata state.
///
/// If the directory entry still binds `handle` in `Committed` phase under the exact
/// `directory_reservation_id` and `directory_etag` recorded in the staged retirement
/// snapshot, an earlier `DeleteVectorBucket` attempt crashed before its single conditional
/// directory unbind committed; this method restores the physical bucket's committed flag,
/// deletes the uncommitted staged record, and returns
/// [`PendingVectorBucketRetirementStatus::RolledBackPreCommit`]. If a different reservation
/// or ETag was re-inserted for the same retired `handle` (for example by an older peer),
/// reconciliation repairs the directory by unbinding that resurrected entry instead of
/// discarding the committed retirement. Otherwise the directory lock is released immediately
/// so foreground same-name `CreateVectorBucket` operations proceed without waiting on
/// physical volume deletion.
pub fn reconcile_pending_vector_bucket_retirement<'a, B: TableCatalogObjectBackend>(
    backend: &'a B,
    handle: &'a BucketHandle,
    lifecycle: Option<Arc<BucketIncarnationFenceGuard>>,
) -> BoxFuture<'a, TableCatalogStoreResult<PendingVectorBucketRetirementStatus>> {
    Box::pin(async move {
        let retirement_path = vector_bucket_pending_retirement_entry_path(handle)?;
        let directory_path =
            vector_bucket_directory_entry_path(handle.account_namespace_id(), handle.region(), handle.public_name())?;

        if let Some(native) = &lifecycle
            && native.is_lock_lost()
        {
            return Err(TableCatalogStoreError::Unavailable(
                "shared managed bucket lifecycle guard was lost".into(),
            ));
        }
        let directory_lock = backend.acquire_write_lock(RUSTFS_META_BUCKET, &directory_path).await?;
        let retirement_lock = backend.acquire_write_lock(RUSTFS_META_BUCKET, &retirement_path).await?;
        let fence = TableCatalogObjectMutationFence::from_signals([
            lifecycle.as_ref().and_then(|native| native.lock_lost_signal()),
            directory_lock.lock_lost_signal(),
            retirement_lock.lock_lost_signal(),
        ]);
        fence.ensure_held()?;

        let Some(retirement_obj) = backend
            .read_object_unlocked_limited(RUSTFS_META_BUCKET, &retirement_path, VECTOR_BUCKET_PENDING_RETIREMENT_RECORD_MAX_BYTES)
            .await?
        else {
            fence.ensure_held()?;
            return Ok(PendingVectorBucketRetirementStatus::Absent);
        };
        let pending = VectorBucketPendingRetirementSnapshot::from_stored_object(&retirement_path, &retirement_obj)?;

        if let Some(directory_obj) = backend
            .read_object_unlocked_limited(RUSTFS_META_BUCKET, &directory_path, VECTOR_BUCKET_DIRECTORY_RECORD_MAX_BYTES)
            .await?
        {
            let current = VectorBucketDirectorySnapshot::from_stored_object(&directory_path, &directory_obj)?;
            if current.is_committed() && current.bucket_handle() == handle {
                if current.record.reservation_id == pending.record.directory_reservation_id
                    && current.etag()? == pending.record.directory_etag
                {
                    backend.set_vector_bucket_retiring_state(handle, false).await?;
                    fence.ensure_held()?;
                    backend
                        .delete_object_unlocked_if_match_fenced(
                            RUSTFS_META_BUCKET,
                            &retirement_path,
                            pending.etag()?,
                            retirement_lock.write_commit_guards(),
                            &fence,
                        )
                        .await?;
                    fence.ensure_held()?;
                    return Ok(PendingVectorBucketRetirementStatus::RolledBackPreCommit);
                }

                // A different reservation/ETag for the same handle means the original
                // directory binding was already unbound and later re-inserted; enforce
                // the physical retiring marker and unbind the resurrected entry.
                backend.set_vector_bucket_retiring_state(handle, true).await?;
                fence.ensure_held()?;
                backend
                    .delete_object_unlocked_if_match_fenced(
                        RUSTFS_META_BUCKET,
                        &directory_path,
                        current.etag()?,
                        directory_lock.write_commit_guards(),
                        &fence,
                    )
                    .await?;
                fence.ensure_held()?;
            }
        }

        fence.ensure_held()?;
        Ok(PendingVectorBucketRetirementStatus::Committed(Box::new(pending)))
    })
}

/// Remove a completed pending bucket retirement record after physical volume deletion,
/// ECStore bucket retirement, and metadata cleanup have succeeded.
pub fn finish_pending_vector_bucket_retirement<'a, B: TableCatalogObjectBackend>(
    backend: &'a B,
    pending: &'a VectorBucketPendingRetirementSnapshot,
) -> BoxFuture<'a, TableCatalogStoreResult<()>> {
    Box::pin(async move {
        let handle = pending.bucket_handle();
        let expected_etag = pending.etag()?;
        let path = vector_bucket_pending_retirement_entry_path(handle)?;
        let lock = backend.acquire_write_lock(RUSTFS_META_BUCKET, &path).await?;
        let fence = TableCatalogObjectMutationFence::from_signals([lock.lock_lost_signal()]);
        fence.ensure_held()?;
        let Some(current_obj) = backend
            .read_object_unlocked_limited(RUSTFS_META_BUCKET, &path, VECTOR_BUCKET_PENDING_RETIREMENT_RECORD_MAX_BYTES)
            .await?
        else {
            fence.ensure_held()?;
            return Ok(());
        };
        let current = VectorBucketPendingRetirementSnapshot::from_stored_object(&path, &current_obj)?;
        if current.bucket_handle() != handle {
            return Err(TableCatalogStoreError::Conflict(
                "Vector bucket pending retirement identity changed".into(),
            ));
        }
        if current != *pending {
            return Err(TableCatalogStoreError::Conflict("Vector bucket pending retirement ETag changed".into()));
        }
        match backend
            .delete_object_unlocked_if_match_fenced(RUSTFS_META_BUCKET, &path, expected_etag, lock.write_commit_guards(), &fence)
            .await
        {
            Ok(()) => fence.ensure_held(),
            Err(TableCatalogStoreError::Conflict(err)) => {
                if backend
                    .read_object_unlocked_limited(RUSTFS_META_BUCKET, &path, VECTOR_BUCKET_PENDING_RETIREMENT_RECORD_MAX_BYTES)
                    .await?
                    .is_none()
                {
                    fence.ensure_held()
                } else {
                    Err(TableCatalogStoreError::Conflict(err))
                }
            }
            Err(err) => Err(err),
        }
    })
}

/// Enumerate pending physical bucket retirement records in one scope page.
pub async fn list_pending_vector_bucket_retirements<B: TableCatalogObjectBackend>(
    backend: &B,
    account: &AccountNamespaceId,
    region: &str,
    marker: Option<&str>,
) -> TableCatalogStoreResult<VectorBucketPendingRetirementPage> {
    let scope = vector_bucket_pending_retirement_scope_prefix(account, region)?;
    let limit = NonZeroUsize::new(128).unwrap_or(NonZeroUsize::MIN);
    let page = backend
        .list_catalog_objects_page(RUSTFS_META_BUCKET, &scope, marker, limit)
        .await?;
    if page.objects.len() > limit.get() || (page.is_truncated && page.objects.is_empty()) {
        return Err(TableCatalogStoreError::Unavailable(
            "Invalid Vector bucket pending retirement page".into(),
        ));
    }
    let mut entries = Vec::new();
    let mut previous = marker.map(str::to_owned);
    for object in page.objects {
        if !object.key.starts_with(&scope) || previous.as_ref().is_some_and(|prev| object.key <= *prev) {
            return Err(TableCatalogStoreError::Invalid(
                "Vector bucket pending retirement scan did not advance".into(),
            ));
        }
        previous = Some(object.key.clone());
        let read = async {
            if object.delete_marker
                || object.version_id.is_some()
                || !is_valid_pending_retirement_relative_path(&object.key[scope.len()..])
            {
                return Err(TableCatalogStoreError::Invalid("Invalid Vector bucket pending retirement object".into()));
            }
            backend
                .read_object_limited(RUSTFS_META_BUCKET, &object.key, VECTOR_BUCKET_PENDING_RETIREMENT_RECORD_MAX_BYTES)
                .await?
                .map(|stored| VectorBucketPendingRetirementSnapshot::from_stored_object(&object.key, &stored))
                .transpose()
        }
        .await;
        match read {
            Ok(Some(entry)) => entries.push(Ok(entry)),
            Ok(None) => {}
            Err(error) => entries.push(Err(error)),
        }
    }
    Ok(VectorBucketPendingRetirementPage {
        entries,
        next_marker: if page.is_truncated { previous } else { None },
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::test_support::TestCatalogObjectBackend;

    fn test_account() -> AccountNamespaceId {
        AccountNamespaceId::empty()
    }

    #[test]
    fn cleanup_stays_active_until_the_last_guard_for_the_generation_drops() {
        let runtime = VectorBucketDirectoryRuntime::default();
        let handle = allocate_vector_bucket_handle(
            test_account(),
            "us-east-1".to_owned(),
            BucketPublicName::try_new("overlapping-cleanup".to_owned()).expect("valid public name"),
        )
        .expect("allocate bucket");
        let deleting = runtime.register_active_cleanup(&handle);
        let competing = runtime.register_active_cleanup(&handle);
        drop(competing);
        assert!(runtime.is_active_cleanup(&handle));
        drop(deleting);
        assert!(!runtime.is_active_cleanup(&handle));
    }

    #[tokio::test]
    async fn fenced_delete_preserves_conflict_for_a_live_directory_record_and_accepts_absence() {
        let backend = TestCatalogObjectBackend::default();
        let account = test_account();
        let region = "us-east-1";
        let name = BucketPublicName::try_new("cleanup-conflict".to_owned()).expect("valid public name");
        let handle = allocate_vector_bucket_handle(account.clone(), region.to_owned(), name.clone()).expect("allocate bucket");
        let reserved = reserve_vector_bucket(&backend, &handle, Uuid::new_v4(), Uuid::new_v4(), StdDuration::ZERO)
            .await
            .expect("reserve bucket");
        let path = vector_bucket_directory_entry_path(&account, region, &name).expect("directory path");
        let fence = TableCatalogObjectMutationFence::default();
        let conflict = backend
            .delete_object_unlocked_if_match_fenced(RUSTFS_META_BUCKET, &path, "stale-etag", vec![], &fence)
            .await;
        assert!(matches!(conflict, Err(TableCatalogStoreError::Conflict(_))), "{conflict:?}");
        verify_vector_bucket_snapshot(&backend, &reserved)
            .await
            .expect("live record remains unchanged");

        let etag = reserved.etag().expect("reservation ETag");
        backend
            .delete_object_if_match(RUSTFS_META_BUCKET, &path, etag)
            .await
            .expect("peer cleanup");
        backend
            .delete_object_unlocked_if_match_fenced(RUSTFS_META_BUCKET, &path, etag, vec![], &fence)
            .await
            .expect("already deleted record");
    }

    #[tokio::test]
    async fn vector_bucket_directory_allocates_distinct_physical_ids_and_sorts_lexicographically() {
        let backend = TestCatalogObjectBackend::default();
        let account = test_account();
        let region = "us-east-1";

        let same_a = allocate_vector_bucket_handle(
            account.clone(),
            region.to_owned(),
            BucketPublicName::try_new("same-public-name".to_owned()).unwrap(),
        )
        .unwrap();
        let same_b = allocate_vector_bucket_handle(
            account.clone(),
            region.to_owned(),
            BucketPublicName::try_new("same-public-name".to_owned()).unwrap(),
        )
        .unwrap();
        assert_ne!(same_a.storage_bucket_id(), same_b.storage_bucket_id());
        assert_ne!(same_a.incarnation(), same_b.incarnation());
        validate_vector_bucket_handle_syntax(&same_a).unwrap();
        validate_vector_bucket_handle_syntax(&same_b).unwrap();

        // Register an S3 Tables bucket entry in the same `.rustfs.sys` backend to verify non-interference.
        let s3_table_store = crate::ObjectTableCatalogStore::new(backend.clone());
        s3_table_store
            .put_table_bucket(crate::test_support::test_bucket_entry("analytics-tables"))
            .await
            .unwrap();

        let boot_id = Uuid::new_v4();
        let created_base = OffsetDateTime::from_unix_timestamp(1_760_000_000).unwrap();
        for (idx, name) in ["zzz", "aaa-bbb", "aaa", "aaa0", "bbb"].into_iter().enumerate() {
            let handle = allocate_vector_bucket_handle(
                account.clone(),
                region.to_owned(),
                BucketPublicName::try_new(name.to_owned()).unwrap(),
            )
            .unwrap();
            let reserved = reserve_vector_bucket(&backend, &handle, Uuid::new_v4(), boot_id, StdDuration::from_secs(30))
                .await
                .unwrap();
            assert!(!reserved.is_committed());
            backend
                .state
                .lock()
                .await
                .bucket_handles
                .insert(handle.storage_bucket_id().as_str().to_owned(), handle.clone());
            let published =
                publish_vector_bucket(&backend, &reserved, created_base + Duration::seconds(i64::try_from(idx).unwrap()))
                    .await
                    .unwrap();
            assert!(published.is_committed());
            assert_eq!(published.bucket_handle(), &handle);
        }

        // Leave one uncommitted `Reserved` entry interleaved in the `aaa*` range.
        let uncommitted_name = BucketPublicName::try_new("aaa-reserved".to_owned()).unwrap();
        let uncommitted_handle =
            allocate_vector_bucket_handle(account.clone(), region.to_owned(), uncommitted_name.clone()).unwrap();
        let uncommitted =
            reserve_vector_bucket(&backend, &uncommitted_handle, Uuid::new_v4(), boot_id, StdDuration::from_secs(30))
                .await
                .unwrap();
        assert!(!uncommitted.is_committed());
        assert!(
            resolve_committed_vector_bucket(&backend, &account, region, &uncommitted_name)
                .await
                .unwrap()
                .is_none()
        );
        assert!(matches!(
            verify_committed_vector_bucket(&backend, &uncommitted_handle).await,
            Err(TableCatalogStoreError::NotFound(_))
        ));

        // Walk committed entries across pages of size 2 and verify exact ASCII byte order.
        let mut collected = Vec::new();
        let mut after: Option<String> = None;
        loop {
            let page = list_committed_vector_buckets_raw_page(
                &backend,
                &account,
                region,
                None,
                after.as_deref(),
                NonZeroUsize::new(2).unwrap(),
            )
            .await
            .unwrap();
            for entry in &page.entries {
                collected.push(entry.bucket_handle().public_name().as_str().to_owned());
            }
            if !page.is_truncated {
                break;
            }
            after = page.last_key_name;
            assert!(after.is_some());
        }
        assert_eq!(collected, vec!["aaa", "aaa-bbb", "aaa0", "bbb", "zzz"]);

        // Prefix scan for `aaa` skips `aaa-reserved` and stops cleanly before `bbb`.
        let prefix_page =
            list_committed_vector_buckets_raw_page(&backend, &account, region, Some("aaa"), None, NonZeroUsize::new(10).unwrap())
                .await
                .unwrap();
        let prefix_names: Vec<_> = prefix_page
            .entries
            .iter()
            .map(|entry| entry.bucket_handle().public_name().as_str())
            .collect();
        assert_eq!(prefix_names, vec!["aaa", "aaa-bbb", "aaa0"]);
        assert!(!prefix_page.is_truncated);

        // End-of-directory prefix `zzz` seeks directly to `zzz`.
        let tail_page =
            list_committed_vector_buckets_raw_page(&backend, &account, region, Some("zzz"), None, NonZeroUsize::new(10).unwrap())
                .await
                .unwrap();
        assert_eq!(tail_page.entries.len(), 1);
        assert_eq!(tail_page.entries[0].bucket_handle().public_name().as_str(), "zzz");
        assert_eq!(tail_page.stats.catalog_keys_listed, 1);

        // Reserved recovery scan sees only the uncommitted reservation.
        let reserved_only = list_pending_vector_buckets(&backend, &account, region, None)
            .await
            .unwrap()
            .entries;
        assert_eq!(reserved_only.len(), 1);
        assert_eq!(reserved_only[0].as_ref().unwrap().bucket_handle(), &uncommitted_handle);

        // S3 Tables catalog bucket entry remains untouched.
        let table_bucket = s3_table_store
            .get_table_bucket("analytics-tables")
            .await
            .unwrap()
            .expect("S3 table bucket intact");
        assert_eq!(table_bucket.catalog_type, crate::TABLE_BUCKET_CATALOG_TYPE);
    }

    #[tokio::test]
    async fn vector_bucket_directory_recovery_advances_past_unreadable_records() {
        let backend = TestCatalogObjectBackend::default();
        let account = test_account();
        let region = "us-east-1";
        let prefix = vector_bucket_directory_scope_prefix(&account, region).unwrap();
        for index in 0..128 {
            backend
                .put_object(
                    RUSTFS_META_BUCKET,
                    &format!("{prefix}bad-{index:03}"),
                    b"{".to_vec(),
                    TableCatalogPutPrecondition::IfAbsent,
                )
                .await
                .unwrap();
        }
        let name = BucketPublicName::try_new("recover-next".to_owned()).unwrap();
        let handle = allocate_vector_bucket_handle(account.clone(), region.to_owned(), name).unwrap();
        let pending = reserve_vector_bucket(&backend, &handle, Uuid::new_v4(), Uuid::new_v4(), StdDuration::ZERO)
            .await
            .unwrap();
        let first = list_pending_vector_buckets(&backend, &account, region, None).await.unwrap();
        assert_eq!(first.entries.len(), 128);
        assert!(first.entries.iter().all(Result::is_err));
        let marker = first.next_marker.expect("continue after the failed page");
        let second = list_pending_vector_buckets(&backend, &account, region, Some(&marker))
            .await
            .unwrap();
        assert!(second.next_marker.is_none());
        assert_eq!(second.entries.len(), 1);
        assert_eq!(second.entries[0].as_ref().unwrap(), &pending);
    }

    #[tokio::test]
    async fn vector_bucket_directory_fences_delayed_publish_and_cleanup_across_recreation() {
        let backend = TestCatalogObjectBackend::default();
        let account = test_account();
        let region = "us-east-1";
        let name = BucketPublicName::try_new("pending-cleanup".to_owned()).unwrap();
        let handle = allocate_vector_bucket_handle(account.clone(), region.to_owned(), name.clone()).unwrap();
        let reserved = reserve_vector_bucket(&backend, &handle, Uuid::new_v4(), Uuid::new_v4(), StdDuration::ZERO)
            .await
            .unwrap();
        backend
            .state
            .lock()
            .await
            .bucket_handles
            .insert(handle.storage_bucket_id().as_str().to_owned(), handle.clone());
        let aborting = begin_vector_bucket_cleanup(&backend, &reserved).await.unwrap();
        assert_eq!(aborting.record.phase, VectorBucketDirectoryPhase::Aborting);
        assert_ne!(aborting.etag().unwrap(), reserved.etag().unwrap());
        assert!(verify_vector_bucket_snapshot(&backend, &reserved).await.is_err());
        assert!(matches!(
            publish_vector_bucket(&backend, &reserved, OffsetDateTime::now_utc()).await,
            Err(TableCatalogStoreError::Conflict(_))
        ));
        assert!(finish_vector_bucket_cleanup(&backend, &reserved).await.is_err());
        assert_eq!(begin_vector_bucket_cleanup(&backend, &aborting).await.unwrap(), aborting);
        let replacement = allocate_vector_bucket_handle(account.clone(), region.to_owned(), name.clone()).unwrap();
        assert!(
            reserve_vector_bucket(&backend, &replacement, Uuid::new_v4(), Uuid::new_v4(), StdDuration::ZERO)
                .await
                .is_err()
        );
        let mut stale_etag_aborting = aborting.clone();
        stale_etag_aborting.reference = CatalogMetadataRef::from_read(
            aborting.reference.object_key().clone(),
            &TableCatalogObject {
                data: serde_json::to_vec(&aborting.record).unwrap(),
                etag: Some("stale-etag".to_owned()),
                body_revision: None,
                mod_time: None,
            },
        )
        .unwrap();
        assert!(finish_vector_bucket_cleanup(&backend, &stale_etag_aborting).await.is_err());
        finish_vector_bucket_cleanup(&backend, &aborting).await.unwrap();
        finish_vector_bucket_cleanup(&backend, &aborting).await.unwrap();
        let next = reserve_vector_bucket(&backend, &replacement, Uuid::new_v4(), Uuid::new_v4(), StdDuration::ZERO)
            .await
            .unwrap();
        finish_vector_bucket_cleanup(&backend, &aborting).await.unwrap();
        verify_vector_bucket_snapshot(&backend, &next).await.unwrap();
    }

    #[tokio::test]
    async fn vector_bucket_directory_enforces_conditional_reserve_publish_abort_and_pr03_updates() {
        let backend = TestCatalogObjectBackend::default();
        let account = test_account();
        let region = "us-east-1";
        let public_name = BucketPublicName::try_new("contested-bucket".to_owned()).unwrap();

        let handle_1 = allocate_vector_bucket_handle(account.clone(), region.to_owned(), public_name.clone()).unwrap();
        let handle_2 = allocate_vector_bucket_handle(account.clone(), region.to_owned(), public_name.clone()).unwrap();
        let barrier = Arc::new(tokio::sync::Barrier::new(2));

        let b1 = backend.clone();
        let h1 = handle_1.clone();
        let bar1 = barrier.clone();
        let t1 = tokio::spawn(async move {
            bar1.wait().await;
            reserve_vector_bucket(&b1, &h1, Uuid::new_v4(), Uuid::new_v4(), StdDuration::from_secs(30)).await
        });
        let b2 = backend.clone();
        let h2 = handle_2.clone();
        let bar2 = barrier.clone();
        let t2 = tokio::spawn(async move {
            bar2.wait().await;
            reserve_vector_bucket(&b2, &h2, Uuid::new_v4(), Uuid::new_v4(), StdDuration::from_secs(30)).await
        });

        let (r1, r2) = tokio::join!(t1, t2);
        let (r1, r2) = (r1.unwrap(), r2.unwrap());
        assert_eq!(usize::from(r1.is_ok()) + usize::from(r2.is_ok()), 1);
        let winner = r1.or(r2).unwrap();
        let winner_handle = winner.bucket_handle().clone();
        let loser_handle = if winner_handle == handle_1 {
            handle_2.clone()
        } else {
            handle_1.clone()
        };

        // Conditional update rejects uncommitted `Reserved` entries.
        assert!(matches!(
            conditionally_update_vector_bucket_directory(
                &backend,
                &winner_handle,
                None,
                None,
                VectorBucketDirectoryUpdate::UnbindCommitted
            )
            .await,
            Err(TableCatalogStoreError::Conflict(_))
        ));

        backend
            .state
            .lock()
            .await
            .bucket_handles
            .insert(winner_handle.storage_bucket_id().as_str().to_owned(), winner_handle.clone());
        let created_t0 = OffsetDateTime::from_unix_timestamp(1_760_001_000).unwrap();
        let committed = publish_vector_bucket(&backend, &winner, created_t0).await.unwrap();
        assert!(committed.is_committed());
        assert_eq!(committed.created_at().unwrap(), created_t0);

        // The original reservation no longer authorizes deletion after publication.
        assert!(matches!(
            begin_vector_bucket_cleanup(&backend, &winner).await,
            Err(TableCatalogStoreError::Conflict(_))
        ));

        // Stale / wrong handle and wrong ETag are rejected on conditional updates.
        assert!(matches!(
            conditionally_update_vector_bucket_directory(
                &backend,
                &loser_handle,
                None,
                None,
                VectorBucketDirectoryUpdate::UnbindCommitted
            )
            .await,
            Err(TableCatalogStoreError::Conflict(_))
        ));
        assert!(matches!(
            conditionally_update_vector_bucket_directory(
                &backend,
                &winner_handle,
                Some("wrong-etag"),
                None,
                VectorBucketDirectoryUpdate::UnbindCommitted
            )
            .await,
            Err(TableCatalogStoreError::Conflict(_))
        ));

        // Conditional `ReplaceCommitted` updates `created_at` with IfMatch.
        let created_t1 = created_t0 + Duration::seconds(42);
        let mut updated_record = committed.record.clone();
        updated_record.created_at = Some(format_utc_rfc3339(created_t1).unwrap());
        let replaced = conditionally_update_vector_bucket_directory(
            &backend,
            &winner_handle,
            Some(committed.etag().unwrap()),
            None,
            VectorBucketDirectoryUpdate::ReplaceCommitted(Box::new(updated_record)),
        )
        .await
        .unwrap()
        .expect("updated snapshot");
        assert_eq!(replaced.created_at().unwrap(), created_t1);

        // Conditional `UnbindCommitted` (PR 03 hook) removes the committed binding and frees the name.
        let unbound = conditionally_update_vector_bucket_directory(
            &backend,
            &winner_handle,
            Some(replaced.etag().unwrap()),
            None,
            VectorBucketDirectoryUpdate::UnbindCommitted,
        )
        .await
        .unwrap();
        assert!(unbound.is_none());
        assert!(
            resolve_committed_vector_bucket(&backend, &account, region, &public_name)
                .await
                .unwrap()
                .is_none()
        );

        // Recreate under the same public name allocates and publishes a fresh physical handle.
        let recreated_handle = allocate_vector_bucket_handle(account.clone(), region.to_owned(), public_name.clone()).unwrap();
        assert_ne!(recreated_handle.storage_bucket_id(), winner_handle.storage_bucket_id());
        let recreated_res =
            reserve_vector_bucket(&backend, &recreated_handle, Uuid::new_v4(), Uuid::new_v4(), StdDuration::from_secs(30))
                .await
                .unwrap();
        backend
            .state
            .lock()
            .await
            .bucket_handles
            .insert(recreated_handle.storage_bucket_id().as_str().to_owned(), recreated_handle.clone());
        let recreated = publish_vector_bucket(&backend, &recreated_res, created_t1 + Duration::seconds(10))
            .await
            .unwrap();
        assert_eq!(recreated.bucket_handle(), &recreated_handle);

        // Verify runtime abandonment rules (in-flight guard vs dropped guard vs restart).
        let runtime = VectorBucketDirectoryRuntime::new(StdDuration::from_secs(30));
        let active_id = Uuid::new_v4();
        let guard = runtime.register_active_reservation(active_id);
        let temp_handle = allocate_vector_bucket_handle(
            account.clone(),
            region.to_owned(),
            BucketPublicName::try_new("lease-check-bucket".to_owned()).unwrap(),
        )
        .unwrap();
        let active_snap = reserve_vector_bucket(&backend, &temp_handle, active_id, runtime.boot_id(), runtime.lease_duration())
            .await
            .unwrap();
        let now = OffsetDateTime::now_utc();
        assert!(!runtime.is_reservation_abandoned(&active_snap.record, now, false).unwrap());
        drop(guard);
        assert!(runtime.is_reservation_abandoned(&active_snap.record, now, false).unwrap());

        let other_runtime = VectorBucketDirectoryRuntime::new(StdDuration::from_secs(30));
        assert!(
            !other_runtime
                .is_reservation_abandoned(&active_snap.record, now, false)
                .unwrap()
        );
        assert!(
            other_runtime
                .is_reservation_abandoned(&active_snap.record, now, true)
                .unwrap()
        );
        assert!(
            other_runtime
                .is_reservation_abandoned(&active_snap.record, now + Duration::seconds(60), false)
                .unwrap()
        );
    }

    #[tokio::test]
    async fn pending_bucket_retirement_pre_unbind_rollback_and_multi_generation_queue() {
        let backend = TestCatalogObjectBackend::default();
        let account = test_account();
        let region = "us-east-1";
        let public_name = BucketPublicName::try_new("retire-recreate-bucket".to_owned()).unwrap();
        let base_time = OffsetDateTime::from_unix_timestamp(1_710_000_000).unwrap();

        let register_and_publish = |handle: BucketHandle, offset_secs: i64| {
            let backend = backend.clone();
            async move {
                backend
                    .state
                    .lock()
                    .await
                    .bucket_handles
                    .insert(handle.storage_bucket_id().as_str().to_owned(), handle.clone());
                let res = reserve_vector_bucket(&backend, &handle, Uuid::new_v4(), Uuid::new_v4(), StdDuration::from_secs(30))
                    .await
                    .unwrap();
                publish_vector_bucket(&backend, &res, base_time + Duration::seconds(offset_secs))
                    .await
                    .unwrap()
            }
        };

        let gen1 = allocate_vector_bucket_handle(account.clone(), region.to_owned(), public_name.clone()).unwrap();
        let gen1_committed = register_and_publish(gen1.clone(), 0).await;

        // 1. Simulated crash after staging pending retirement record, BEFORE single conditional directory unbind.
        let unbind_err = unbind_vector_bucket_for_retirement(
            &backend,
            &gen1,
            Some(gen1_committed.etag().unwrap()),
            None,
            |_staged| async move { Err(TableCatalogStoreError::Unavailable("simulated crash before unbind".to_string())) },
        )
        .await
        .unwrap_err();
        assert!(matches!(unbind_err, TableCatalogStoreError::Unavailable(_)));

        // Directory entry remains Committed for gen1, so committed retirement check returns false!
        assert!(
            lookup_pending_vector_bucket_retirement(&backend, &gen1)
                .await
                .unwrap()
                .is_some()
        );
        assert!(!is_committed_pending_vector_bucket_retirement(&backend, &gen1).await.unwrap());
        assert_eq!(
            resolve_committed_vector_bucket(&backend, &account, region, &public_name)
                .await
                .unwrap()
                .unwrap()
                .bucket_handle(),
            &gen1
        );
        // Recovery rolls back the uncommitted staged record while leaving gen1 intact.
        assert_eq!(
            reconcile_pending_vector_bucket_retirement(&backend, &gen1, None)
                .await
                .unwrap(),
            PendingVectorBucketRetirementStatus::RolledBackPreCommit
        );
        assert!(
            lookup_pending_vector_bucket_retirement(&backend, &gen1)
                .await
                .unwrap()
                .is_none()
        );
        assert_eq!(
            resolve_committed_vector_bucket(&backend, &account, region, &public_name)
                .await
                .unwrap()
                .unwrap()
                .bucket_handle(),
            &gen1
        );

        // 2. Commit unbind for gen1, immediately recreate gen2 and unbind gen2, then recreate gen3:
        //    both gen1 and gen2 pending retirement records remain queued independently.
        let gen1_pending =
            unbind_vector_bucket_for_retirement(&backend, &gen1, Some(gen1_committed.etag().unwrap()), None, |_| async {
                Ok(())
            })
            .await
            .unwrap();
        assert!(
            resolve_committed_vector_bucket(&backend, &account, region, &public_name)
                .await
                .unwrap()
                .is_none()
        );
        assert!(is_committed_pending_vector_bucket_retirement(&backend, &gen1).await.unwrap());

        let gen2 = allocate_vector_bucket_handle(account.clone(), region.to_owned(), public_name.clone()).unwrap();
        let gen2_committed = register_and_publish(gen2.clone(), 10).await;
        let gen2_pending =
            unbind_vector_bucket_for_retirement(&backend, &gen2, Some(gen2_committed.etag().unwrap()), None, |_| async {
                Ok(())
            })
            .await
            .unwrap();

        let gen3 = allocate_vector_bucket_handle(account.clone(), region.to_owned(), public_name.clone()).unwrap();
        let _gen3_committed = register_and_publish(gen3.clone(), 20).await;
        assert!(!is_committed_pending_vector_bucket_retirement(&backend, &gen3).await.unwrap());

        let page = list_pending_vector_bucket_retirements(&backend, &account, region, None)
            .await
            .unwrap();
        let mut queued: Vec<BucketHandle> = page.entries.into_iter().map(|entry| entry.unwrap().handle).collect();
        queued.sort_by(|a, b| a.storage_bucket_id().as_str().cmp(b.storage_bucket_id().as_str()));
        let mut expected = vec![gen1.clone(), gen2.clone()];
        expected.sort_by(|a, b| a.storage_bucket_id().as_str().cmp(b.storage_bucket_id().as_str()));
        assert_eq!(queued, expected);

        assert!(matches!(
            reconcile_pending_vector_bucket_retirement(&backend, &gen1, None)
                .await
                .unwrap(),
            PendingVectorBucketRetirementStatus::Committed(_)
        ));
        finish_pending_vector_bucket_retirement(&backend, &gen1_pending)
            .await
            .unwrap();
        finish_pending_vector_bucket_retirement(&backend, &gen2_pending)
            .await
            .unwrap();
        assert!(
            list_pending_vector_bucket_retirements(&backend, &account, region, None)
                .await
                .unwrap()
                .entries
                .is_empty()
        );
        assert_eq!(
            resolve_committed_vector_bucket(&backend, &account, region, &public_name)
                .await
                .unwrap()
                .unwrap()
                .bucket_handle(),
            &gen3
        );
    }

    #[tokio::test]
    async fn reconcile_pending_bucket_retirement_repairs_resurrected_entry_and_classifies_draining_conflicts() {
        let backend = TestCatalogObjectBackend::default();
        let account = AccountNamespaceId::empty();
        let region = "us-east-1";
        let public_name = BucketPublicName::try_new("legacy-resurrected".to_owned()).unwrap();
        let legacy_storage_id = StorageBucketId::try_new(format!("rustfs-v-{}", "b".repeat(48))).unwrap();
        let legacy_handle = BucketHandle::try_from_parts(
            BucketKind::Vector,
            account.clone(),
            region.to_owned(),
            public_name.clone(),
            legacy_storage_id,
            BucketIncarnation::try_new(Uuid::new_v4()).unwrap(),
        )
        .unwrap();

        backend
            .state
            .lock()
            .await
            .bucket_handles
            .insert(legacy_handle.storage_bucket_id().as_str().to_owned(), legacy_handle.clone());
        let reservation =
            reserve_vector_bucket(&backend, &legacy_handle, Uuid::new_v4(), Uuid::new_v4(), StdDuration::from_secs(30))
                .await
                .unwrap();
        let committed = publish_vector_bucket(&backend, &reservation, OffsetDateTime::from_unix_timestamp(100).unwrap())
            .await
            .unwrap();
        let pending =
            unbind_vector_bucket_for_retirement(&backend, &legacy_handle, Some(committed.etag().unwrap()), None, |_| async {
                Ok(())
            })
            .await
            .unwrap();

        // Simulate a hypothetical older peer re-inserting `legacy_handle` as `Committed`
        // under a brand-new `reservation_id` after the original directory unbind committed.
        import_legacy_vector_bucket(
            &backend,
            &legacy_handle,
            OffsetDateTime::from_unix_timestamp(100).unwrap(),
            Uuid::new_v4(),
        )
        .await
        .unwrap();
        let resurrected = resolve_committed_vector_bucket(&backend, &account, region, &public_name)
            .await
            .unwrap()
            .expect("resurrected entry present before reconciliation");
        assert_ne!(resurrected.record.reservation_id, pending.record.directory_reservation_id);

        // Reconciliation must NOT treat a different reservation/ETag as `RolledBackPreCommit`;
        // it must repair/unbind the resurrected entry and preserve `Committed` retirement status.
        let status = reconcile_pending_vector_bucket_retirement(&backend, &legacy_handle, None)
            .await
            .unwrap();
        assert!(
            matches!(status, PendingVectorBucketRetirementStatus::Committed(_)),
            "expected Committed retirement after repairing resurrected entry, got {status:?}"
        );
        assert!(
            resolve_committed_vector_bucket(&backend, &account, region, &public_name)
                .await
                .unwrap()
                .is_none(),
            "resurrected directory entry must be unbound by reconciliation"
        );
        assert!(
            lookup_pending_vector_bucket_retirement(&backend, &legacy_handle)
                .await
                .unwrap()
                .is_some(),
            "pending retirement record must remain durable until physical cleanup finishes"
        );

        for draining_msg in [
            "NeedsRecovery:test",
            "Catalog commit has no complete committed result",
            "maintenance job remains unfinished or unresolved",
            "data retirement still has unresolved targets",
            "Deleted resource lacks retirement binding",
            "retirement progress is missing",
        ] {
            assert!(
                crate::is_vector_bucket_delete_draining_conflict(&TableCatalogStoreError::Conflict(draining_msg.to_owned())),
                "expected draining conflict classification for {draining_msg}"
            );
        }
        assert!(!crate::is_vector_bucket_delete_draining_conflict(&TableCatalogStoreError::Conflict(
            "Vector bucket contains an active index".to_owned()
        )));
        assert!(!crate::is_vector_bucket_delete_draining_conflict(&TableCatalogStoreError::Invalid(
            "corrupt record".to_owned()
        )));
    }
}
