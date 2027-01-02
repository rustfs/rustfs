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

use super::msgp_decode::{read_msgp_ext8_time, skip_msgp_value, write_msgp_time};
use super::object_lock::ObjectLockApi;
use super::versioning::VersioningApi;
use super::{quota::BucketQuota, target::BucketTargets};
use crate::bucket::replication::invalid_replication_config_status_field;
use crate::bucket::utils::{deserialize, serialize};
use crate::config::com::{read_config_preserve_empty, save_config, save_config_with_opts};
use crate::disk::BUCKET_META_PREFIX;
use crate::error::{Error, Result};
use crate::object_api::WriteCompletion;
use crate::runtime::sources as runtime_sources;
use crate::storage_api_contracts::bucket::{
    AccountNamespaceId, BucketHandle, BucketIncarnation, BucketKind, BucketPublicName, StorageBucketId,
};
use crate::store::ECStore;
use byteorder::{BigEndian, ByteOrder, LittleEndian};
use futures::FutureExt as _;
use rustfs_gateway_types::cors_tagging::{PersistedCorsConfiguration as CORSConfiguration, PersistedTagging as Tagging};
use rustfs_gateway_types::persistence::{
    PersistedAccelerateConfiguration as AccelerateConfiguration,
    PersistedBucketEncryptionConfiguration as ServerSideEncryptionConfiguration,
    PersistedBucketLoggingStatus as BucketLoggingStatus, PersistedLifecycleConfiguration,
    PersistedNotificationConfiguration as NotificationConfiguration, PersistedObjectLockConfiguration as ObjectLockConfiguration,
    PersistedPublicAccessBlockConfiguration as PublicAccessBlockConfiguration, PersistedReplicationConfiguration,
    PersistedRequestPaymentConfiguration as RequestPaymentConfiguration,
    PersistedVersioningConfiguration as VersioningConfiguration, PersistedWebsiteConfiguration as WebsiteConfiguration,
};
use rustfs_policy::policy::BucketPolicy;
use serde::Serializer;
use sha2::{Digest, Sha256};
use std::collections::HashMap;
use std::io::{Read, Write};
use std::sync::Arc;
use time::{Date, OffsetDateTime, PrimitiveDateTime, Time as CivilTime, UtcOffset};
use tracing::error;
use uuid::Uuid;

// The persisted Object Lock configuration answers the storage-level trait
// here because this module owns the persisted `ObjectLockConfiguration`.
impl ObjectLockApi for ObjectLockConfiguration {
    fn enabled(&self) -> bool {
        self.object_lock_enabled.as_deref() == Some("Enabled")
    }
}

fn read_msgp_str<R: Read>(rd: &mut R) -> Result<String> {
    let len = rmp::decode::read_str_len(rd)? as usize;
    let mut buf = vec![0u8; len];
    rd.read_exact(&mut buf)?;
    Ok(String::from_utf8(buf)?)
}

fn read_msgp_bool<R: Read>(rd: &mut R) -> Result<bool> {
    let marker = rmp::decode::read_marker(rd).map_err(|e| Error::other(format!("{e:?}")))?;
    match marker {
        rmp::Marker::True => Ok(true),
        rmp::Marker::False => Ok(false),
        rmp::Marker::FixPos(v) => Ok(v != 0),
        rmp::Marker::U8 => Ok(read_u8(rd)? != 0),
        rmp::Marker::U16 => Ok(read_u16_raw(rd)? != 0),
        rmp::Marker::U32 => Ok(read_u32_raw(rd)? != 0),
        rmp::Marker::U64 => Ok(read_u64_raw(rd)? != 0),
        rmp::Marker::I8 => Ok(read_i8_raw(rd)? != 0),
        rmp::Marker::I16 => Ok(read_i16_raw(rd)? != 0),
        rmp::Marker::I32 => Ok(read_i32_raw(rd)? != 0),
        rmp::Marker::I64 => Ok(read_i64_raw(rd)? != 0),
        rmp::Marker::FixNeg(v) => Ok(v != 0),
        _ => Err(Error::other(format!("expected bool or int-like bool, got marker: {marker:?}"))),
    }
}

fn read_msgp_time_value<R: Read>(rd: &mut R) -> Result<OffsetDateTime> {
    let marker = rmp::decode::read_marker(rd).map_err(|e| Error::other(format!("{e:?}")))?;
    match marker {
        rmp::Marker::Null => Ok(OffsetDateTime::UNIX_EPOCH),
        rmp::Marker::Ext8 => read_msgp_ext8_time(rd),
        rmp::Marker::FixArray(len) => read_msgp_legacy_compact_time(rd, u32::from(len)),
        rmp::Marker::Array16 => {
            let len = read_u16_raw(rd)?;
            read_msgp_legacy_compact_time(rd, u32::from(len))
        }
        rmp::Marker::Array32 => {
            let len = read_u32_raw(rd)?;
            read_msgp_legacy_compact_time(rd, len)
        }
        rmp::Marker::Bin8 => {
            let len = usize::from(read_u8(rd)?);
            read_msgp_time_value_from_embedded_bin(rd, len)
        }
        rmp::Marker::Bin16 => {
            let len = usize::from(read_u16_raw(rd)?);
            read_msgp_time_value_from_embedded_bin(rd, len)
        }
        rmp::Marker::Bin32 => {
            let len = read_u32_raw(rd)? as usize;
            read_msgp_time_value_from_embedded_bin(rd, len)
        }
        _ => Err(Error::other(format!("expected time ext or nil, got marker: {marker:?}"))),
    }
}

fn read_u8<R: Read>(rd: &mut R) -> Result<u8> {
    let mut buf = [0u8; 1];
    rd.read_exact(&mut buf)?;
    Ok(buf[0])
}

fn read_u16_raw<R: Read>(rd: &mut R) -> Result<u16> {
    let mut buf = [0u8; 2];
    rd.read_exact(&mut buf)?;
    Ok(BigEndian::read_u16(&buf))
}

fn read_u32_raw<R: Read>(rd: &mut R) -> Result<u32> {
    let mut buf = [0u8; 4];
    rd.read_exact(&mut buf)?;
    Ok(BigEndian::read_u32(&buf))
}

fn read_u64_raw<R: Read>(rd: &mut R) -> Result<u64> {
    let mut buf = [0u8; 8];
    rd.read_exact(&mut buf)?;
    Ok(BigEndian::read_u64(&buf))
}

fn read_i8_raw<R: Read>(rd: &mut R) -> Result<i8> {
    Ok(read_u8(rd)? as i8)
}

fn read_i16_raw<R: Read>(rd: &mut R) -> Result<i16> {
    let mut buf = [0u8; 2];
    rd.read_exact(&mut buf)?;
    Ok(BigEndian::read_i16(&buf))
}

fn read_i32_raw<R: Read>(rd: &mut R) -> Result<i32> {
    let mut buf = [0u8; 4];
    rd.read_exact(&mut buf)?;
    Ok(BigEndian::read_i32(&buf))
}

fn read_i64_raw<R: Read>(rd: &mut R) -> Result<i64> {
    let mut buf = [0u8; 8];
    rd.read_exact(&mut buf)?;
    Ok(BigEndian::read_i64(&buf))
}

fn read_msgp_time_value_from_embedded_bin<R: Read>(rd: &mut R, len: usize) -> Result<OffsetDateTime> {
    let mut buf = vec![0u8; len];
    rd.read_exact(&mut buf)?;
    let mut cur = std::io::Cursor::new(buf);
    read_msgp_time_value(&mut cur)
}

fn read_msgp_legacy_compact_time<R: Read>(rd: &mut R, len: u32) -> Result<OffsetDateTime> {
    if len != 9 {
        return Err(Error::other(format!("invalid legacy compact time len: {len}")));
    }

    let year: i32 = rmp::decode::read_int(rd).map_err(|e| Error::other(format!("{e:?}")))?;
    let ordinal: u16 = rmp::decode::read_int(rd).map_err(|e| Error::other(format!("{e:?}")))?;
    let hour: u8 = rmp::decode::read_int(rd).map_err(|e| Error::other(format!("{e:?}")))?;
    let minute: u8 = rmp::decode::read_int(rd).map_err(|e| Error::other(format!("{e:?}")))?;
    let second: u8 = rmp::decode::read_int(rd).map_err(|e| Error::other(format!("{e:?}")))?;
    let nanosecond: u32 = rmp::decode::read_int(rd).map_err(|e| Error::other(format!("{e:?}")))?;
    let offset_hour: i8 = rmp::decode::read_int(rd).map_err(|e| Error::other(format!("{e:?}")))?;
    let offset_minute: i8 = rmp::decode::read_int(rd).map_err(|e| Error::other(format!("{e:?}")))?;
    let offset_second: i8 = rmp::decode::read_int(rd).map_err(|e| Error::other(format!("{e:?}")))?;

    let date =
        Date::from_ordinal_date(year, ordinal).map_err(|e| Error::other(format!("invalid legacy compact time date: {e}")))?;
    let time = CivilTime::from_hms_nano(hour, minute, second, nanosecond)
        .map_err(|e| Error::other(format!("invalid legacy compact time time: {e}")))?;
    let offset = UtcOffset::from_hms(offset_hour, offset_minute, offset_second)
        .map_err(|e| Error::other(format!("invalid legacy compact time offset: {e}")))?;

    Ok(PrimitiveDateTime::new(date, time)
        .assume_offset(offset)
        .to_offset(UtcOffset::UTC))
}

fn read_msgp_bin<R: Read>(rd: &mut R) -> Result<Vec<u8>> {
    let marker = rmp::decode::read_marker(rd).map_err(|e| Error::other(format!("{e:?}")))?;
    match marker {
        rmp::Marker::Null => Ok(Vec::new()),
        rmp::Marker::Bin8 => {
            let len = usize::from(read_u8(rd)?);
            read_exact_bytes(rd, len)
        }
        rmp::Marker::Bin16 => {
            let len = usize::from(read_u16_raw(rd)?);
            read_exact_bytes(rd, len)
        }
        rmp::Marker::Bin32 => {
            let len = read_u32_raw(rd)? as usize;
            read_exact_bytes(rd, len)
        }
        rmp::Marker::FixArray(len) => read_msgp_legacy_byte_array(rd, u32::from(len)),
        rmp::Marker::Array16 => {
            let len = read_u16_raw(rd)?;
            read_msgp_legacy_byte_array(rd, u32::from(len))
        }
        rmp::Marker::Array32 => {
            let len = read_u32_raw(rd)?;
            read_msgp_legacy_byte_array(rd, len)
        }
        _ => Err(Error::other(format!("expected bin or byte array, got marker: {marker:?}"))),
    }
}

fn read_exact_bytes<R: Read>(rd: &mut R, len: usize) -> Result<Vec<u8>> {
    let mut buf = vec![0u8; len];
    rd.read_exact(&mut buf)?;
    Ok(buf)
}

fn read_msgp_legacy_byte_array<R: Read>(rd: &mut R, len: u32) -> Result<Vec<u8>> {
    let mut buf = Vec::with_capacity(len as usize);
    for _ in 0..len {
        let value: i64 = rmp::decode::read_int(rd).map_err(|e| Error::other(format!("{e:?}")))?;
        let byte = u8::try_from(value).map_err(|_| Error::other(format!("byte value out of range: {value}")))?;
        buf.push(byte);
    }
    Ok(buf)
}

fn write_bin_field<W: Write>(wr: &mut W, key: &str, val: &[u8]) -> Result<()> {
    rmp::encode::write_str(wr, key)?;
    rmp::encode::write_bin(wr, val)?;
    Ok(())
}

fn write_time_field<W: Write>(wr: &mut W, key: &str, value: OffsetDateTime) -> Result<()> {
    rmp::encode::write_str(wr, key)?;
    write_msgp_time(wr, value)
}

pub const BUCKET_METADATA_FILE: &str = ".metadata.bin";
pub const BUCKET_INCARNATION_FILE: &str = ".bucket-incarnation";
pub const BUCKET_METADATA_FORMAT: u16 = 1;
pub const BUCKET_METADATA_VERSION: u16 = 1;

pub const BUCKET_POLICY_CONFIG: &str = "policy.json";
pub const BUCKET_NOTIFICATION_CONFIG: &str = "notification.xml";
pub const BUCKET_LIFECYCLE_CONFIG: &str = "lifecycle.xml";
pub const BUCKET_SSECONFIG: &str = "bucket-encryption.xml";
/// Validate tag entries supplied to the S3 API.
pub fn validate_tag_set_entries(
    tag_set: &[rustfs_gateway_types::cors_tagging::PersistedTag],
) -> std::result::Result<(), &'static str> {
    validate_tag_entries(tag_set, validate_s3_tag_entry)
}

fn validate_tag_entries(
    tag_set: &[rustfs_gateway_types::cors_tagging::PersistedTag],
    mut validate_entry: impl FnMut(&str, &str) -> std::result::Result<(), &'static str>,
) -> std::result::Result<(), &'static str> {
    let mut keys = std::collections::HashSet::with_capacity(tag_set.len());
    for tag in tag_set {
        let key = tag
            .key
            .as_deref()
            .filter(|key| !key.is_empty())
            .ok_or("Tag key cannot be empty")?;
        let value = tag.value.as_deref().ok_or("Tag value cannot be null")?;
        validate_entry(key, value)?;
        if !keys.insert(key) {
            return Err("Cannot provide multiple Tags with the same key");
        }
    }
    Ok(())
}

fn validate_s3_tag_entry(key: &str, value: &str) -> std::result::Result<(), &'static str> {
    fn is_valid_tag_text(value: &str) -> bool {
        static VALID_TAG_TEXT: std::sync::OnceLock<std::result::Result<regex::Regex, regex::Error>> = std::sync::OnceLock::new();
        VALID_TAG_TEXT
            .get_or_init(|| regex::Regex::new(r"^[\p{L}\p{N}\p{Z}+\-=._:/@]*$"))
            .as_ref()
            .is_ok_and(|pattern| pattern.is_match(value))
    }
    if key.encode_utf16().count() > 128 || !is_valid_tag_text(key) {
        return Err("The TagKey you have provided is invalid");
    }
    if value.encode_utf16().count() > 256 || !is_valid_tag_text(value) {
        return Err("The TagValue you have provided is invalid");
    }
    Ok(())
}

pub const MAX_BUCKET_TAGS: usize = 50;

/// Maximum number of metadata headers on a Swift resource.
pub const MAX_SWIFT_METADATA_COUNT: usize = 90;
/// Maximum byte length of a Swift metadata value.
pub const MAX_SWIFT_METADATA_VALUE_SIZE: usize = 256;

/// Prefix for Swift account metadata persisted in tagging.xml.
pub const SWIFT_ACCOUNT_META_TAG_PREFIX: &str = "swift-account-meta-";
/// Prefix for Swift container metadata persisted in tagging.xml.
pub const SWIFT_CONTAINER_META_TAG_PREFIX: &str = "swift-meta-";

/// Marks a bucket whose shared tag config contains Swift-owned metadata.
/// The key cannot be supplied through S3's tag alphabet.
pub const SWIFT_TAGGING_MARKER: &str = "!rustfs-swift-metadata";

/// Whether a persisted tag belongs to Swift's internal metadata namespace.
pub fn is_swift_bucket_metadata_tag_key(key: &str) -> bool {
    matches!(
        key,
        "swift-acl-read" | "swift-acl-write" | "swift-versions-location" | SWIFT_TAGGING_MARKER
    ) || key.starts_with(SWIFT_ACCOUNT_META_TAG_PREFIX)
        || key.starts_with(SWIFT_CONTAINER_META_TAG_PREFIX)
}

fn validate_persisted_bucket_tags(
    tags: &[rustfs_gateway_types::cors_tagging::PersistedTag],
) -> std::result::Result<(), &'static str> {
    const SWIFT_ACL_MAX_BYTES: usize = 8192;
    const SWIFT_META_NAME_MAX_BYTES: usize = 128;
    const MAX_PERSISTED_TAGS: usize = MAX_BUCKET_TAGS + 2 * MAX_SWIFT_METADATA_COUNT + 4;
    if tags.len() > MAX_PERSISTED_TAGS {
        return Err("Too many persisted bucket tags");
    }

    // Swift stores ACLs, versioning and metadata in the same XML as S3 tags.
    // Only those known keys may carry values outside the S3 tag alphabet.
    let mut account_metadata = 0;
    let mut container_metadata = 0;
    let mut s3_tags = 0;
    validate_tag_entries(tags, |key, value| {
        let swift_metadata = key
            .strip_prefix(SWIFT_ACCOUNT_META_TAG_PREFIX)
            .map(|name| (name, &mut account_metadata))
            .or_else(|| {
                key.strip_prefix(SWIFT_CONTAINER_META_TAG_PREFIX)
                    .map(|name| (name, &mut container_metadata))
            });
        if let Some((name, count)) = swift_metadata
            && name.len() <= SWIFT_META_NAME_MAX_BYTES
            && http::HeaderName::from_bytes(name.as_bytes()).is_ok()
            && value.len() <= MAX_SWIFT_METADATA_VALUE_SIZE
            && http::HeaderValue::from_str(value).is_ok()
        {
            *count += 1;
            if *count > MAX_SWIFT_METADATA_COUNT {
                return Err("Too many Swift metadata tags");
            }
            return Ok(());
        }

        if key == SWIFT_TAGGING_MARKER && value == "1" {
            return Ok(());
        }

        let valid_swift_header = match key {
            "swift-acl-read" | "swift-acl-write" => value.len() <= SWIFT_ACL_MAX_BYTES,
            "swift-versions-location" => value.len() <= 256 && !value.is_empty() && !value.contains('/'),
            _ => false,
        };
        if valid_swift_header && http::HeaderValue::from_str(value).is_ok() {
            return Ok(());
        }

        s3_tags += 1;
        if s3_tags > MAX_BUCKET_TAGS {
            return Err("Cannot have more than 50 tags per bucket");
        }
        validate_s3_tag_entry(key, value)
    })
}

pub const BUCKET_TAGGING_CONFIG: &str = "tagging.xml";
pub const BUCKET_QUOTA_CONFIG_FILE: &str = "quota.json";
pub const OBJECT_LOCK_CONFIG: &str = "object-lock.xml";
pub const BUCKET_VERSIONING_CONFIG: &str = "versioning.xml";
pub const BUCKET_REPLICATION_CONFIG: &str = "replication.xml";
pub const BUCKET_TARGETS_FILE: &str = "bucket-targets.json";
pub const BUCKET_CORS_CONFIG: &str = "cors.xml";
pub const BUCKET_LOGGING_CONFIG: &str = "logging.xml";
pub const BUCKET_WEBSITE_CONFIG: &str = "website.xml";
pub const BUCKET_ACCELERATE_CONFIG: &str = "accelerate.xml";
pub const BUCKET_REQUEST_PAYMENT_CONFIG: &str = "request-payment.xml";
pub const BUCKET_PUBLIC_ACCESS_BLOCK_CONFIG: &str = "public-access-block.xml";
pub const BUCKET_ACL_CONFIG: &str = "bucket-acl.json";
pub const BUCKET_TABLE_CONFIG: &str = "table-bucket.json";
pub const BUCKET_DURABILITY_CONFIG: &str = "durability.json";
pub const BUCKET_ETAG_CONFIG: &str = "etag.json";
pub const BUCKET_ON_DEMAND_MIGRATION_CONFIG: &str = "on-demand-migration.json";
/// The bucket engine binding (`rustfs_bucket_engine::BUCKET_ENGINE_CONFIG_FILE`), stored opaquely.
pub const BUCKET_ENGINE_CONFIG: &str = "engine.json";
pub const BUCKET_TABLE_RESERVED_PREFIX: &str = ".rustfs-table";
pub const BUCKET_TABLE_CATALOG_META_PREFIX: &str = "s3tables/catalog";
pub const BUCKET_TABLE_CATALOG_TABLE_BUCKETS_PREFIX: &str = "table-buckets";

/// Refusal to act on a stored sub-configuration whose bytes exist but cannot
/// be parsed. Carried inside [`Error::other`] so callers can tell it apart
/// from a storage fault with [`is_unreadable_config_error`].
#[derive(Debug, Clone)]
pub struct UnreadableBucketConfig {
    pub bucket: String,
    pub config_file: String,
    /// Length of the stored bytes that failed to parse.
    pub raw_len: usize,
}

impl std::fmt::Display for UnreadableBucketConfig {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "persisted bucket configuration {} ({} bytes) for bucket {} cannot be parsed; back up the stored bytes (rustfs inspect bucket-meta), then replace or delete the configuration",
            self.config_file, self.raw_len, self.bucket
        )
    }
}

impl std::error::Error for UnreadableBucketConfig {}

pub fn is_unreadable_config_error(err: &Error) -> bool {
    unreadable_config_refusal(err).is_some()
}

pub fn unreadable_config_refusal(err: &Error) -> Option<&UnreadableBucketConfig> {
    match err {
        Error::Io(io) => io.get_ref().and_then(|inner| inner.downcast_ref::<UnreadableBucketConfig>()),
        _ => None,
    }
}

pub(crate) fn unreadable_config_error(bucket: &str, config_file: &str, raw_len: usize) -> Error {
    Error::other(UnreadableBucketConfig {
        bucket: bucket.to_string(),
        config_file: config_file.to_string(),
        raw_len,
    })
}

/// Stored state of one sub-configuration as left by
/// [`BucketMetadata::parse_all_configs`]: a parse failure keeps the raw bytes
/// and leaves the typed field `None`, which is kept distinct from "no bytes".
///
/// Deliberately has no `Option` conversion or defaulting accessor: folding
/// `Unreadable` into `Absent` is exactly the failure this type exists to stop.
#[derive(Debug)]
pub enum ConfigState<'a, T> {
    /// No bytes are stored.
    Absent,
    /// The stored bytes parsed.
    Valid(&'a T),
    /// Bytes are stored but could not be parsed.
    Unreadable { raw_len: usize },
}

impl<'a, T> ConfigState<'a, T> {
    pub fn of(raw: &[u8], parsed: &'a Option<T>) -> Self {
        match parsed {
            Some(config) => Self::Valid(config),
            None if raw.is_empty() => Self::Absent,
            None => Self::Unreadable { raw_len: raw.len() },
        }
    }

    /// `Ok(None)` when absent; a typed [`UnreadableBucketConfig`] refusal
    /// when the stored bytes cannot be parsed.
    pub fn require(self, bucket: &str, config_file: &str) -> Result<Option<&'a T>> {
        match self {
            Self::Absent => Ok(None),
            Self::Valid(config) => Ok(Some(config)),
            Self::Unreadable { raw_len } => Err(unreadable_config_error(bucket, config_file, raw_len)),
        }
    }
}

/// The XML sub-configurations whose parse failure is retained as
/// [`ConfigState::Unreadable`].
pub const XML_BUCKET_CONFIG_FILES: [&str; 13] = [
    BUCKET_NOTIFICATION_CONFIG,
    BUCKET_LIFECYCLE_CONFIG,
    OBJECT_LOCK_CONFIG,
    BUCKET_VERSIONING_CONFIG,
    BUCKET_SSECONFIG,
    BUCKET_TAGGING_CONFIG,
    BUCKET_REPLICATION_CONFIG,
    BUCKET_CORS_CONFIG,
    BUCKET_LOGGING_CONFIG,
    BUCKET_WEBSITE_CONFIG,
    BUCKET_ACCELERATE_CONFIG,
    BUCKET_REQUEST_PAYMENT_CONFIG,
    BUCKET_PUBLIC_ACCESS_BLOCK_CONFIG,
];

/// The time of an edit made here, for records that sites exchange and order by their time.
///
/// It is later than `replaced`, the time of the record that it replaces, also when that came from a site whose clock is
/// ahead. And it differs from the time of an edit made elsewhere in the same microsecond: a change that reaches two sites
/// at once releases the edits that wait for its lock on both of them, and with equal times each site would take the edit
/// of the other. Where the clock counts no nanoseconds, these digits tell the processes apart.
pub fn local_edit_stamp(replaced: Option<OffsetDateTime>) -> OffsetDateTime {
    edit_stamp(OffsetDateTime::now_utc(), replaced, *EDIT_WRITER)
}

/// Random digits of this process, see [`local_edit_stamp`].
static EDIT_WRITER: std::sync::LazyLock<time::Duration> = std::sync::LazyLock::new(|| {
    use std::hash::{BuildHasher as _, RandomState};
    let digits = RandomState::new().hash_one(std::process::id()) % 999 + 1;
    time::Duration::nanoseconds(digits as i64)
});

fn edit_stamp(now: OffsetDateTime, replaced: Option<OffsetDateTime>, writer: time::Duration) -> OffsetDateTime {
    let whole_micros = |at: OffsetDateTime| at - time::Duration::nanoseconds(i64::from(at.nanosecond() % 1_000));
    match replaced {
        // Two sites can replace the same record, which is ahead of both clocks. The seconds keep the order of their edits,
        // except for the few between which the count starts again.
        Some(replaced) if replaced >= now => {
            let seconds = time::Duration::microseconds(now.unix_timestamp().rem_euclid(1_000));
            whole_micros(replaced).saturating_add(time::Duration::microseconds(1) + seconds + writer)
        }
        _ if now.nanosecond().is_multiple_of(1_000) => now + writer,
        _ => now,
    }
}

/// The same for the expiry rules of a lifecycle configuration.
///
/// Their time is part of the document, which counts milliseconds. So it has to be exact to them as well: with more digits it
/// would be another one here than at the sites that get it. That leaves no room for the digits of the process, and edits with
/// the same time are settled by their content.
fn expiry_edit_stamp(now: OffsetDateTime, replaced: Option<OffsetDateTime>) -> OffsetDateTime {
    let now = now.truncate_to_millisecond();
    match replaced {
        Some(replaced) if replaced >= now => {
            let seconds = time::Duration::milliseconds(now.unix_timestamp().rem_euclid(1_000));
            replaced
                .truncate_to_millisecond()
                .saturating_add(time::Duration::milliseconds(1) + seconds)
        }
        _ => now,
    }
}

/// The clocks of two sites differ by less than this, because they refuse the signed requests of each other beyond it.
const MAX_CLOCK_DIFFERENCE: time::Duration = time::Duration::minutes(15);

/// Whether a lifecycle configuration has rules that travel between sites. A disabled rule counts as well: changing it is an
/// edit.
fn has_expiry_rules(config: &PersistedLifecycleConfiguration) -> bool {
    config
        .rules
        .iter()
        .any(|rule| rule.expiration.is_some() || rule.noncurrent_version_expiration.is_some())
}

fn expiry_rules_edited_at(config: &PersistedLifecycleConfiguration) -> Option<OffsetDateTime> {
    rustfs_lifecycle::parse_lifecycle_date(config.expiry_updated_at.as_deref()?).ok()
}

/// A document is written without the offsets of its dates, so a date that has one is converted before.
fn lifecycle_dates_in_utc(config: &mut PersistedLifecycleConfiguration) -> Result<()> {
    for rule in &mut config.rules {
        let expiration = rule.expiration.iter_mut().filter_map(|expiration| expiration.date.as_mut());
        let transitions = rule
            .transitions
            .iter_mut()
            .flatten()
            .filter_map(|transition| transition.date.as_mut());
        for date in expiration.chain(transitions) {
            let parsed = rustfs_lifecycle::parse_lifecycle_date(date).map_err(Error::other)?;
            if !parsed.offset().is_utc() {
                let utc = parsed
                    .checked_to_offset(time::UtcOffset::UTC)
                    .ok_or_else(|| Error::other("lifecycle date out of range"))?;
                *date = rustfs_lifecycle::format_lifecycle_date(utc).map_err(Error::other)?;
            }
        }
    }
    Ok(())
}

impl BucketMetadata {
    /// Whether the stored XML sub-configuration `config_file` has bytes that
    /// cannot be parsed. Non-XML config files report `false`: they carry their
    /// own unreadable handling (policy, quota, bucket targets).
    pub fn xml_config_unreadable(&self, config_file: &str) -> bool {
        self.xml_config_unreadable_len(config_file).is_some()
    }

    /// Length of the stored bytes of XML sub-configuration `config_file` when
    /// they cannot be parsed; `None` when it is absent, readable, or not an
    /// XML config.
    pub fn xml_config_unreadable_len(&self, config_file: &str) -> Option<usize> {
        fn unreadable<T>(raw: &[u8], parsed: &Option<T>) -> Option<usize> {
            match ConfigState::of(raw, parsed) {
                ConfigState::Unreadable { raw_len } => Some(raw_len),
                ConfigState::Absent | ConfigState::Valid(_) => None,
            }
        }
        match config_file {
            BUCKET_NOTIFICATION_CONFIG => unreadable(&self.notification_config_xml, &self.notification_config),
            BUCKET_LIFECYCLE_CONFIG => unreadable(&self.lifecycle_config_xml, &self.lifecycle_config),
            OBJECT_LOCK_CONFIG => unreadable(&self.object_lock_config_xml, &self.object_lock_config),
            BUCKET_VERSIONING_CONFIG => unreadable(&self.versioning_config_xml, &self.versioning_config),
            BUCKET_SSECONFIG => unreadable(&self.encryption_config_xml, &self.sse_config),
            BUCKET_TAGGING_CONFIG => unreadable(&self.tagging_config_xml, &self.tagging_config),
            BUCKET_REPLICATION_CONFIG => unreadable(&self.replication_config_xml, &self.replication_config),
            BUCKET_CORS_CONFIG => unreadable(&self.cors_config_xml, &self.cors_config),
            BUCKET_LOGGING_CONFIG => unreadable(&self.logging_config_xml, &self.logging_config),
            BUCKET_WEBSITE_CONFIG => unreadable(&self.website_config_xml, &self.website_config),
            BUCKET_ACCELERATE_CONFIG => unreadable(&self.accelerate_config_xml, &self.accelerate_config),
            BUCKET_REQUEST_PAYMENT_CONFIG => unreadable(&self.request_payment_config_xml, &self.request_payment_config),
            BUCKET_PUBLIC_ACCESS_BLOCK_CONFIG => {
                unreadable(&self.public_access_block_config_xml, &self.public_access_block_config)
            }
            _ => None,
        }
    }
}

pub fn table_catalog_path_hash(value: &str) -> String {
    let digest = Sha256::digest(value.as_bytes());
    let mut output = String::with_capacity(digest.len() * 2);
    const HEX: &[u8; 16] = b"0123456789abcdef";
    for byte in digest {
        output.push(char::from(HEX[usize::from(byte >> 4)]));
        output.push(char::from(HEX[usize::from(byte & 0x0f)]));
    }
    output
}

pub fn table_bucket_catalog_metadata_prefix(bucket: &str) -> String {
    format!(
        "{}/{}/{}",
        BUCKET_TABLE_CATALOG_META_PREFIX,
        BUCKET_TABLE_CATALOG_TABLE_BUCKETS_PREFIX,
        table_catalog_path_hash(bucket)
    )
}

/// Internal physical names are reserved even if their identity record is missing.
pub const BUCKET_VECTOR_STORAGE_PREFIX: &str = "rustfs-v-";

/// Returns `true` when `name` matches an allocated physical Vector storage bucket ID
/// (`rustfs-v-` followed by 32 or 48 lowercase ASCII hex digits), avoiding false-positive
/// hijacking of pre-existing general S3 buckets such as `rustfs-v-prod`.
pub fn is_canonical_vector_storage_bucket_id(name: &str) -> bool {
    let Some(suffix) = name.strip_prefix(BUCKET_VECTOR_STORAGE_PREFIX) else {
        return false;
    };
    matches!(suffix.len(), 32 | 48) && suffix.bytes().all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f'))
}

/// Server-owned pagination sessions in physical Vector buckets carry no dataset quota charge.
pub fn is_vector_pagination_session(bucket: &str, object: &str) -> bool {
    if !is_canonical_vector_storage_bucket_id(bucket) {
        return false;
    }
    let Some(path) = object.strip_prefix(".rustfs-table/") else {
        return false;
    };
    let Some((table, file)) = path.split_once("/query-results/") else {
        return false;
    };
    Uuid::parse_str(table).is_ok_and(|id| !id.is_nil())
        && file
            .strip_suffix(".session")
            .is_some_and(|id| id.len() == 64 && id.bytes().all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte)))
}

#[derive(Debug)]
struct BucketIdentityConfigError(&'static str);

impl std::fmt::Display for BucketIdentityConfigError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.0)
    }
}
impl std::error::Error for BucketIdentityConfigError {}

pub(crate) fn identity_config_error(message: &'static str) -> Error {
    Error::other(BucketIdentityConfigError(message))
}

#[derive(Debug, thiserror::Error)]
#[error("bucket incarnation sidecar is missing for new-format metadata: {0}")]
struct MissingIncarnationSidecar(String);

impl Error {
    /// Identifies the strict metadata read that found no sidecar for this bucket.
    pub fn is_missing_incarnation_sidecar(&self, bucket: &str) -> bool {
        matches!(self, Self::Io(error) if error.get_ref()
            .and_then(|source| source.downcast_ref::<MissingIncarnationSidecar>())
            .is_some_and(|missing| missing.0 == bucket))
    }
}

#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
#[serde(deny_unknown_fields)]
struct BucketIdentityRecordV1 {
    version: u16,
    kind: BucketKind,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    binding: Option<VectorBucketIdentityBindingV1>,
}

#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
#[serde(deny_unknown_fields)]
struct VectorBucketIdentityBindingV1 {
    account_namespace_id: String,
    region: String,
    public_name: String,
    storage_bucket_id: String,
    bucket_incarnation_id: Uuid,
}

#[derive(Debug, Clone)]
pub struct BucketMetadata {
    pub name: String,
    pub created: OffsetDateTime,
    pub lock_enabled: bool, // While marked as unused, it may need to be retained
    pub bucket_incarnation_id: Uuid,
    pub(crate) bucket_incarnation_sidecar: bool,
    pub(crate) bucket_creation_committed: bool,
    // A legacy default is not proof of an interrupted creation.
    pub(crate) bucket_creation_commit_record_present: bool,
    // Persisted before directory unbind so base-revision peers observe
    // `BucketCreationCommitted = false` and never re-import retiring legacy
    // 48-hex buckets, while upgraded nodes keep physical bucket metadata
    // readable for background GC and retirement cleanup.
    pub(crate) bucket_retirement_committed: bool,
    pub policy_config_json: Vec<u8>,
    pub notification_config_xml: Vec<u8>,
    pub lifecycle_config_xml: Vec<u8>,
    pub object_lock_config_xml: Vec<u8>,
    pub versioning_config_xml: Vec<u8>,
    pub encryption_config_xml: Vec<u8>,
    pub tagging_config_xml: Vec<u8>,
    pub quota_config_json: Vec<u8>,
    pub replication_config_xml: Vec<u8>,
    pub bucket_targets_config_json: Vec<u8>,
    pub bucket_targets_config_meta_json: Vec<u8>,
    pub cors_config_xml: Vec<u8>,
    pub logging_config_xml: Vec<u8>,
    pub website_config_xml: Vec<u8>,
    pub accelerate_config_xml: Vec<u8>,
    pub request_payment_config_xml: Vec<u8>,
    pub public_access_block_config_xml: Vec<u8>,
    pub bucket_acl_config_json: Vec<u8>,
    pub table_bucket_config_json: Vec<u8>,
    pub bucket_identity_config_json: Vec<u8>,
    pub durability_config_json: Vec<u8>,
    pub on_demand_migration_config_json: Vec<u8>,
    pub etag_config_json: Vec<u8>,
    pub engine_config_json: Vec<u8>,

    pub policy_config_updated_at: OffsetDateTime,
    pub object_lock_config_updated_at: OffsetDateTime,
    pub encryption_config_updated_at: OffsetDateTime,
    pub tagging_config_updated_at: OffsetDateTime,
    pub quota_config_updated_at: OffsetDateTime,
    pub replication_config_updated_at: OffsetDateTime,
    pub versioning_config_updated_at: OffsetDateTime,
    pub lifecycle_config_updated_at: OffsetDateTime,
    pub notification_config_updated_at: OffsetDateTime,
    pub bucket_targets_config_updated_at: OffsetDateTime,
    pub bucket_targets_config_meta_updated_at: OffsetDateTime,
    pub cors_config_updated_at: OffsetDateTime,
    pub logging_config_updated_at: OffsetDateTime,
    pub website_config_updated_at: OffsetDateTime,
    pub accelerate_config_updated_at: OffsetDateTime,
    pub request_payment_config_updated_at: OffsetDateTime,
    pub public_access_block_config_updated_at: OffsetDateTime,
    pub bucket_acl_config_updated_at: OffsetDateTime,
    pub table_bucket_config_updated_at: OffsetDateTime,
    pub durability_config_updated_at: OffsetDateTime,
    pub on_demand_migration_config_updated_at: OffsetDateTime,
    pub etag_config_updated_at: OffsetDateTime,
    pub engine_config_updated_at: OffsetDateTime,

    pub new_field_updated_at: OffsetDateTime,

    pub policy_config: Option<BucketPolicy>,
    pub notification_config: Option<NotificationConfiguration>,
    pub lifecycle_config: Option<PersistedLifecycleConfiguration>,
    pub object_lock_config: Option<ObjectLockConfiguration>,
    pub versioning_config: Option<VersioningConfiguration>,
    pub sse_config: Option<ServerSideEncryptionConfiguration>,
    pub tagging_config: Option<Tagging>,
    pub quota_config: Option<BucketQuota>,
    pub replication_config: Option<PersistedReplicationConfiguration>,
    pub bucket_target_config: Option<BucketTargets>,
    pub bucket_target_config_meta: Option<HashMap<String, String>>,
    pub cors_config: Option<CORSConfiguration>,
    pub logging_config: Option<BucketLoggingStatus>,
    pub website_config: Option<WebsiteConfiguration>,
    pub accelerate_config: Option<AccelerateConfiguration>,
    pub request_payment_config: Option<RequestPaymentConfiguration>,
    pub public_access_block_config: Option<PublicAccessBlockConfiguration>,
    pub bucket_acl_config: Option<String>,
}

impl Default for BucketMetadata {
    fn default() -> Self {
        Self {
            name: Default::default(),
            created: OffsetDateTime::UNIX_EPOCH,
            lock_enabled: Default::default(),
            bucket_incarnation_id: Uuid::nil(),
            bucket_incarnation_sidecar: false,
            bucket_creation_committed: false,
            bucket_creation_commit_record_present: false,
            bucket_retirement_committed: false,
            policy_config_json: Default::default(),
            notification_config_xml: Default::default(),
            lifecycle_config_xml: Default::default(),
            object_lock_config_xml: Default::default(),
            versioning_config_xml: Default::default(),
            encryption_config_xml: Default::default(),
            tagging_config_xml: Default::default(),
            quota_config_json: Default::default(),
            replication_config_xml: Default::default(),
            bucket_targets_config_json: Default::default(),
            bucket_targets_config_meta_json: Default::default(),
            cors_config_xml: Default::default(),
            logging_config_xml: Default::default(),
            website_config_xml: Default::default(),
            accelerate_config_xml: Default::default(),
            request_payment_config_xml: Default::default(),
            public_access_block_config_xml: Default::default(),
            bucket_acl_config_json: Default::default(),
            table_bucket_config_json: Default::default(),
            bucket_identity_config_json: Default::default(),
            durability_config_json: Default::default(),
            on_demand_migration_config_json: Default::default(),
            etag_config_json: Default::default(),
            engine_config_json: Default::default(),
            policy_config_updated_at: OffsetDateTime::UNIX_EPOCH,
            object_lock_config_updated_at: OffsetDateTime::UNIX_EPOCH,
            encryption_config_updated_at: OffsetDateTime::UNIX_EPOCH,
            tagging_config_updated_at: OffsetDateTime::UNIX_EPOCH,
            quota_config_updated_at: OffsetDateTime::UNIX_EPOCH,
            replication_config_updated_at: OffsetDateTime::UNIX_EPOCH,
            versioning_config_updated_at: OffsetDateTime::UNIX_EPOCH,
            lifecycle_config_updated_at: OffsetDateTime::UNIX_EPOCH,
            notification_config_updated_at: OffsetDateTime::UNIX_EPOCH,
            bucket_targets_config_updated_at: OffsetDateTime::UNIX_EPOCH,
            bucket_targets_config_meta_updated_at: OffsetDateTime::UNIX_EPOCH,
            cors_config_updated_at: OffsetDateTime::UNIX_EPOCH,
            logging_config_updated_at: OffsetDateTime::UNIX_EPOCH,
            website_config_updated_at: OffsetDateTime::UNIX_EPOCH,
            accelerate_config_updated_at: OffsetDateTime::UNIX_EPOCH,
            request_payment_config_updated_at: OffsetDateTime::UNIX_EPOCH,
            public_access_block_config_updated_at: OffsetDateTime::UNIX_EPOCH,
            bucket_acl_config_updated_at: OffsetDateTime::UNIX_EPOCH,
            table_bucket_config_updated_at: OffsetDateTime::UNIX_EPOCH,
            durability_config_updated_at: OffsetDateTime::UNIX_EPOCH,
            on_demand_migration_config_updated_at: OffsetDateTime::UNIX_EPOCH,
            etag_config_updated_at: OffsetDateTime::UNIX_EPOCH,
            engine_config_updated_at: OffsetDateTime::UNIX_EPOCH,
            new_field_updated_at: OffsetDateTime::UNIX_EPOCH,
            policy_config: Default::default(),
            notification_config: Default::default(),
            lifecycle_config: Default::default(),
            object_lock_config: Default::default(),
            versioning_config: Default::default(),
            sse_config: Default::default(),
            tagging_config: Default::default(),
            quota_config: Default::default(),
            replication_config: Default::default(),
            bucket_target_config: Default::default(),
            bucket_target_config_meta: Default::default(),
            cors_config: Default::default(),
            logging_config: Default::default(),
            website_config: Default::default(),
            accelerate_config: Default::default(),
            request_payment_config: Default::default(),
            public_access_block_config: Default::default(),
            bucket_acl_config: Default::default(),
        }
    }
}

// Clear the cached value before decoding. Nonempty bytes with no parsed
// value retain the failure for readers. Keep a distinct warning site per config.
macro_rules! refresh_config {
    ($metadata:ident, $name:literal, $decode:path, $raw:ident => $parsed:ident) => {
        $metadata.$parsed = None;
        if !$metadata.$raw.is_empty()
            && let Err(e) = $decode(&$metadata.$raw).map(|c| $metadata.$parsed = Some(c))
        {
            tracing::warn!(
                event = "bucket_metadata_parse_failed",
                component = "ecstore",
                subsystem = "bucket_metadata",
                bucket = %$metadata.name,
                config = $name,
                error = %e,
                "Failed to parse bucket metadata config"
            );
        }
    };
}

impl BucketMetadata {
    pub fn new(name: &str) -> Self {
        BucketMetadata {
            name: name.to_string(),
            bucket_incarnation_id: Uuid::new_v4(),
            ..Default::default()
        }
    }

    /// Metadata for a physically new user bucket. Existing or fabricated legacy
    /// metadata must use [`Self::new`] so upgrades do not rewrite their
    /// durability posture.
    pub fn new_with_default_durability(name: &str) -> Self {
        let mut metadata = Self::new(name);
        metadata.durability_config_json = super::durability::new_bucket_durability_config_json(name);
        metadata.bucket_identity_config_json = br#"{"version":1,"kind":"general"}"#.to_vec();
        metadata
    }

    /// Whether this generation still needs its creation-commit proof.
    ///
    /// The proof is only ever written while the caller holds the bucket
    /// metadata transaction fence; see
    /// `BucketMetadataSys::migrate_bucket_creation_commit`.
    ///
    /// Metadata without an authoritative incarnation sidecar is owned by the
    /// legacy migration path, which mints the sidecar first; it must not be
    /// rewritten by this migration.
    /// Returns `true` when `name` matches an allocated physical Vector storage bucket ID.
    pub fn is_canonical_vector_storage_bucket_id(name: &str) -> bool {
        is_canonical_vector_storage_bucket_id(name)
    }

    pub(crate) fn needs_bucket_creation_commit(&self) -> bool {
        !self.bucket_retirement_committed
            && (self.lock_enabled
                || is_canonical_vector_storage_bucket_id(&self.name)
                || !self.bucket_identity_config_json.is_empty())
            && !self.bucket_creation_committed
            && self.bucket_incarnation_sidecar
            && !self.bucket_incarnation_id.is_nil()
    }

    pub fn save_file_path(&self) -> String {
        bucket_metadata_path(&self.name)
    }

    pub fn versioning(&self) -> bool {
        self.lock_enabled
            || (self.object_lock_config.as_ref().is_some_and(|v| v.enabled())
                || self.versioning_config.as_ref().is_some_and(|v| v.enabled()))
    }

    pub fn object_locking(&self) -> bool {
        self.lock_enabled || self.object_lock_config.as_ref().is_some_and(|v| v.enabled())
    }

    /// Whether an operation that may skip Object Lock checks must keep them.
    /// Stored lock bytes that cannot be parsed leave the lock state unknown,
    /// which must not be read as "no Object Lock".
    pub fn object_lock_checks_required(&self) -> bool {
        self.object_locking() || self.xml_config_unreadable(OBJECT_LOCK_CONFIG)
    }

    fn identity_record(&self) -> Result<Option<BucketIdentityRecordV1>> {
        if self.bucket_identity_config_json.is_empty() {
            return Ok(None);
        }
        let record: BucketIdentityRecordV1 = serde_json::from_slice(&self.bucket_identity_config_json).map_err(Error::other)?;
        if record.version != 1 {
            return Err(identity_config_error("unsupported bucket identity version"));
        }
        Ok(Some(record))
    }

    /// Resolve the persisted family without treating corrupt or missing managed identity as General.
    /// # Errors
    /// Rejects unsupported records, conflicting family markers and incomplete bindings.
    pub fn bucket_kind(&self) -> Result<BucketKind> {
        let canonical_vector_id = is_canonical_vector_storage_bucket_id(&self.name);
        let Some(record) = self.identity_record()? else {
            if canonical_vector_id {
                return Err(identity_config_error("managed bucket identity is missing"));
            }
            return Ok(if self.table_bucket_enabled() {
                BucketKind::Table
            } else {
                BucketKind::General
            });
        };
        match record.kind {
            BucketKind::Vector => {
                let binding = record
                    .binding
                    .ok_or_else(|| identity_config_error("vector bucket binding is missing"))?;
                if !self.name.starts_with(BUCKET_VECTOR_STORAGE_PREFIX)
                    || self.table_bucket_enabled()
                    || binding.storage_bucket_id != self.name
                    || binding.bucket_incarnation_id != self.bucket_incarnation_id
                {
                    return Err(identity_config_error("vector bucket identity conflicts with metadata"));
                }
                let account = AccountNamespaceId::try_new(binding.account_namespace_id).map_err(Error::other)?;
                BucketHandle::try_from_parts(
                    BucketKind::Vector,
                    account,
                    binding.region,
                    BucketPublicName::try_new(binding.public_name).map_err(Error::other)?,
                    StorageBucketId::try_new(binding.storage_bucket_id).map_err(Error::other)?,
                    BucketIncarnation::try_new(binding.bucket_incarnation_id).map_err(Error::other)?,
                )
                .map_err(Error::other)?;
            }
            BucketKind::General | BucketKind::Table | BucketKind::Directory => {
                if canonical_vector_id
                    || record.binding.is_some()
                    || (record.kind == BucketKind::Table) != self.table_bucket_enabled()
                {
                    return Err(identity_config_error("bucket kind conflicts with existing configuration"));
                }
            }
        }
        Ok(record.kind)
    }

    /// Read an identity using deployment authority for legacy General/Table records.
    /// # Errors
    /// Rejects incomplete creation, stale account/region bindings, and missing incarnations.
    pub fn bucket_handle(&self, account: &AccountNamespaceId, region: &str) -> Result<BucketHandle> {
        let kind = self.bucket_kind()?;
        if !self.bucket_incarnation_sidecar || self.bucket_incarnation_id.is_nil() {
            return Err(identity_config_error("bucket incarnation has not been persisted"));
        }
        let (public_name, storage_id) = if kind == BucketKind::Vector {
            if !self.bucket_creation_commit_record_present
                || (!self.bucket_creation_committed && !self.bucket_retirement_committed)
            {
                return Err(identity_config_error("managed bucket creation is incomplete"));
            }
            self.validate_managed_configuration()?;
            let binding = self
                .identity_record()?
                .and_then(|r| r.binding)
                .ok_or_else(|| identity_config_error("vector bucket binding is missing"))?;
            if binding.account_namespace_id != account.as_str() || binding.region != region {
                return Err(identity_config_error("bucket deployment binding mismatch"));
            }
            (binding.public_name, binding.storage_bucket_id)
        } else {
            (self.name.clone(), self.name.clone())
        };
        BucketHandle::try_from_parts(
            kind,
            account.clone(),
            region.to_owned(),
            BucketPublicName::try_new(public_name).map_err(Error::other)?,
            StorageBucketId::try_new(storage_id).map_err(Error::other)?,
            BucketIncarnation::try_new(self.bucket_incarnation_id).map_err(Error::other)?,
        )
        .map_err(Error::other)
    }

    pub(crate) fn is_uncommitted_creation_intent(&self) -> bool {
        self.bucket_creation_commit_record_present && !self.bucket_creation_committed && !self.bucket_retirement_committed
    }

    pub(crate) fn validate_managed_creation_intent(&self, expected: &BucketHandle) -> Result<()> {
        if !self.bucket_creation_commit_record_present
            || self.bucket_incarnation_id.is_nil()
            || self.bucket_incarnation_id != expected.incarnation().as_uuid()
            || !self.is_uncommitted_vector_creation_intent()?
        {
            return Err(Error::PreconditionFailed);
        }
        let binding = self
            .identity_record()?
            .and_then(|record| record.binding)
            .ok_or(Error::PreconditionFailed)?;
        if binding.account_namespace_id != expected.account_namespace_id().as_str()
            || binding.region != expected.region()
            || binding.public_name != expected.public_name().as_str()
            || binding.storage_bucket_id != expected.storage_bucket_id().as_str()
            || binding.bucket_incarnation_id != expected.incarnation().as_uuid()
        {
            return Err(Error::PreconditionFailed);
        }
        Ok(())
    }

    pub(crate) fn validate_managed_bucket_delete_identity(&self, expected: &BucketHandle) -> Result<()> {
        self.validate_managed_bucket_delete_identity_for_recovery(expected, false)
    }

    pub(crate) fn validate_managed_bucket_delete_identity_for_recovery(
        &self,
        expected: &BucketHandle,
        allow_missing_sidecar: bool,
    ) -> Result<()> {
        if self.bucket_kind()? != BucketKind::Vector {
            return Err(Error::PreconditionFailed);
        }
        if (!self.bucket_incarnation_sidecar && !allow_missing_sidecar) || self.bucket_incarnation_id.is_nil() {
            return Err(identity_config_error("bucket incarnation has not been persisted"));
        }
        if !self.bucket_creation_commit_record_present || (!self.bucket_creation_committed && !self.bucket_retirement_committed) {
            return Err(identity_config_error("managed bucket creation is incomplete"));
        }
        self.validate_managed_configuration()?;
        let binding = self
            .identity_record()?
            .and_then(|record| record.binding)
            .ok_or_else(|| identity_config_error("vector bucket binding is missing"))?;
        let account = AccountNamespaceId::try_new(binding.account_namespace_id).map_err(Error::other)?;
        let current = BucketHandle::try_from_parts(
            BucketKind::Vector,
            account,
            binding.region,
            BucketPublicName::try_new(binding.public_name).map_err(Error::other)?,
            StorageBucketId::try_new(binding.storage_bucket_id).map_err(Error::other)?,
            BucketIncarnation::try_new(self.bucket_incarnation_id).map_err(Error::other)?,
        )
        .map_err(Error::other)?;
        if current != *expected {
            return Err(Error::PreconditionFailed);
        }
        Ok(())
    }

    /// Returns `true` when this metadata encodes a `BucketKind::Vector` identity
    /// bound to `(account, region)`.
    ///
    /// # Errors
    /// Fails closed when the persisted bucket kind / identity JSON is corrupt.
    pub fn matches_vector_deployment(&self, account: &AccountNamespaceId, region: &str) -> Result<bool> {
        if self.bucket_kind()? != BucketKind::Vector {
            return Ok(false);
        }
        let binding = self
            .identity_record()?
            .and_then(|record| record.binding)
            .ok_or_else(|| identity_config_error("vector bucket binding is missing"))?;
        Ok(binding.account_namespace_id == account.as_str() && binding.region == region)
    }

    /// Compare the complete current binding with a previously resolved identity.
    /// # Errors
    /// Rejects changed identities, incomplete creation, and unsupported managed configuration.
    pub fn validate_bucket_handle(&self, expected: &BucketHandle) -> Result<()> {
        let current = self.bucket_handle(expected.account_namespace_id(), expected.region())?;
        if current != *expected {
            return Err(identity_config_error("bucket identity changed"));
        }
        Ok(())
    }

    /// Returns `true` when this metadata is a `BucketKind::Vector` creation intent
    /// whose commit record has not yet been finalized (`!bucket_creation_committed`).
    ///
    /// # Errors
    /// Fails closed when the persisted bucket kind / identity JSON is corrupt.
    pub fn is_uncommitted_vector_creation_intent(&self) -> Result<bool> {
        Ok(self.bucket_kind()? == BucketKind::Vector
            && !self.bucket_incarnation_id.is_nil()
            && !self.bucket_retirement_committed
            && (!self.bucket_creation_commit_record_present || !self.bucket_creation_committed))
    }

    /// Returns `true` when this metadata belongs to a `BucketKind::Vector` bucket
    /// that has been fenced for directory retirement (`BucketRetirementCommitted = true`).
    ///
    /// # Errors
    /// Fails closed when the persisted bucket kind / identity JSON is corrupt.
    pub fn is_retiring_vector_bucket(&self) -> Result<bool> {
        Ok(self.bucket_kind()? == BucketKind::Vector && !self.bucket_incarnation_id.is_nil() && self.bucket_retirement_committed)
    }

    #[cfg(any(test, feature = "test-util"))]
    /// Simulates an in-flight uncommitted creation intent for concurrency regression tests.
    #[doc(hidden)]
    pub fn mark_creation_uncommitted_for_test(&mut self) {
        self.bucket_creation_committed = false;
        self.bucket_creation_commit_record_present = true;
    }

    /// Ensure authorization-relevant sub-configurations (`policy_config`,
    /// `sse_config`, and `tagging_config`) decoded cleanly from disk bytes
    /// rather than degrading unreadable bytes to `None`.
    pub(crate) fn validate_managed_authoritative_configs(&self) -> Result<()> {
        use rustfs_policy::policy::Validator as _;

        if let Some(policy) =
            ConfigState::of(&self.policy_config_json, &self.policy_config).require(&self.name, BUCKET_POLICY_CONFIG)?
        {
            policy.is_valid().map_err(Error::other)?;
        }
        ConfigState::of(&self.encryption_config_xml, &self.sse_config).require(&self.name, BUCKET_SSECONFIG)?;
        ConfigState::of(&self.tagging_config_xml, &self.tagging_config).require(&self.name, BUCKET_TAGGING_CONFIG)?;
        Ok(())
    }

    pub(crate) fn set_vector_identity(&mut self, identity: &BucketHandle) -> Result<()> {
        if identity.kind() != BucketKind::Vector
            || identity.storage_bucket_id().as_str() != self.name
            || !self.name.starts_with(BUCKET_VECTOR_STORAGE_PREFIX)
        {
            return Err(identity_config_error("invalid managed bucket creation identity"));
        }
        self.bucket_incarnation_id = identity.incarnation().as_uuid();
        self.bucket_identity_config_json = serde_json::to_vec(&BucketIdentityRecordV1 {
            version: 1,
            kind: BucketKind::Vector,
            binding: Some(VectorBucketIdentityBindingV1 {
                account_namespace_id: identity.account_namespace_id().as_str().to_owned(),
                region: identity.region().to_owned(),
                public_name: identity.public_name().as_str().to_owned(),
                storage_bucket_id: self.name.clone(),
                bucket_incarnation_id: self.bucket_incarnation_id,
            }),
        })
        .map_err(Error::other)?;
        Ok(())
    }

    pub(crate) fn managed_config_mutation_data(
        &self,
        mutation: crate::storage_api_contracts::bucket::ManagedBucketConfigMutation,
    ) -> Result<Vec<u8>> {
        use crate::storage_api_contracts::bucket::ManagedBucketConfigMutation;
        use rustfs_gateway_types::cors_tagging::PersistedTag;
        use rustfs_policy::policy::Validator as _;

        let invalid = |message: &str| Error::InvalidArgument(self.name.clone(), String::new(), message.to_owned());
        let tagging = match mutation {
            ManagedBucketConfigMutation::PutPolicy { policy_json } => {
                let policy: BucketPolicy =
                    serde_json::from_slice(&policy_json).map_err(|_| invalid("Invalid bucket policy JSON"))?;
                policy.is_valid().map_err(|error| invalid(&error.to_string()))?;
                let mut document = serde_json::from_slice(&policy_json)?;
                if BucketPolicy::normalize_cors_actions(&mut document) {
                    return Ok(serde_json::to_vec(&document)?);
                }
                return Ok(policy_json);
            }
            ManagedBucketConfigMutation::DeletePolicy => return Ok(Vec::new()),
            ManagedBucketConfigMutation::Tag { tags } => {
                let mut merged = ConfigState::of(&self.tagging_config_xml, &self.tagging_config)
                    .require(&self.name, BUCKET_TAGGING_CONFIG)?
                    .cloned()
                    .unwrap_or_default();
                merged
                    .tag_set
                    .retain(|tag| !tag.key.as_ref().is_some_and(|key| tags.contains_key(key)));
                merged.tag_set.extend(tags.into_iter().map(|(key, value)| PersistedTag {
                    key: Some(key),
                    value: Some(value),
                }));
                merged
            }
            ManagedBucketConfigMutation::Untag { keys } => {
                let removed = keys
                    .iter()
                    .map(|key| PersistedTag {
                        key: Some(key.clone()),
                        value: Some(String::new()),
                    })
                    .collect::<Vec<_>>();
                validate_tag_set_entries(&removed).map_err(invalid)?;
                let mut merged = ConfigState::of(&self.tagging_config_xml, &self.tagging_config)
                    .require(&self.name, BUCKET_TAGGING_CONFIG)?
                    .cloned()
                    .unwrap_or_default();
                merged
                    .tag_set
                    .retain(|tag| !tag.key.as_ref().is_some_and(|key| keys.contains(key)));
                merged
            }
        };
        if tagging.tag_set.len() > MAX_BUCKET_TAGS {
            return Err(invalid("Cannot have more than 50 tags per bucket"));
        }
        validate_tag_set_entries(&tagging.tag_set).map_err(invalid)?;
        if tagging.tag_set.is_empty() {
            Ok(Vec::new())
        } else {
            super::utils::serialize(&tagging).map_err(Error::other)
        }
    }

    pub(crate) fn validate_managed_configuration(&self) -> Result<()> {
        if !self.tagging_config_xml.is_empty() {
            let tagging: Tagging = deserialize(&self.tagging_config_xml)?;
            if tagging.tag_set.len() > MAX_BUCKET_TAGS {
                return Err(identity_config_error("managed bucket tag count exceeds the limit"));
            }
            validate_tag_set_entries(&tagging.tag_set).map_err(identity_config_error)?;
        }
        if self.lock_enabled
            || !self.object_lock_config_xml.is_empty()
            || !self.versioning_config_xml.is_empty()
            || !self.on_demand_migration_config_json.is_empty()
            || !self.replication_config_xml.is_empty()
            || !self.lifecycle_config_xml.is_empty()
            || !self.bucket_targets_config_json.is_empty()
        {
            return Err(identity_config_error("unsupported managed bucket configuration"));
        }
        if !self.encryption_config_xml.is_empty() {
            let encryption: ServerSideEncryptionConfiguration = deserialize(&self.encryption_config_xml)?;
            if encryption.rules.len() != 1
                || encryption.rules.iter().any(|rule| {
                    rule.apply_server_side_encryption_by_default
                        .as_ref()
                        .is_none_or(|defaults| !matches!(defaults.sse_algorithm.as_str(), "AES256" | "aws:kms"))
                })
            {
                return Err(identity_config_error("managed bucket encryption configuration is unsupported"));
            }
        }
        let public_access: PublicAccessBlockConfiguration = deserialize(&self.public_access_block_config_xml)?;
        if public_access.block_public_acls != Some(true)
            || public_access.ignore_public_acls != Some(true)
            || public_access.block_public_policy != Some(true)
            || public_access.restrict_public_buckets != Some(true)
        {
            return Err(identity_config_error("managed bucket requires block public access"));
        }
        Ok(())
    }

    pub fn table_bucket_enabled(&self) -> bool {
        !self.table_bucket_config_json.is_empty()
    }

    /// `bucket-targets.json` is stored for this bucket but this build cannot
    /// decode it.
    ///
    /// Keeps "no replication targets configured" and "the target
    /// configuration cannot be read" apart, the same distinction the
    /// `fabricated` marker draws for the bucket metadata as a whole. Only
    /// meaningful after [`Self::parse_all_configs`] has run; readers must fail
    /// closed on `true` instead of serving an empty target set.
    pub fn bucket_targets_unreadable(&self) -> bool {
        !self.bucket_targets_config_json.is_empty() && self.bucket_target_config.is_none()
    }

    /// Opaque application-owned configuration with its persisted update time.
    /// Empty bytes mean absent or cleared; decoding belongs to the consumer.
    pub fn on_demand_migration_config(&self) -> Option<(&[u8], OffsetDateTime)> {
        (!self.on_demand_migration_config_json.is_empty()).then_some((
            self.on_demand_migration_config_json.as_slice(),
            self.on_demand_migration_config_updated_at,
        ))
    }

    /// The bucket engine binding with its persisted update time. Empty bytes
    /// mean the bucket uses the object engine; decoding belongs to the engine
    /// registry.
    pub fn engine_config(&self) -> Option<(&[u8], OffsetDateTime)> {
        (!self.engine_config_json.is_empty()).then_some((self.engine_config_json.as_slice(), self.engine_config_updated_at))
    }

    pub(crate) fn tags_for_policy(&self, bucket: &str) -> Result<HashMap<String, String>> {
        self.checked_policy_tags(bucket, &self.tagging_config)
    }

    pub(super) fn checked_policy_tags(&self, bucket: &str, config: &Option<Tagging>) -> Result<HashMap<String, String>> {
        let Some(tagging) = ConfigState::of(&self.tagging_config_xml, config).require(bucket, BUCKET_TAGGING_CONFIG)? else {
            return Ok(HashMap::new());
        };
        let unreadable = || unreadable_config_error(bucket, BUCKET_TAGGING_CONFIG, self.tagging_config_xml.len());
        let mut tags = HashMap::with_capacity(tagging.tag_set.len());
        for tag in &tagging.tag_set {
            let (Some(key), Some(value)) = (&tag.key, &tag.value) else {
                return Err(unreadable());
            };
            if key.is_empty() || tags.insert(key.clone(), value.clone()).is_some() {
                return Err(unreadable());
            }
        }
        Ok(tags)
    }

    /// Parsed per-bucket durability override, if a valid one is stored.
    /// Invalid payloads follow the global mode after logging a parse failure.
    pub fn durability_config(&self) -> Option<super::durability::BucketDurabilityConfig> {
        if self.durability_config_json.is_empty() {
            return None;
        }
        match serde_json::from_slice(&self.durability_config_json) {
            Ok(cfg) => Some(cfg),
            Err(e) => {
                tracing::warn!(
                    event = "bucket_metadata_parse_failed",
                    component = "ecstore",
                    subsystem = "bucket_metadata",
                    bucket = %self.name,
                    config = "durability",
                    error = %e,
                    "Failed to parse bucket metadata config"
                );
                None
            }
        }
    }

    /// Parsed per-bucket ETag algorithm, if one is stored. Invalid payloads
    /// keep MD5 ETags after logging a parse failure.
    pub fn etag_config(&self) -> Option<super::etag::BucketEtagConfig> {
        if self.etag_config_json.is_empty() {
            return None;
        }
        match serde_json::from_slice(&self.etag_config_json) {
            Ok(cfg) => Some(cfg),
            Err(e) => {
                tracing::warn!(
                    event = "bucket_metadata_parse_failed",
                    component = "ecstore",
                    subsystem = "bucket_metadata",
                    bucket = %self.name,
                    config = "etag",
                    error = %e,
                    "Failed to parse bucket metadata config"
                );
                None
            }
        }
    }

    /// Decode from msgp bytes. Field order follows MinIO BucketMetadata for compatibility.
    pub fn decode_from<R: Read>(&mut self, rd: &mut R) -> Result<()> {
        let mut fields = rmp::decode::read_map_len(rd)?;
        *self = Self::default();
        let mut identity_record_present = false;

        while fields > 0 {
            fields -= 1;

            let key_len = rmp::decode::read_str_len(rd)?;
            let mut key_buf = vec![0u8; key_len as usize];
            rd.read_exact(&mut key_buf)?;
            let key = String::from_utf8(key_buf)?;

            match key.as_str() {
                "Name" => self.name = read_msgp_str(rd)?,
                "Created" => self.created = read_msgp_time_value(rd)?,
                "LockEnabled" => self.lock_enabled = read_msgp_bool(rd)?,
                "BucketIdentityConfigJSON" => {
                    if identity_record_present {
                        return Err(identity_config_error("duplicate bucket identity field"));
                    }
                    identity_record_present = true;
                    self.bucket_identity_config_json = read_msgp_bin(rd)?;
                    if self.bucket_identity_config_json.is_empty() {
                        return Err(identity_config_error("empty bucket identity field"));
                    }
                }
                "BucketIncarnationID" => {
                    let bytes = read_msgp_bin(rd)?;
                    self.bucket_incarnation_id =
                        Uuid::from_slice(&bytes).map_err(|err| Error::other(format!("invalid BucketIncarnationID: {err}")))?;
                }
                "PolicyConfigJSON" | "PolicyConfigJson" => self.policy_config_json = read_msgp_bin(rd)?,
                "NotificationConfigXML" | "NotificationConfigXml" => self.notification_config_xml = read_msgp_bin(rd)?,
                "LifecycleConfigXML" | "LifecycleConfigXml" => self.lifecycle_config_xml = read_msgp_bin(rd)?,
                "ObjectLockConfigXML" | "ObjectLockConfigXml" => self.object_lock_config_xml = read_msgp_bin(rd)?,
                "VersioningConfigXML" | "VersioningConfigXml" => self.versioning_config_xml = read_msgp_bin(rd)?,
                "EncryptionConfigXML" | "EncryptionConfigXml" => self.encryption_config_xml = read_msgp_bin(rd)?,
                "TaggingConfigXML" | "TaggingConfigXml" => self.tagging_config_xml = read_msgp_bin(rd)?,
                "QuotaConfigJSON" | "QuotaConfigJson" => self.quota_config_json = read_msgp_bin(rd)?,
                "ReplicationConfigXML" | "ReplicationConfigXml" => self.replication_config_xml = read_msgp_bin(rd)?,
                "BucketTargetsConfigJSON" | "BucketTargetsConfigJson" => self.bucket_targets_config_json = read_msgp_bin(rd)?,
                "BucketTargetsConfigMetaJSON" | "BucketTargetsConfigMetaJson" => {
                    self.bucket_targets_config_meta_json = read_msgp_bin(rd)?
                }
                "PolicyConfigUpdatedAt" => self.policy_config_updated_at = read_msgp_time_value(rd)?,
                "ObjectLockConfigUpdatedAt" => self.object_lock_config_updated_at = read_msgp_time_value(rd)?,
                "EncryptionConfigUpdatedAt" => self.encryption_config_updated_at = read_msgp_time_value(rd)?,
                "TaggingConfigUpdatedAt" => self.tagging_config_updated_at = read_msgp_time_value(rd)?,
                "QuotaConfigUpdatedAt" => self.quota_config_updated_at = read_msgp_time_value(rd)?,
                "ReplicationConfigUpdatedAt" => self.replication_config_updated_at = read_msgp_time_value(rd)?,
                "VersioningConfigUpdatedAt" => self.versioning_config_updated_at = read_msgp_time_value(rd)?,
                "LifecycleConfigUpdatedAt" => self.lifecycle_config_updated_at = read_msgp_time_value(rd)?,
                "NotificationConfigUpdatedAt" => self.notification_config_updated_at = read_msgp_time_value(rd)?,
                "BucketTargetsConfigUpdatedAt" => self.bucket_targets_config_updated_at = read_msgp_time_value(rd)?,
                "BucketTargetsConfigMetaUpdatedAt" => self.bucket_targets_config_meta_updated_at = read_msgp_time_value(rd)?,
                "CorsConfigXML" | "CorsConfigXml" => self.cors_config_xml = read_msgp_bin(rd)?,
                "LoggingConfigXML" | "LoggingConfigXml" => self.logging_config_xml = read_msgp_bin(rd)?,
                "WebsiteConfigXML" | "WebsiteConfigXml" => self.website_config_xml = read_msgp_bin(rd)?,
                "AccelerateConfigXML" | "AccelerateConfigXml" => self.accelerate_config_xml = read_msgp_bin(rd)?,
                "RequestPaymentConfigXML" | "RequestPaymentConfigXml" => self.request_payment_config_xml = read_msgp_bin(rd)?,
                "PublicAccessBlockConfigXML" | "PublicAccessBlockConfigXml" => {
                    self.public_access_block_config_xml = read_msgp_bin(rd)?
                }
                "BucketAclConfigJSON" | "BucketAclConfigJson" => self.bucket_acl_config_json = read_msgp_bin(rd)?,
                "TableBucketConfigJSON" | "TableBucketConfigJson" => self.table_bucket_config_json = read_msgp_bin(rd)?,
                "DurabilityConfigJSON" | "DurabilityConfigJson" => self.durability_config_json = read_msgp_bin(rd)?,
                "OnDemandMigrationConfigJSON" | "OnDemandMigrationConfigJson" => {
                    self.on_demand_migration_config_json = read_msgp_bin(rd)?
                }
                "EtagConfigJSON" | "EtagConfigJson" => self.etag_config_json = read_msgp_bin(rd)?,
                "EngineConfigJSON" | "EngineConfigJson" => self.engine_config_json = read_msgp_bin(rd)?,
                "CorsConfigUpdatedAt" => self.cors_config_updated_at = read_msgp_time_value(rd)?,
                "LoggingConfigUpdatedAt" => self.logging_config_updated_at = read_msgp_time_value(rd)?,
                "WebsiteConfigUpdatedAt" => self.website_config_updated_at = read_msgp_time_value(rd)?,
                "AccelerateConfigUpdatedAt" => self.accelerate_config_updated_at = read_msgp_time_value(rd)?,
                "RequestPaymentConfigUpdatedAt" => self.request_payment_config_updated_at = read_msgp_time_value(rd)?,
                "PublicAccessBlockConfigUpdatedAt" => self.public_access_block_config_updated_at = read_msgp_time_value(rd)?,
                "BucketAclConfigUpdatedAt" => self.bucket_acl_config_updated_at = read_msgp_time_value(rd)?,
                "TableBucketConfigUpdatedAt" => self.table_bucket_config_updated_at = read_msgp_time_value(rd)?,
                "DurabilityConfigUpdatedAt" => self.durability_config_updated_at = read_msgp_time_value(rd)?,
                "OnDemandMigrationConfigUpdatedAt" => self.on_demand_migration_config_updated_at = read_msgp_time_value(rd)?,
                "EtagConfigUpdatedAt" => self.etag_config_updated_at = read_msgp_time_value(rd)?,
                "EngineConfigUpdatedAt" => self.engine_config_updated_at = read_msgp_time_value(rd)?,
                "BucketCreationCommitted" => {
                    self.bucket_creation_committed = read_msgp_bool(rd)?;
                    self.bucket_creation_commit_record_present = true;
                }
                "BucketRetirementCommitted" => {
                    self.bucket_retirement_committed = read_msgp_bool(rd)?;
                }
                other => {
                    tracing::debug!(field = %other, "BucketMetadata decode_from: skipping unknown field");
                    skip_msgp_value(rd)?;
                }
            }
        }

        Ok(())
    }

    /// Encode to msgp bytes. Field order follows MinIO BucketMetadata for compatibility.
    pub fn encode_to<W: Write>(&self, wr: &mut W) -> Result<()> {
        // Preserve the absence of a legacy commit record across config rewrites.
        let commit_record_present =
            self.bucket_creation_commit_record_present || self.bucket_creation_committed || self.bucket_retirement_committed;
        // Map size: MinIO fields (25) + RustFS extensions (25) + optional commit/retirement records.
        let map_len: u32 = 50
            + u32::from(commit_record_present)
            + u32::from(self.bucket_retirement_committed)
            + u32::from(!self.bucket_identity_config_json.is_empty());
        rmp::encode::write_map_len(wr, map_len)?;

        // MinIO field order (same as Go struct)
        rmp::encode::write_str(wr, "Name")?;
        rmp::encode::write_str(wr, &self.name)?;

        write_time_field(wr, "Created", self.created)?;

        rmp::encode::write_str(wr, "LockEnabled")?;
        rmp::encode::write_bool(wr, self.lock_enabled)?;

        write_bin_field(wr, "BucketIncarnationID", self.bucket_incarnation_id.as_bytes())?;
        if !self.bucket_identity_config_json.is_empty() {
            write_bin_field(wr, "BucketIdentityConfigJSON", &self.bucket_identity_config_json)?;
        }

        write_bin_field(wr, "PolicyConfigJSON", &self.policy_config_json)?;
        write_bin_field(wr, "NotificationConfigXML", &self.notification_config_xml)?;
        write_bin_field(wr, "LifecycleConfigXML", &self.lifecycle_config_xml)?;
        write_bin_field(wr, "ObjectLockConfigXML", &self.object_lock_config_xml)?;
        write_bin_field(wr, "VersioningConfigXML", &self.versioning_config_xml)?;
        write_bin_field(wr, "EncryptionConfigXML", &self.encryption_config_xml)?;
        write_bin_field(wr, "TaggingConfigXML", &self.tagging_config_xml)?;
        write_bin_field(wr, "QuotaConfigJSON", &self.quota_config_json)?;
        write_bin_field(wr, "ReplicationConfigXML", &self.replication_config_xml)?;
        write_bin_field(wr, "BucketTargetsConfigJSON", &self.bucket_targets_config_json)?;
        write_bin_field(wr, "BucketTargetsConfigMetaJSON", &self.bucket_targets_config_meta_json)?;

        write_time_field(wr, "PolicyConfigUpdatedAt", self.policy_config_updated_at)?;
        write_time_field(wr, "ObjectLockConfigUpdatedAt", self.object_lock_config_updated_at)?;
        write_time_field(wr, "EncryptionConfigUpdatedAt", self.encryption_config_updated_at)?;
        write_time_field(wr, "TaggingConfigUpdatedAt", self.tagging_config_updated_at)?;
        write_time_field(wr, "QuotaConfigUpdatedAt", self.quota_config_updated_at)?;
        write_time_field(wr, "ReplicationConfigUpdatedAt", self.replication_config_updated_at)?;
        write_time_field(wr, "VersioningConfigUpdatedAt", self.versioning_config_updated_at)?;
        write_time_field(wr, "LifecycleConfigUpdatedAt", self.lifecycle_config_updated_at)?;
        write_time_field(wr, "NotificationConfigUpdatedAt", self.notification_config_updated_at)?;
        write_time_field(wr, "BucketTargetsConfigUpdatedAt", self.bucket_targets_config_updated_at)?;
        write_time_field(wr, "BucketTargetsConfigMetaUpdatedAt", self.bucket_targets_config_meta_updated_at)?;

        // RustFS extensions
        write_bin_field(wr, "CorsConfigXML", &self.cors_config_xml)?;
        write_bin_field(wr, "LoggingConfigXML", &self.logging_config_xml)?;
        write_bin_field(wr, "WebsiteConfigXML", &self.website_config_xml)?;
        write_bin_field(wr, "AccelerateConfigXML", &self.accelerate_config_xml)?;
        write_bin_field(wr, "RequestPaymentConfigXML", &self.request_payment_config_xml)?;
        write_bin_field(wr, "PublicAccessBlockConfigXML", &self.public_access_block_config_xml)?;
        write_bin_field(wr, "BucketAclConfigJSON", &self.bucket_acl_config_json)?;
        write_bin_field(wr, "TableBucketConfigJSON", &self.table_bucket_config_json)?;
        write_bin_field(wr, "DurabilityConfigJSON", &self.durability_config_json)?;
        write_bin_field(wr, "OnDemandMigrationConfigJSON", &self.on_demand_migration_config_json)?;
        write_bin_field(wr, "EtagConfigJSON", &self.etag_config_json)?;
        write_bin_field(wr, "EngineConfigJSON", &self.engine_config_json)?;
        write_time_field(wr, "CorsConfigUpdatedAt", self.cors_config_updated_at)?;
        write_time_field(wr, "LoggingConfigUpdatedAt", self.logging_config_updated_at)?;
        write_time_field(wr, "WebsiteConfigUpdatedAt", self.website_config_updated_at)?;
        write_time_field(wr, "AccelerateConfigUpdatedAt", self.accelerate_config_updated_at)?;
        write_time_field(wr, "RequestPaymentConfigUpdatedAt", self.request_payment_config_updated_at)?;
        write_time_field(wr, "PublicAccessBlockConfigUpdatedAt", self.public_access_block_config_updated_at)?;
        write_time_field(wr, "BucketAclConfigUpdatedAt", self.bucket_acl_config_updated_at)?;
        write_time_field(wr, "TableBucketConfigUpdatedAt", self.table_bucket_config_updated_at)?;
        write_time_field(wr, "DurabilityConfigUpdatedAt", self.durability_config_updated_at)?;
        write_time_field(wr, "OnDemandMigrationConfigUpdatedAt", self.on_demand_migration_config_updated_at)?;
        write_time_field(wr, "EtagConfigUpdatedAt", self.etag_config_updated_at)?;
        write_time_field(wr, "EngineConfigUpdatedAt", self.engine_config_updated_at)?;
        if commit_record_present {
            rmp::encode::write_str(wr, "BucketCreationCommitted")?;
            rmp::encode::write_bool(wr, self.bucket_creation_committed && !self.bucket_retirement_committed)?;
        }
        if self.bucket_retirement_committed {
            rmp::encode::write_str(wr, "BucketRetirementCommitted")?;
            rmp::encode::write_bool(wr, true)?;
        }

        Ok(())
    }

    pub fn marshal_msg(&self) -> Result<Vec<u8>> {
        let mut buf = Vec::new();
        self.encode_to(&mut buf)?;
        Ok(buf)
    }

    pub fn unmarshal(buf: &[u8]) -> Result<Self> {
        let mut bm = Self::default();
        let mut cur = std::io::Cursor::new(buf);
        bm.decode_from(&mut cur)?;
        bm.bucket_kind()?;
        Ok(bm)
    }

    pub fn check_header(buf: &[u8]) -> Result<()> {
        if buf.len() <= 4 {
            return Err(Error::other("read_bucket_metadata: data invalid"));
        }

        let format = LittleEndian::read_u16(&buf[0..2]);
        let version = LittleEndian::read_u16(&buf[2..4]);

        match format {
            BUCKET_METADATA_FORMAT => {}
            _ => return Err(Error::other("read_bucket_metadata: format invalid")),
        }

        match version {
            BUCKET_METADATA_VERSION => {}
            _ => return Err(Error::other("read_bucket_metadata: version invalid")),
        }

        Ok(())
    }

    pub(crate) fn default_timestamps(&mut self) {
        let default_if_unset = |timestamp: &mut OffsetDateTime| {
            if *timestamp == OffsetDateTime::UNIX_EPOCH {
                *timestamp = self.created;
            }
        };

        // Legacy CORS timestamps keep the epoch sentinel.
        default_if_unset(&mut self.policy_config_updated_at);
        default_if_unset(&mut self.encryption_config_updated_at);
        default_if_unset(&mut self.tagging_config_updated_at);
        default_if_unset(&mut self.object_lock_config_updated_at);
        default_if_unset(&mut self.quota_config_updated_at);
        default_if_unset(&mut self.replication_config_updated_at);
        default_if_unset(&mut self.versioning_config_updated_at);
        default_if_unset(&mut self.lifecycle_config_updated_at);
        default_if_unset(&mut self.notification_config_updated_at);
        default_if_unset(&mut self.bucket_targets_config_updated_at);
        default_if_unset(&mut self.bucket_targets_config_meta_updated_at);
        default_if_unset(&mut self.public_access_block_config_updated_at);
        default_if_unset(&mut self.logging_config_updated_at);
        default_if_unset(&mut self.website_config_updated_at);
        default_if_unset(&mut self.accelerate_config_updated_at);
        default_if_unset(&mut self.request_payment_config_updated_at);
        default_if_unset(&mut self.bucket_acl_config_updated_at);
        default_if_unset(&mut self.table_bucket_config_updated_at);
        default_if_unset(&mut self.durability_config_updated_at);
        default_if_unset(&mut self.on_demand_migration_config_updated_at);
        default_if_unset(&mut self.etag_config_updated_at);
        default_if_unset(&mut self.engine_config_updated_at);
    }

    /// Replace one config payload and stamp its `*_config_updated_at` with the
    /// local clock. This is the entry for edits that originate here: the
    /// local write time is the edit's source time.
    ///
    /// The stamp is later than the one it replaces, also when that came from a
    /// site whose clock is ahead. Otherwise the peers would ignore this edit.
    pub fn update_config(&mut self, config_file: &str, data: Vec<u8>) -> Result<OffsetDateTime> {
        let replaced = match config_file {
            BUCKET_DURABILITY_CONFIG => Some(self.durability_config_updated_at),
            BUCKET_ETAG_CONFIG => Some(self.etag_config_updated_at),
            BUCKET_ENGINE_CONFIG => Some(self.engine_config_updated_at),
            BUCKET_ON_DEMAND_MIGRATION_CONFIG => Some(self.on_demand_migration_config_updated_at),
            BUCKET_REPLICATION_CONFIG => Some(self.replication_config_updated_at),
            BUCKET_LIFECYCLE_CONFIG => {
                let updated = expiry_edit_stamp(OffsetDateTime::now_utc(), self.lifecycle_edited_at());
                return self.update_config_at(config_file, data, updated);
            }
            _ => self.replicated_config(config_file).map(|(_, updated_at)| updated_at),
        };
        let updated = local_edit_stamp(replaced);
        self.update_config_at(config_file, data, updated)
    }

    /// The time of the last lifecycle edit, `None` if there was none.
    ///
    /// Sites order the expiry rules by the time in the document. That is later than the time of the write if the rules came
    /// from a site whose clock is ahead.
    fn lifecycle_edited_at(&self) -> Option<OffsetDateTime> {
        if self.lifecycle_config_xml.is_empty() && self.lifecycle_config_updated_at == self.created {
            return None;
        }
        let expiry = deserialize::<PersistedLifecycleConfiguration>(&self.lifecycle_config_xml)
            .ok()
            .and_then(|config| expiry_rules_edited_at(&config));
        Some(expiry.map_or(self.lifecycle_config_updated_at, |expiry| expiry.max(self.lifecycle_config_updated_at)))
    }

    /// Store a lifecycle configuration that was edited here at `now`. Returns it as it is stored, with the time of the edit.
    ///
    /// Sites exchange only the expiry rules. With `replaces_expiry` these get the time of the edit, whatever time `config`
    /// carries, and that is later than the time of the rules that it replaces. Any other edit keeps the time of the stored
    /// rules, because it must not win over a newer expiry edit of another site.
    pub fn update_lifecycle_config(
        &mut self,
        mut config: PersistedLifecycleConfiguration,
        replaces_expiry: bool,
        now: OffsetDateTime,
    ) -> Result<(PersistedLifecycleConfiguration, OffsetDateTime)> {
        let edited_at = self.lifecycle_edited_at();
        let updated = expiry_edit_stamp(now, edited_at);
        let stored = deserialize::<PersistedLifecycleConfiguration>(&self.lifecycle_config_xml).ok();
        let had_expiry = stored.as_ref().is_some_and(has_expiry_rules);
        let expiry_updated_at = if replaces_expiry && (has_expiry_rules(&config) || had_expiry) {
            Some(updated)
        } else if self.lifecycle_config_xml.is_empty() {
            // The time of a removal still keeps out older expiry rules that arrive late.
            edited_at
        } else {
            // Rules from before the document had that time are as old as the document.
            stored
                .as_ref()
                .and_then(expiry_rules_edited_at)
                .or_else(|| had_expiry.then_some(self.lifecycle_config_updated_at))
        };
        config.expiry_updated_at = expiry_updated_at
            .map(|at| rustfs_lifecycle::format_lifecycle_date(at.truncate_to_millisecond()))
            .transpose()
            .map_err(Error::other)?;
        lifecycle_dates_in_utc(&mut config)?;
        let data = serialize(&config).map_err(Error::other)?;
        self.update_config_at(BUCKET_LIFECYCLE_CONFIG, data, updated)?;
        Ok((config, updated))
    }

    /// Whether the setting that is stored here was made later than one that another site made at `edited_at`.
    ///
    /// A setting that was never made has the time of the bucket. That is no edit, and the clock of the other site can be
    /// behind it. But a setting that is older than the clocks can differ was made for an earlier bucket with this name, and
    /// this bucket must not get it.
    pub fn setting_is_newer(&self, config_file: &str, edited_at: OffsetDateTime) -> bool {
        let (never_made, stored_at) = match config_file {
            // The rules that a site derives from its peers are not made by anyone, and they leave the time as it is.
            BUCKET_REPLICATION_CONFIG => (true, self.replication_config_updated_at),
            BUCKET_LIFECYCLE_CONFIG => (self.lifecycle_config_xml.is_empty(), self.lifecycle_config_updated_at),
            // What a bucket is created with has the time of the bucket as well.
            _ => match self.replicated_config(config_file) {
                Some((data, stored_at)) => (data.is_empty(), stored_at),
                None => return false,
            },
        };
        if never_made && stored_at == self.created {
            edited_at < stored_at.saturating_sub(MAX_CLOCK_DIFFERENCE)
        } else {
            edited_at < stored_at
        }
    }

    /// The bytes and the stamp of a config that sites exchange as a whole and
    /// order by its time. Lifecycle and replication rules are merged and not
    /// listed here.
    pub(crate) fn replicated_config(&self, config_file: &str) -> Option<(&[u8], OffsetDateTime)> {
        let (data, updated_at) = match config_file {
            BUCKET_POLICY_CONFIG => (&self.policy_config_json, self.policy_config_updated_at),
            BUCKET_TAGGING_CONFIG => (&self.tagging_config_xml, self.tagging_config_updated_at),
            BUCKET_VERSIONING_CONFIG => (&self.versioning_config_xml, self.versioning_config_updated_at),
            OBJECT_LOCK_CONFIG => (&self.object_lock_config_xml, self.object_lock_config_updated_at),
            BUCKET_SSECONFIG => (&self.encryption_config_xml, self.encryption_config_updated_at),
            BUCKET_QUOTA_CONFIG_FILE => (&self.quota_config_json, self.quota_config_updated_at),
            BUCKET_CORS_CONFIG => (&self.cors_config_xml, self.cors_config_updated_at),
            _ => return None,
        };
        Some((data.as_slice(), updated_at))
    }

    /// [`Self::update_config`] with an explicit `updated_at` stamp.
    ///
    /// For a config replicated from another site the edit's source time is
    /// the peer's `updated_at`, not the moment it lands here: staleness of
    /// the next incoming item is judged against the stored stamp, so stamping
    /// the local apply time would reject a newer source edit that was merely
    /// delivered late (backlog#2292). Only replication receivers should pass
    /// a foreign time; local edits keep [`Self::update_config`].
    pub fn update_config_at(&mut self, config_file: &str, data: Vec<u8>, updated: OffsetDateTime) -> Result<OffsetDateTime> {
        const MAX_BUCKET_CONFIG_BYTES: usize = 2 * 1024 * 1024;
        if data.len() > MAX_BUCKET_CONFIG_BYTES {
            return Err(Error::InvalidArgument(
                self.name.clone(),
                String::new(),
                "bucket configuration exceeds 2 MiB".to_owned(),
            ));
        }

        if self.bucket_kind()? == BucketKind::Vector
            && matches!(
                config_file,
                BUCKET_SSECONFIG
                    | BUCKET_PUBLIC_ACCESS_BLOCK_CONFIG
                    | BUCKET_TABLE_CONFIG
                    | BUCKET_ON_DEMAND_MIGRATION_CONFIG
                    | BUCKET_REPLICATION_CONFIG
                    | BUCKET_TARGETS_FILE
                    | BUCKET_LIFECYCLE_CONFIG
                    | BUCKET_VERSIONING_CONFIG
                    | OBJECT_LOCK_CONFIG
                    | BUCKET_NOTIFICATION_CONFIG
                    | BUCKET_CORS_CONFIG
                    | BUCKET_LOGGING_CONFIG
                    | BUCKET_WEBSITE_CONFIG
                    | BUCKET_ACCELERATE_CONFIG
                    | BUCKET_REQUEST_PAYMENT_CONFIG
                    | BUCKET_ACL_CONFIG
                    | BUCKET_DURABILITY_CONFIG
                    | BUCKET_ETAG_CONFIG
            )
        {
            return Err(identity_config_error("managed bucket configuration is immutable or unsupported"));
        }

        match config_file {
            BUCKET_POLICY_CONFIG => {
                self.policy_config_json = data;
                self.policy_config_updated_at = updated;
            }
            BUCKET_NOTIFICATION_CONFIG => {
                self.notification_config_xml = data;
                self.notification_config_updated_at = updated;
            }
            BUCKET_LIFECYCLE_CONFIG => {
                self.lifecycle_config_xml = data;
                self.lifecycle_config = None;
                self.lifecycle_config_updated_at = updated;
            }
            BUCKET_SSECONFIG => {
                self.encryption_config_xml = data;
                self.encryption_config_updated_at = updated;
            }
            BUCKET_TAGGING_CONFIG => {
                if !data.is_empty() {
                    let tagging = deserialize::<Tagging>(&data).map_err(|_| {
                        Error::InvalidArgument(self.name.clone(), String::new(), "Invalid bucket tagging XML".to_owned())
                    })?;
                    validate_persisted_bucket_tags(&tagging.tag_set)
                        .map_err(|message| Error::InvalidArgument(self.name.clone(), String::new(), message.to_owned()))?;
                }
                self.tagging_config_xml = data;
                // Drop the parsed form (like lifecycle above) so clearing the
                // payload can't leave stale parsed tags to be cached.
                self.tagging_config = None;
                self.tagging_config_updated_at = updated;
            }
            BUCKET_QUOTA_CONFIG_FILE => {
                self.quota_config_json = data;
                self.quota_config_updated_at = updated;
            }
            OBJECT_LOCK_CONFIG => {
                self.object_lock_config = None;
                if !data.is_empty() {
                    self.lock_enabled = true;
                    // Enabling Object Lock is only reachable for a bucket that
                    // already exists: the caller validated physical presence and
                    // holds the incarnation fence, so this generation is committed
                    // and must never be mistaken for a pre-physical creation intent.
                    self.bucket_creation_committed = true;
                }
                self.object_lock_config_xml = data;
                self.object_lock_config_updated_at = updated;
            }
            BUCKET_VERSIONING_CONFIG => {
                let config = if data.is_empty() {
                    None
                } else {
                    let config = deserialize::<VersioningConfiguration>(&data)?;
                    if config
                        .status
                        .as_ref()
                        .is_some_and(|status| !matches!(status.as_str(), "Enabled" | "Suspended"))
                    {
                        return Err(Error::other("bucket versioning configuration has an invalid status"));
                    }
                    Some(config)
                };
                self.versioning_config_xml = data;
                self.versioning_config = config;
                self.versioning_config_updated_at = updated;
            }
            BUCKET_REPLICATION_CONFIG => {
                let config = if data.is_empty() {
                    None
                } else {
                    let config = deserialize::<PersistedReplicationConfiguration>(&data)?;
                    if let Some(field) = invalid_replication_config_status_field(&config) {
                        return Err(Error::other(format!("replication field {field} has an invalid status")));
                    }
                    Some(config)
                };
                self.replication_config_xml = data;
                self.replication_config = config;
                self.replication_config_updated_at = updated;
            }
            BUCKET_TARGETS_FILE => {
                // let x = data.clone();
                // let str = std::str::from_utf8(&x).expect("Invalid UTF-8");
                // println!("update config:{}", str);
                self.bucket_targets_config_json = data;
                self.bucket_targets_config_updated_at = updated;
            }
            BUCKET_CORS_CONFIG => {
                self.cors_config_xml = data;
                self.cors_config_updated_at = updated;
            }
            BUCKET_LOGGING_CONFIG => {
                self.logging_config_xml = data;
                self.logging_config_updated_at = updated;
            }
            BUCKET_WEBSITE_CONFIG => {
                self.website_config_xml = data;
                self.website_config_updated_at = updated;
            }
            BUCKET_ACCELERATE_CONFIG => {
                self.accelerate_config_xml = data;
                self.accelerate_config_updated_at = updated;
            }
            BUCKET_REQUEST_PAYMENT_CONFIG => {
                self.request_payment_config_xml = data;
                self.request_payment_config_updated_at = updated;
            }
            BUCKET_PUBLIC_ACCESS_BLOCK_CONFIG => {
                self.public_access_block_config_xml = data;
                self.public_access_block_config_updated_at = updated;
            }
            BUCKET_ACL_CONFIG => {
                self.bucket_acl_config_json = data;
                self.bucket_acl_config_updated_at = updated;
            }
            BUCKET_TABLE_CONFIG => {
                if self.bucket_kind()? == BucketKind::Vector {
                    return Err(identity_config_error("vector bucket cannot become a table bucket"));
                }
                self.bucket_identity_config_json = if data.is_empty() {
                    br#"{"version":1,"kind":"general"}"#.to_vec()
                } else {
                    br#"{"version":1,"kind":"table"}"#.to_vec()
                };
                self.table_bucket_config_json = data;
                self.table_bucket_config_updated_at = updated;
            }
            BUCKET_DURABILITY_CONFIG => {
                self.durability_config_json = data;
                self.durability_config_updated_at = updated;
            }
            BUCKET_ON_DEMAND_MIGRATION_CONFIG => {
                self.on_demand_migration_config_json = data;
                self.on_demand_migration_config_updated_at = updated;
            }
            BUCKET_ETAG_CONFIG => {
                self.etag_config_json = data;
                self.etag_config_updated_at = updated;
            }
            BUCKET_ENGINE_CONFIG => {
                self.engine_config_json = data;
                self.engine_config_updated_at = updated;
            }
            _ => return Err(Error::other(format!("config file not found : {config_file}"))),
        }

        Ok(updated)
    }

    pub fn set_created(&mut self, created: Option<OffsetDateTime>) {
        self.created = created.unwrap_or_else(OffsetDateTime::now_utc)
    }

    pub async fn save(&mut self) -> Result<()> {
        let Some(store) = runtime_sources::object_store_handle() else {
            return Err(Error::other("errServerNotInitialized"));
        };

        self.save_with_store(store).await
    }

    /// Persist this metadata through an explicit store (backlog#1052 S7): the
    /// owning instance's metadata system passes its own store so a second
    /// server's bucket metadata lands in that server's `.rustfs.sys`, not the
    /// ambient (first) one. [`BucketMetadata::save`] keeps the ambient default.
    pub async fn save_with_store(&mut self, store: std::sync::Arc<crate::store::ECStore>) -> Result<()> {
        self.save_with_store_completion(store, WriteCompletion::Quorum).await
    }

    /// Persist a committed creation record and drain the rename fan-out before
    /// returning. A quorum ACK is insufficient here: later degraded reads may
    /// have to reconstruct this record from any read quorum of surviving shards.
    pub(crate) async fn save_with_store_committed(&mut self, store: std::sync::Arc<crate::store::ECStore>) -> Result<()> {
        self.save_with_store_completion(store, WriteCompletion::TailDrained).await
    }

    async fn save_with_store_completion(
        &mut self,
        store: std::sync::Arc<crate::store::ECStore>,
        write_completion: WriteCompletion,
    ) -> Result<()> {
        self.save_with_store_options(
            store,
            &crate::object_api::ObjectOptions {
                max_parity: true,
                write_completion,
                ..Default::default()
            },
        )
        .await
    }

    pub(super) async fn save_with_store_options(
        &mut self,
        store: std::sync::Arc<crate::store::ECStore>,
        options: &crate::object_api::ObjectOptions,
    ) -> Result<()> {
        self.parse_all_configs()?;
        let mut buf: Vec<u8> = vec![0; 4];

        LittleEndian::write_u16(&mut buf[0..2], BUCKET_METADATA_FORMAT);

        LittleEndian::write_u16(&mut buf[2..4], BUCKET_METADATA_VERSION);

        let data = self
            .marshal_msg()
            .map_err(|e| Error::other(format!("save bucket metadata failed: {e}")))?;

        buf.extend_from_slice(&data);

        save_config_with_opts(store, self.save_file_path().as_str(), buf, options).await
    }

    fn parse_policy_config(&mut self) -> Result<()> {
        if !self.policy_config_json.is_empty() {
            self.policy_config = Some(BucketPolicy::from_stored_json(&self.policy_config_json)?);
        } else {
            self.policy_config = None;
        }
        Ok(())
    }

    /// Parse only the configuration used for foreground write/delete admission.
    pub(super) fn parse_admission_configs(&mut self) {
        refresh_config!(self, "object_lock", deserialize, object_lock_config_xml => object_lock_config);
        refresh_config!(self, "quota", serde_json::from_slice, quota_config_json => quota_config);
    }

    /// Decode every stored sub-configuration into its typed field.
    ///
    /// A decode failure never fails the whole load: this runs on every bucket
    /// metadata read, including startup and peer reload, so one bucket's
    /// corrupt sub-configuration must not make the bucket — or the node —
    /// unloadable. Instead the failure is *retained*: the raw bytes stay
    /// untouched and the typed field stays `None`, so `!raw.is_empty() &&
    /// typed.is_none()` is the durable "exists but cannot be read" signal that
    /// each accessor keys off. Which accessors must fail closed on it:
    ///
    /// | Config | Verdict |
    /// |---|---|
    /// | policy | Fails closed: `get_bucket_policy` re-parses the raw JSON and propagates the error; `get_bucket_policy_raw` returns the stored bytes. |
    /// | object lock | Fails closed in `object_lock_config_state_from_authoritative_metadata`; a retention decision may never be taken on a guess. |
    /// | versioning | Fails closed in `get_versioning_config` and the delete-time snapshot; guessing Unversioned would make delete markers and version ids diverge from what is on disk. Object writes lay out versions through `BucketVersioningSys::get_for_write`, which refuses in strict mode and, in the default permissive mode, keeps the historical unversioned write (see `config_parse_mode`). |
    /// | replication | Fails closed in `get_replication_config`. |
    /// | bucket targets | Fails closed in `get_bucket_targets_config`, and `sync_bucket_target_sys` marks the bucket unreadable in `BucketTargetSys` instead of publishing an empty target set (rustfs/backlog#2282). |
    /// | encryption | Fails closed in `get_sse_config`: degrading to "no default encryption" stores plaintext objects the operator required to be encrypted. |
    /// | public access block | Fails closed in `get_public_access_block_config`: degrading grants the anonymous access the operator asked to block. |
    /// | quota | Fails closed in `get_quota_config`; the enforcement path in `quota::checker` already re-parses the raw JSON and refuses on error. |
    /// | lifecycle | `get_lifecycle_config` fails closed, so GetBucketLifecycle reports the fault instead of NoSuchLifecycleConfiguration. ILM, scanner and expiry-header consumers still degrade to "no rules": nothing is deleted or moved on the strength of an unreadable rule set, and the bucket keeps serving reads and writes. |
    /// | notification | `get_notification_config` fails closed, so GetBucketNotificationConfiguration reports the fault and startup skips that bucket's rule registration; metadata-bound server dispatch suppresses external delivery for the unreadable snapshot. Other buckets are unaffected. |
    /// | tagging, CORS, logging, website, accelerate, request payment | The getter fails closed so the matching GET API reports the fault instead of "not configured". Per-request consumers (CORS response headers) still degrade to "not configured", which is the restrictive direction. |
    /// | bucket ACL | Safe to degrade: it only shapes an optional response. |
    ///
    /// Independently of the table, `update_config_with` refuses a
    /// read-modify-write of an unreadable XML config before its mutate step
    /// runs, so the unreadable bytes are never replaced by a rewrite that saw
    /// them as absent. Other configs of the same bucket stay writable.
    ///
    /// Every unreadable XML config found here is counted in
    /// `rustfs_bucket_metadata_parse_failed_total`, reflected in
    /// `rustfs_bucket_metadata_unparsable_current`, and logged at error level.
    pub(super) fn parse_all_configs(&mut self) -> Result<()> {
        self.bucket_kind()?;
        if let Err(e) = self.parse_policy_config() {
            tracing::warn!(
                event = "bucket_metadata_parse_failed",
                component = "ecstore",
                subsystem = "bucket_metadata",
                bucket = %self.name,
                config = "policy",
                error = %e,
                "Failed to parse bucket metadata config"
            );
        }
        refresh_config!(self, "notification", deserialize, notification_config_xml => notification_config);
        refresh_config!(self, "lifecycle", deserialize, lifecycle_config_xml => lifecycle_config);
        self.parse_admission_configs();
        refresh_config!(self, "versioning", deserialize, versioning_config_xml => versioning_config);
        refresh_config!(self, "encryption", deserialize, encryption_config_xml => sse_config);
        refresh_config!(self, "tagging", deserialize, tagging_config_xml => tagging_config);
        refresh_config!(self, "replication", deserialize, replication_config_xml => replication_config);
        // A stored targets blob that cannot be decoded must not collapse into
        // the empty target set: that is indistinguishable from "no replication
        // configured", so replication stops and no caller ever sees an error
        // (rustfs/backlog#2282). Leaving the typed field `None` while the raw
        // bytes stay non-empty is the retained parse failure every targets
        // reader keys off; the bytes are preserved so the configuration is
        // still recoverable.
        self.bucket_target_config = None;
        if !self.bucket_targets_config_json.is_empty() {
            match serde_json::from_slice::<BucketTargets>(&self.bucket_targets_config_json) {
                Ok(targets) => self.bucket_target_config = Some(targets),
                Err(e) => tracing::error!(
                    event = "bucket_metadata_parse_failed",
                    component = "ecstore",
                    subsystem = "bucket_metadata",
                    bucket = %self.name,
                    config = "bucket_targets",
                    error = %e,
                    "Bucket replication targets are unreadable; replication for this bucket fails closed"
                ),
            }
        } else {
            self.bucket_target_config = Some(BucketTargets::default());
        }
        refresh_config!(self, "cors", deserialize, cors_config_xml => cors_config);
        refresh_config!(self, "logging", deserialize, logging_config_xml => logging_config);
        refresh_config!(self, "website", deserialize, website_config_xml => website_config);
        refresh_config!(self, "accelerate", deserialize, accelerate_config_xml => accelerate_config);
        refresh_config!(self, "request_payment", deserialize, request_payment_config_xml => request_payment_config);
        refresh_config!(self, "public_access_block", deserialize, public_access_block_config_xml => public_access_block_config);
        if !self.bucket_acl_config_json.is_empty()
            && let Err(e) = String::from_utf8(self.bucket_acl_config_json.clone()).map(|acl| self.bucket_acl_config = Some(acl))
        {
            tracing::warn!(
                event = "bucket_metadata_parse_failed",
                component = "ecstore",
                subsystem = "bucket_metadata",
                bucket = %self.name,
                config = "bucket_acl",
                error = %e,
                "Failed to parse bucket metadata config"
            );
        }

        if !self.name.is_empty() {
            let unreadable: Vec<(&'static str, usize)> = XML_BUCKET_CONFIG_FILES
                .iter()
                .filter_map(|config| self.xml_config_unreadable_len(config).map(|raw_len| (*config, raw_len)))
                .collect();
            super::config_parse_mode::record_bucket_config_parse_state(&self.name, &unreadable);
        }

        Ok(())
    }
}

pub(crate) async fn load_bucket_incarnation(api: Arc<ECStore>, bucket: &str) -> Result<Option<Uuid>> {
    let path = format!("{BUCKET_META_PREFIX}/{bucket}/{BUCKET_INCARNATION_FILE}");
    let data = match read_config_preserve_empty(api, &path).await {
        Ok(data) => data,
        Err(Error::ConfigNotFound) => return Ok(None),
        Err(err) => return Err(err),
    };
    let incarnation =
        Uuid::from_slice(&data).map_err(|err| Error::other(format!("persisted bucket incarnation is invalid: {err}")))?;
    if incarnation.is_nil() {
        return Err(Error::other("persisted bucket incarnation is nil"));
    }
    Ok(Some(incarnation))
}

pub(crate) async fn save_bucket_incarnation(api: Arc<ECStore>, bucket: &str, incarnation: Uuid) -> Result<()> {
    if incarnation.is_nil() {
        return Err(Error::other("cannot persist a nil bucket incarnation"));
    }
    let path = format!("{BUCKET_META_PREFIX}/{bucket}/{BUCKET_INCARNATION_FILE}");
    save_config(api, &path, incarnation.as_bytes().to_vec()).await
}

pub async fn load_bucket_metadata(api: Arc<ECStore>, bucket: &str) -> Result<BucketMetadata> {
    load_bucket_metadata_parse(api, bucket, true).await
}

pub async fn load_bucket_metadata_parse(api: Arc<ECStore>, bucket: &str, parse: bool) -> Result<BucketMetadata> {
    Ok(load_bucket_metadata_parse_with_presence(api, bucket, parse).await?.0)
}

/// The returned `bool` reports whether the metadata was actually read from
/// persisted storage; `false` means no metadata exists for this bucket on this
/// store and the returned value is a fabricated in-memory default.
pub(crate) async fn load_bucket_metadata_parse_with_presence(
    api: Arc<ECStore>,
    bucket: &str,
    parse: bool,
) -> Result<(BucketMetadata, bool)> {
    load_bucket_metadata_inner(api, bucket, parse, SidecarPolicy::Strict).await
}

enum SidecarPolicy {
    Strict,
    VectorRecovery,
}

/// Read a persisted Vector bucket for directory recovery without populating the cache.
/// An interrupted creation or retired generation may lack its sidecar. Such records
/// can only guide cleanup and must never authorize a foreground operation.
///
/// # Errors
/// Returns storage and validation errors, including a missing sidecar for a live
/// generation. Absent metadata returns `Ok(None)`.
pub async fn load_vector_bucket_metadata_for_recovery(api: Arc<ECStore>, bucket: &str) -> Result<Option<BucketMetadata>> {
    let (metadata, persisted) = load_bucket_metadata_inner(api, bucket, true, SidecarPolicy::VectorRecovery).await?;
    Ok(persisted.then_some(metadata))
}

async fn load_bucket_metadata_inner(
    api: Arc<ECStore>,
    bucket: &str,
    parse: bool,
    sidecar_policy: SidecarPolicy,
) -> Result<(BucketMetadata, bool)> {
    let (metadata_res, incarnation_res) = tokio::join!(
        read_bucket_metadata(api.clone(), bucket).boxed(),
        load_bucket_incarnation(api.clone(), bucket).boxed(),
    );
    let (mut bm, persisted) = match metadata_res {
        Ok(res) => (res, true),
        Err(err) => {
            if err != Error::ConfigNotFound {
                return Err(err);
            }

            (BucketMetadata::new(bucket), false)
        }
    };

    let incarnation = incarnation_res?;
    if persisted {
        if bm.name.is_empty() {
            bm.name = bucket.to_string();
        } else if bm.name != bucket {
            return Err(Error::FileCorrupt);
        }
        if let Some(incarnation) = incarnation {
            if !bm.bucket_incarnation_id.is_nil() && bm.bucket_incarnation_id != incarnation {
                return Err(Error::other("bucket incarnation sidecar does not match bucket metadata"));
            }
            bm.bucket_incarnation_id = incarnation;
            bm.bucket_incarnation_sidecar = true;
        } else if !bm.bucket_incarnation_id.is_nil() {
            let allow_missing_sidecar = matches!(sidecar_policy, SidecarPolicy::VectorRecovery)
                && is_canonical_vector_storage_bucket_id(bucket)
                && bm.bucket_kind()? == BucketKind::Vector
                && (bm.is_uncommitted_creation_intent()
                    || crate::bucket::retirement::is_retired(api, bucket, bm.bucket_incarnation_id).await?);
            if !allow_missing_sidecar {
                return Err(Error::other(MissingIncarnationSidecar(bucket.to_owned())));
            }
            bm.bucket_incarnation_sidecar = false;
        }
    }
    // A sidecar without `.metadata.bin` is the window between the two legacy
    // migration writes (rustfs/rustfs#8003): the sidecar lands first, and a
    // crash or lost namespace lease before the metadata write leaves the
    // bucket in this state on every node. Report it as not persisted so the
    // migration runs again; the writers adopt the stored incarnation instead
    // of minting a new one, so the sidecar keeps its authority.

    bm.default_timestamps();

    // An absent reserved name carries only a presence result. A fabricated
    // default cannot establish a managed identity or be interpreted as General.
    if parse && (persisted || !is_canonical_vector_storage_bucket_id(bucket)) {
        bm.parse_all_configs()?;
    }

    Ok((bm, persisted))
}

fn bucket_metadata_path(bucket: &str) -> String {
    format!("{BUCKET_META_PREFIX}/{bucket}/{BUCKET_METADATA_FILE}")
}

async fn read_bucket_metadata(api: Arc<ECStore>, bucket: &str) -> Result<BucketMetadata> {
    if bucket.is_empty() {
        error!("bucket name empty");
        return Err(Error::other("invalid argument"));
    }

    let file_path = bucket_metadata_path(bucket);

    let data = read_config_preserve_empty(api, &file_path).await?;

    BucketMetadata::check_header(&data)?;

    let bm = BucketMetadata::unmarshal(&data[4..])?;

    Ok(bm)
}
fn _write_time<S>(t: &OffsetDateTime, s: S) -> std::result::Result<S::Ok, S::Error>
where
    S: Serializer,
{
    let mut buf = vec![0x0; 15];

    let sec = t.unix_timestamp() - 62135596800;
    let nsec = t.nanosecond();
    buf[0] = 0xc7; // mext8
    buf[1] = 0x0c; // Length
    buf[2] = 0x05; // Time extension type
    BigEndian::write_u64(&mut buf[3..], sec as u64);
    BigEndian::write_u32(&mut buf[11..], nsec);
    s.serialize_bytes(&buf)
}

#[cfg(test)]
mod test {
    use super::*;
    use crate::bucket::metadata_test::{NOTIFICATION_QUEUE_XML, assert_notification_queue};

    /// rustfs/backlog#1734: `StorageError::clone` rebuilds I/O errors from
    /// their text. The unreadable-config refusal must stay typed across that
    /// clone, or a cloned error stops mapping to its retryable S3 response.
    #[test]
    fn unreadable_config_refusal_survives_storage_error_clone() {
        let err = unreadable_config_error("b", BUCKET_TAGGING_CONFIG, 7);
        let cloned = err.clone();
        assert!(is_unreadable_config_error(&cloned), "clone lost the typed refusal: {cloned}");
        assert_eq!(unreadable_config_refusal(&cloned).map(|r| r.raw_len), Some(7));
        assert!(is_unreadable_config_error(&err));
    }

    /// Decode a whitespace-tolerant hex fixture into bytes.
    fn decode_hex(s: &str) -> Vec<u8> {
        let s: String = s.chars().filter(|c| !c.is_whitespace()).collect();
        (0..s.len())
            .step_by(2)
            .map(|i| u8::from_str_radix(&s[i..i + 2], 16).expect("valid hex fixture"))
            .collect()
    }

    /// backlog#580: prove RustFS parses a real MinIO-written bucket `.metadata.bin`
    /// blob without loss. The fixture is the raw `.metadata.bin` object body
    /// (4-byte `format|version` header + msgpack) carved from the
    /// `.minio.sys/buckets/interop/.metadata.bin` object written by MinIO
    /// `RELEASE.2025-07-23` — see `tests/fixtures/minio/README.md`.
    #[test]
    fn parses_real_minio_bucket_metadata_blob_without_loss() {
        let blob = decode_hex(include_str!("../../tests/fixtures/minio/bucket_metadata.blob.hex"));

        // Same 4-byte format|version header (1|1) and msgpack layout as MinIO.
        BucketMetadata::check_header(&blob).expect("valid .metadata.bin header");
        let mut bm = BucketMetadata::unmarshal(&blob[4..]).expect("unmarshal MinIO bucket metadata");
        assert!(
            bm.bucket_incarnation_id.is_nil(),
            "legacy MinIO metadata has no RustFS bucket incarnation field"
        );

        // Raw config fields survive the msgpack decode (PascalCase MinIO field names).
        assert_eq!(bm.name, "interop");
        assert!(!bm.policy_config_json.is_empty(), "policy JSON present");
        assert!(!bm.lifecycle_config_xml.is_empty(), "lifecycle XML present");
        assert!(!bm.object_lock_config_xml.is_empty(), "object-lock XML present");
        assert!(!bm.versioning_config_xml.is_empty(), "versioning XML present");
        assert!(!bm.tagging_config_xml.is_empty(), "tagging XML present");
        assert!(!bm.quota_config_json.is_empty(), "quota JSON present");

        // Typed parse of each stored config must succeed. `parse_all_configs`
        // logs+skips on error, so a None here means a real MinIO-compat parse gap.
        bm.parse_all_configs().expect("parse_all_configs");
        assert!(bm.policy_config.is_some(), "policy parsed");
        assert!(bm.versioning_config.is_some(), "versioning parsed");
        assert!(bm.object_lock_config.is_some(), "object-lock parsed");
        assert!(bm.tagging_config.is_some(), "tagging parsed");
        assert!(bm.quota_config.is_some(), "quota parsed");
        assert!(
            bm.lifecycle_config.is_some(),
            "lifecycle parsed (MinIO writes an <ExpiryUpdatedAt> extension element)"
        );
        assert!(bm.notification_config.is_some(), "notification parsed");
        assert!(bm.sse_config.is_some(), "encryption (SSE) parsed");
        assert!(bm.replication_config.is_some(), "replication parsed");

        // Object lock is expressed through the parsed config, not the legacy
        // `LockEnabled` flag (MinIO leaves that false for config-based locks).
        assert!(bm.object_locking(), "object lock active via parsed config");
    }

    /// backlog#580: KNOWN GAP (flagged 2026-03-06: "inline_data 前缀不同"). RustFS's
    /// inline-data extraction does not yet recover the object body from a
    /// MinIO-written bucket-metadata object: `into_fileinfo(read_data=true).data`
    /// returns bytes that are not the `.metadata.bin` blob (no `format|version`
    /// header). Kept as an ignored, documented reproduction until the MinIO
    /// inline-data framing is handled on the read path.
    /// backlog#580: prove RustFS reads a MinIO-written **inlined** bucket-metadata
    /// object end-to-end. MinIO stores inline data as `[bitrot hash][object body]`
    /// (the "`inline_data` 前缀不同" gap flagged on 2026-03-06 is that
    /// bitrot prefix, not a format incompatibility). Running the raw inline shard
    /// through RustFS's `BitrotReader` with the default `HighwayHash256S` must
    /// verify the checksum and yield the exact `.metadata.bin` blob.
    #[tokio::test]
    async fn reads_minio_inline_bucket_metadata_via_bitrot() {
        use crate::erasure::coding::BitrotReader;
        use rustfs_utils::HashAlgorithm;

        let xlmeta = decode_hex(include_str!("../../tests/fixtures/minio/bucket_metadata_full.xlmeta.hex"));
        let fm = rustfs_filemeta::FileMeta::load(&xlmeta).expect("parse MinIO xl.meta");
        let fi = fm
            .into_fileinfo("interop", ".metadata.bin", "", true, false, false)
            .expect("into_fileinfo");
        // The raw inline shard is `[HighwayHash256 (32B)][object body]`.
        let inline = fi.data.expect("inline shard present");
        let algo = HashAlgorithm::HighwayHash256S;
        let body_len = inline.len() - algo.size();

        let mut reader = BitrotReader::new(std::io::Cursor::new(inline.to_vec()), body_len, algo, false);
        let mut body = vec![0u8; body_len];
        let read = reader.read(&mut body).await.expect("bitrot verify + read MinIO inline shard");
        assert_eq!(read, body_len);

        // The verified body is exactly the `.metadata.bin` blob, and it parses.
        BucketMetadata::check_header(&body).expect("recovered body is a valid .metadata.bin");
        let mut bm = BucketMetadata::unmarshal(&body[4..]).expect("unmarshal recovered blob");
        assert_eq!(bm.name, "interop");
        assert!(!bm.bucket_creation_committed, "legacy metadata must default to uncommitted");
        assert!(!bm.bucket_creation_commit_record_present, "legacy metadata has no creation-commit record");
        let rewritten = BucketMetadata::unmarshal(&bm.marshal_msg().expect("rewrite legacy metadata"))
            .expect("read rewritten legacy metadata");
        assert!(
            !rewritten.bucket_creation_commit_record_present,
            "rewriting legacy metadata must not fabricate a creation intent"
        );
        bm.parse_all_configs().expect("parse recovered configs");
        assert!(bm.lifecycle_config.is_some());
    }

    #[tokio::test]
    async fn marshal_msg() {
        // write_time(OffsetDateTime::UNIX_EPOCH).unwrap();

        let mut bm = BucketMetadata::new("dada");
        bm.bucket_creation_committed = true;

        let buf = bm.marshal_msg().unwrap();

        let new = BucketMetadata::unmarshal(&buf).unwrap();

        assert_eq!(bm.name, new.name);
        assert!(new.bucket_creation_committed);
        assert!(new.bucket_creation_commit_record_present);
        assert!(!bm.bucket_incarnation_id.is_nil());
        assert_eq!(bm.bucket_incarnation_id, new.bucket_incarnation_id);
    }

    #[test]
    fn bucket_incarnation_msgpack_rejects_invalid_binary_length() {
        let mut fixture = Vec::new();
        rmp::encode::write_map_len(&mut fixture, 1).unwrap();
        rmp::encode::write_str(&mut fixture, "BucketIncarnationID").unwrap();
        rmp::encode::write_bin(&mut fixture, &[0_u8; 15]).unwrap();

        let err = BucketMetadata::unmarshal(&fixture).expect_err("non-UUID incarnation bytes must fail closed");
        assert!(err.to_string().contains("invalid BucketIncarnationID"));
    }

    #[test]
    fn same_name_bucket_metadata_gets_a_new_incarnation() {
        let old = BucketMetadata::new("recreated");
        let new = BucketMetadata::new("recreated");

        assert!(!old.bucket_incarnation_id.is_nil());
        assert!(!new.bucket_incarnation_id.is_nil());
        assert_ne!(old.bucket_incarnation_id, new.bucket_incarnation_id);
    }

    #[test]
    fn regular_bucket_metadata_constructor_does_not_seed_durability() {
        temp_env::with_var_unset(crate::bucket::durability::ENV_NEW_BUCKET_DURABILITY_MODE, || {
            let metadata = BucketMetadata::new("legacy-or-fabricated");
            assert!(metadata.durability_config_json.is_empty());
            assert!(metadata.durability_config().is_none());
        });
    }

    #[test]
    fn new_bucket_metadata_constructor_inherits_default_durability() {
        temp_env::with_var_unset(crate::bucket::durability::ENV_NEW_BUCKET_DURABILITY_MODE, || {
            let metadata = BucketMetadata::new_with_default_durability("new-user-bucket");
            assert!(metadata.durability_config().is_none());

            let encoded = metadata.marshal_msg().expect("marshal metadata");
            let decoded = BucketMetadata::unmarshal(&encoded).expect("unmarshal metadata");
            assert_eq!(decoded.durability_config_json, metadata.durability_config_json);
            assert!(decoded.durability_config().is_none());
        });
    }

    #[test]
    fn new_bucket_metadata_constructor_can_inherit_global_durability() {
        temp_env::with_var(crate::bucket::durability::ENV_NEW_BUCKET_DURABILITY_MODE, Some("inherit"), || {
            let metadata = BucketMetadata::new_with_default_durability("strict-fleet-new-bucket");
            assert!(metadata.durability_config_json.is_empty());
            assert!(metadata.durability_config().is_none());
        });
    }

    #[test]
    fn site_replication_config_updates_cannot_replace_bucket_incarnation() {
        let mut metadata = BucketMetadata::new("site-replication-update");
        let incarnation = metadata.bucket_incarnation_id;

        metadata
            .update_config(BUCKET_POLICY_CONFIG, br#"{"Version":"2012-10-17","Statement":[]}"#.to_vec())
            .unwrap();
        metadata.update_config(OBJECT_LOCK_CONFIG, Vec::new()).unwrap();

        assert_eq!(metadata.bucket_incarnation_id, incarnation);
    }

    #[test]
    fn persisted_bucket_tags_keep_separate_s3_and_swift_limits() {
        use rustfs_gateway_types::cors_tagging::PersistedTag as Tag;

        let tag = |key: String, value: &str| Tag {
            key: Some(key),
            value: Some(value.to_owned()),
        };
        let acl = tag("swift-acl-read".to_owned(), ".r:*,AUTH_other");
        assert_eq!(
            validate_tag_set_entries(std::slice::from_ref(&acl)),
            Err("The TagValue you have provided is invalid")
        );

        let mut tags = vec![acl.clone()];
        tags.extend((0..MAX_BUCKET_TAGS).map(|i| tag(format!("team-{i}"), "blue")));
        tags.extend((0..MAX_SWIFT_METADATA_COUNT).map(|i| tag(format!("{SWIFT_CONTAINER_META_TAG_PREFIX}item!{i}"), "a,b")));
        assert_eq!(validate_persisted_bucket_tags(&tags), Ok(()));

        tags.push(tag(format!("{SWIFT_CONTAINER_META_TAG_PREFIX}overflow"), "a,b"));
        assert_eq!(validate_persisted_bucket_tags(&tags), Err("Too many Swift metadata tags"));
        tags.pop();

        tags.push(acl);
        assert_eq!(
            validate_persisted_bucket_tags(&tags),
            Err("Cannot provide multiple Tags with the same key")
        );
        tags.pop();

        tags[0].value = Some(".r:*,".repeat(1700));
        assert_eq!(validate_persisted_bucket_tags(&tags), Err("The TagValue you have provided is invalid"));
    }

    /// backlog#2292: a replicated config is stamped with the source
    /// `updated_at` it was given, not the local clock, while the plain
    /// `update_config` entry keeps stamping the local clock.
    #[test]
    fn bucket_tag_updates_reject_unreadable_shapes_without_replacing_metadata() {
        let mut metadata = BucketMetadata::new("validated-tags");
        let valid = br#"<Tagging><TagSet><Tag><Key>team</Key><Value></Value></Tag></TagSet></Tagging>"#.to_vec();
        metadata
            .update_config(BUCKET_TAGGING_CONFIG, valid.clone())
            .expect("empty value is valid");
        let updated = metadata.tagging_config_updated_at;
        for invalid in [
            "<Tagging><TagSet><Tag><Key>team</Key></Tag></TagSet></Tagging>".to_owned(),
            "<Tagging><TagSet><Tag><Key></Key><Value>x</Value></Tag></TagSet></Tagging>".to_owned(),
            "<Tagging><TagSet><Tag><Key>team</Key><Value>x</Value></Tag><Tag><Key>team</Key><Value>y</Value></Tag></TagSet></Tagging>".to_owned(),
            format!("<Tagging><TagSet>{}</TagSet></Tagging>", (0..51).map(|i| format!("<Tag><Key>k{i}</Key><Value>v</Value></Tag>")).collect::<String>()),
        ] {
            assert!(metadata.update_config_at(BUCKET_TAGGING_CONFIG, invalid.into_bytes(), updated + time::Duration::hours(1)).is_err());
            assert_eq!(metadata.tagging_config_xml, valid);
            assert_eq!(metadata.tagging_config_updated_at, updated);
        }
        metadata.tagging_config_xml = b"legacy corrupt tags".to_vec();
        metadata
            .update_config(BUCKET_TAGGING_CONFIG, Vec::new())
            .expect("deletion repairs legacy corruption");
        assert!(metadata.tagging_config_xml.is_empty());
    }

    #[test]
    fn edits_of_two_writers_never_have_the_same_time() {
        let now = OffsetDateTime::from_unix_timestamp(1_800_000_000).expect("time") + time::Duration::microseconds(7);
        let [first, second] = [1, 999].map(time::Duration::nanoseconds);
        let ahead = now + time::Duration::nanoseconds(300_500);
        for replaced in [None, Some(now - time::Duration::seconds(1)), Some(now), Some(ahead)] {
            let stamps = [first, second].map(|writer| edit_stamp(now, replaced, writer));
            assert_ne!(stamps[0], stamps[1], "{replaced:?}");
            for stamp in stamps {
                assert!(stamp >= now && replaced.is_none_or(|replaced| stamp > replaced), "{replaced:?} {stamp}");
                assert!(stamp - now.max(replaced.unwrap_or(now)) <= time::Duration::microseconds(2));
            }
        }
        let precise = now + time::Duration::nanoseconds(123);
        assert_eq!(edit_stamp(precise, None, first), precise, "a clock that counts nanoseconds needs no help");
    }

    /// While the record that two sites replace is ahead of their clocks, only the writer tells edits of the same second apart,
    /// and two processes can draw the same digits. The receiver has to decide by the content then.
    #[test]
    fn two_sites_with_the_same_digits_stamp_different_edits_alike() {
        let now = OffsetDateTime::from_unix_timestamp(1_800_000_000).expect("time");
        let ahead = now + time::Duration::seconds(2);
        let later = now + time::Duration::milliseconds(900);
        let writer = time::Duration::nanoseconds(7);
        assert_eq!(edit_stamp(now, Some(ahead), writer), edit_stamp(later, Some(ahead), writer));
    }

    /// Two sites replace a record that is ahead of both clocks, before either knows the edit of the other one.
    #[test]
    fn the_later_of_two_edits_wins_although_the_replaced_record_is_ahead() {
        let now = OffsetDateTime::from_unix_timestamp(1_800_000_001).expect("time");
        let ahead = now + time::Duration::seconds(30);
        let [low, high] = [1, 999].map(time::Duration::nanoseconds);
        for seconds in [1, 9, 900] {
            let later = now + time::Duration::seconds(seconds);
            let replaced = Some(ahead.max(later));
            for (first, second) in [(low, low), (low, high), (high, low)] {
                assert!(edit_stamp(now, replaced, first) < edit_stamp(later, replaced, second), "{seconds}");
            }
            assert!(expiry_edit_stamp(now, replaced) < expiry_edit_stamp(later, replaced), "{seconds}");
        }
    }

    /// The bucket can be new here and its settings never made, and then the clock of the site that makes one can be behind.
    #[test]
    fn a_setting_that_was_never_made_is_not_newer_than_an_edit_of_a_site_whose_clock_is_behind() {
        let mut metadata = BucketMetadata::new("never-made");
        metadata.created = OffsetDateTime::from_unix_timestamp(1_800_000_000).expect("time");
        metadata.default_timestamps();
        let before = |duration| metadata.created - duration;
        let files = [
            BUCKET_POLICY_CONFIG,
            BUCKET_TAGGING_CONFIG,
            BUCKET_VERSIONING_CONFIG,
            BUCKET_REPLICATION_CONFIG,
            BUCKET_LIFECYCLE_CONFIG,
        ];
        for file in files {
            assert!(!metadata.setting_is_newer(file, before(time::Duration::minutes(15))), "{file}");
            // That was made for an earlier bucket with the same name.
            assert!(metadata.setting_is_newer(file, before(time::Duration::minutes(16))), "{file}");
        }

        // A bucket can be created with a setting. Then it was made, and at that time.
        let mut with_versioning = metadata.clone();
        with_versioning.versioning_config_xml = b"<VersioningConfiguration/>".to_vec();
        assert!(with_versioning.setting_is_newer(BUCKET_VERSIONING_CONFIG, before(time::Duration::seconds(1))));

        // A removal is an edit, also if it is older than the bucket.
        let removed_at = before(time::Duration::minutes(5));
        let mut removed = metadata.clone();
        for file in files {
            removed.update_config_at(file, Vec::new(), removed_at).expect("removal");
            assert!(removed.setting_is_newer(file, removed_at - time::Duration::seconds(1)), "{file}");
            assert!(!removed.setting_is_newer(file, removed_at), "{file}");
        }
    }

    #[test]
    fn a_local_edit_is_later_than_the_peer_edit_that_it_replaces() {
        let mut metadata = BucketMetadata::new("clock-ahead");
        let policy = br#"{"Version":"2012-10-17","Statement":[]}"#.to_vec();
        let ahead = OffsetDateTime::now_utc() + time::Duration::minutes(5);
        metadata
            .update_config_at(BUCKET_POLICY_CONFIG, policy.clone(), ahead)
            .expect("edit of a site whose clock is ahead");
        assert!(metadata.update_config(BUCKET_POLICY_CONFIG, policy).expect("local edit") > ahead);
        let rules = br#"<ReplicationConfiguration><Role></Role><Rule><Status>Enabled</Status><Destination><Bucket>arn:aws:s3:::dest</Bucket></Destination></Rule></ReplicationConfiguration>"#.to_vec();
        metadata
            .update_config_at(BUCKET_REPLICATION_CONFIG, rules, ahead)
            .expect("rules of a site whose clock is ahead");
        assert!(
            metadata
                .update_config(BUCKET_REPLICATION_CONFIG, Vec::new())
                .expect("local removal of the rules")
                > ahead
        );
        assert!(
            metadata
                .update_config(BUCKET_POLICY_CONFIG, Vec::new())
                .expect("local removal")
                > ahead
        );
        let tagging = metadata
            .update_config(BUCKET_TAGGING_CONFIG, Vec::new())
            .expect("another config");
        assert!(tagging < ahead, "each config has its own time");
    }

    fn lifecycle(rules: &str, expiry_updated_at: Option<OffsetDateTime>) -> Vec<u8> {
        let axis = expiry_updated_at.map_or_else(String::new, |at| {
            format!(
                "<ExpiryUpdatedAt>{}</ExpiryUpdatedAt>",
                rustfs_lifecycle::format_lifecycle_date(at).expect("time")
            )
        });
        format!("<LifecycleConfiguration>{axis}{rules}</LifecycleConfiguration>").into_bytes()
    }

    const EXPIRY_RULE: &str = "<Rule><ID>e</ID><Status>Enabled</Status><Filter><Prefix>logs/</Prefix></Filter><Expiration><Days>3</Days></Expiration></Rule>";
    const TRANSITION_RULE: &str = "<Rule><ID>t</ID><Status>Enabled</Status><Filter><Prefix>cold/</Prefix></Filter>\
<Transition><Days>1</Days><StorageClass>COLD</StorageClass></Transition></Rule>";

    fn expiry_axis(metadata: &BucketMetadata) -> Option<OffsetDateTime> {
        let stored = deserialize::<PersistedLifecycleConfiguration>(&metadata.lifecycle_config_xml).expect("stored rules");
        stored
            .expiry_updated_at
            .map(|at| rustfs_lifecycle::parse_lifecycle_date(&at).expect("stored time"))
    }

    /// The rules of a site whose clock is ahead are stored with its time in the document, and with the time of this site beside
    /// it. Sites order them by the former.
    #[test]
    fn a_local_lifecycle_edit_is_later_than_the_expiry_rules_that_it_replaces() {
        let now = OffsetDateTime::now_utc();
        let ahead = now + time::Duration::minutes(5);
        let received = || {
            let mut metadata = BucketMetadata::new("lifecycle-clock-ahead");
            let stored_at = metadata
                .update_config(BUCKET_LIFECYCLE_CONFIG, lifecycle(EXPIRY_RULE, Some(ahead)))
                .expect("rules of a site whose clock is ahead");
            assert!(stored_at < ahead);
            metadata
        };
        let config = |rules: &str, at| deserialize::<PersistedLifecycleConfiguration>(&lifecycle(rules, at)).expect("rules");

        let removed_at = received()
            .update_config(BUCKET_LIFECYCLE_CONFIG, Vec::new())
            .expect("local removal");
        assert!(removed_at > ahead);

        // Neither the time that the document carries nor rules without expiry change that.
        for (rules, carried) in [
            (EXPIRY_RULE, None),
            (EXPIRY_RULE, Some(now - time::Duration::days(30))),
            (EXPIRY_RULE, Some(ahead + time::Duration::days(30))),
            (TRANSITION_RULE, None),
        ] {
            let mut metadata = received();
            let (stored, updated) = metadata
                .update_lifecycle_config(config(rules, carried), true, now)
                .expect("local edit");
            assert!(updated > ahead && updated <= ahead + time::Duration::seconds(1), "{rules} {carried:?}");
            assert_eq!(expiry_axis(&metadata), Some(updated), "{rules} {carried:?}");
            assert_eq!(metadata.lifecycle_config_updated_at, updated);
            assert_eq!(metadata.lifecycle_config_xml, serialize(&stored).expect("stored rules"));
        }
    }

    /// What is stored and what the other sites get must be the same time, and the document keeps milliseconds of it.
    #[test]
    fn the_time_of_an_expiry_edit_survives_the_document() {
        let now = OffsetDateTime::from_unix_timestamp_nanos(1_800_000_000_123_456_789).expect("time");
        let config = || deserialize::<PersistedLifecycleConfiguration>(&lifecycle(EXPIRY_RULE, None)).expect("rules");
        for replaced in [None, Some(now), Some(now + time::Duration::seconds(30))] {
            let mut metadata = BucketMetadata::new("lifecycle-precision");
            if let Some(replaced) = replaced {
                metadata
                    .update_config_at(BUCKET_LIFECYCLE_CONFIG, Vec::new(), replaced)
                    .expect("removal with the digits of an older version");
            }
            let (returned, updated) = metadata.update_lifecycle_config(config(), true, now).expect("edit");
            assert!(replaced.is_none_or(|replaced| updated > replaced), "{replaced:?}");
            assert_eq!(expiry_axis(&metadata), Some(updated), "{replaced:?}");
            assert_eq!(expiry_rules_edited_at(&returned), Some(updated), "{replaced:?}");
        }

        // A removal has its time beside the document, and has to compare with the others all the same.
        let mut metadata = BucketMetadata::new("lifecycle-removal-precision");
        let removed_at = metadata.update_config(BUCKET_LIFECYCLE_CONFIG, Vec::new()).expect("removal");
        assert_eq!(removed_at, removed_at.truncate_to_millisecond());
    }

    /// A rule expires objects at the same moment after an import, although the document is stored without offsets.
    #[test]
    fn a_lifecycle_date_with_an_offset_keeps_its_moment() {
        let rule = "<Rule><ID>d</ID><Status>Enabled</Status><Filter><Prefix>d/</Prefix></Filter>\
<Expiration><Date>2027-03-02T00:00:00+05:30</Date></Expiration>\
<Transition><Date>2027-03-01T20:00:00-04:00</Date><StorageClass>COLD</StorageClass></Transition></Rule>";
        let mut metadata = BucketMetadata::new("lifecycle-offset");
        let config = deserialize::<PersistedLifecycleConfiguration>(&lifecycle(rule, None)).expect("rules");
        metadata
            .update_lifecycle_config(config, true, OffsetDateTime::now_utc())
            .expect("edit");
        let stored = String::from_utf8(metadata.lifecycle_config_xml).expect("XML");
        assert!(stored.contains("<Date>2027-03-01T18:30:00.000Z</Date>"), "{stored}");
        assert!(stored.contains("<Date>2027-03-02T00:00:00.000Z</Date>"), "{stored}");
    }

    #[test]
    fn a_lifecycle_edit_moves_the_time_of_the_expiry_rules_only_if_it_replaces_them() {
        let config = |rules: &str| deserialize::<PersistedLifecycleConfiguration>(&lifecycle(rules, None)).expect("rules");
        let now = OffsetDateTime::now_utc().truncate_to_millisecond();
        let both = [EXPIRY_RULE, TRANSITION_RULE].concat();

        // The first edit gets the time of the clock as it is, also if the clock did not move since the bucket was created.
        let mut metadata = BucketMetadata::new("lifecycle-times");
        metadata.created = now;
        metadata.default_timestamps();
        metadata
            .update_lifecycle_config(config(EXPIRY_RULE), true, now)
            .expect("first edit");
        assert_eq!(expiry_axis(&metadata), Some(now));

        let later = now + time::Duration::seconds(1);
        let (_, updated) = metadata
            .update_lifecycle_config(config(&both), false, later)
            .expect("edit of the transitions");
        assert_eq!((updated, expiry_axis(&metadata)), (later, Some(now)));

        // Rules from before the document had a time for them are as old as the document, and they stay that old.
        let mut metadata = BucketMetadata::new("lifecycle-legacy");
        metadata
            .update_config_at(BUCKET_LIFECYCLE_CONFIG, lifecycle(EXPIRY_RULE, None), now)
            .expect("rules of an older version");
        metadata
            .update_lifecycle_config(config(&both), false, later)
            .expect("edit of the transitions");
        assert_eq!(expiry_axis(&metadata), Some(now));

        // Rules without expiry say nothing about the expiry rules of the other sites, but the time of a removal stays known.
        let mut metadata = BucketMetadata::new("lifecycle-transitions");
        metadata
            .update_lifecycle_config(config(TRANSITION_RULE), true, now)
            .expect("transitions only");
        assert_eq!(expiry_axis(&metadata), None);
        metadata
            .update_config_at(BUCKET_LIFECYCLE_CONFIG, Vec::new(), later)
            .expect("removal");
        metadata
            .update_lifecycle_config(config(TRANSITION_RULE), true, later + time::Duration::seconds(1))
            .expect("transitions after the removal");
        assert_eq!(expiry_axis(&metadata), Some(later));
    }

    #[test]
    fn update_config_at_stamps_the_given_time_and_update_config_stamps_now() {
        let source_time = OffsetDateTime::now_utc() - time::Duration::hours(3);
        let mut metadata = BucketMetadata::new("source-stamped");

        let stamped = metadata
            .update_config_at(BUCKET_POLICY_CONFIG, br#"{"Version":"2012-10-17","Statement":[]}"#.to_vec(), source_time)
            .unwrap();
        assert_eq!(stamped, source_time);
        assert_eq!(metadata.policy_config_updated_at, source_time);

        let tagging = b"<Tagging><TagSet><Tag><Key>k</Key><Value>v</Value></Tag></TagSet></Tagging>".to_vec();
        let stamped = metadata
            .update_config_at(BUCKET_TAGGING_CONFIG, tagging, source_time)
            .unwrap();
        assert_eq!(stamped, source_time);
        assert_eq!(metadata.tagging_config_updated_at, source_time);

        let before = OffsetDateTime::now_utc();
        let stamped = metadata
            .update_config(BUCKET_POLICY_CONFIG, br#"{"Version":"2012-10-17","Statement":[]}"#.to_vec())
            .unwrap();
        assert!(stamped >= before, "a local edit is stamped with the local clock");
        assert_eq!(metadata.policy_config_updated_at, stamped);
        assert_eq!(
            metadata.tagging_config_updated_at, source_time,
            "restamping one config must not move another config's stamp"
        );
    }

    #[test]
    fn object_locking_requires_lock_metadata_not_plain_versioning() {
        let mut bm = BucketMetadata::new("test-bucket");
        bm.versioning_config = Some(VersioningConfiguration {
            status: Some("Enabled".to_owned()),
            ..Default::default()
        });
        assert!(!bm.object_locking());

        bm.object_lock_config = Some(ObjectLockConfiguration {
            object_lock_enabled: Some("Enabled".to_owned()),
            ..Default::default()
        });
        assert!(bm.object_locking());
    }

    #[test]
    fn bucket_config_size_limit_preserves_last_accepted_policy() {
        let mut metadata = BucketMetadata::new("policy-size-limit");
        let stamp = OffsetDateTime::now_utc();
        let mut policy = br#"{"Version":"2012-10-17","Statement":[]}"#.to_vec();
        policy.resize(2 * 1024 * 1024, b' ');
        metadata
            .update_config_at(BUCKET_POLICY_CONFIG, policy.clone(), stamp)
            .expect("accept a policy exactly at the size limit");
        let mut oversized = policy.clone();
        oversized.push(b' ');
        let result = metadata.update_config_at(BUCKET_POLICY_CONFIG, oversized, stamp + time::Duration::seconds(1));
        assert!(matches!(result, Err(Error::InvalidArgument(..))));
        assert!(metadata.policy_config_json == policy, "rejection must preserve the accepted policy");
        assert_eq!(metadata.policy_config_updated_at, stamp);
    }

    #[test]
    fn admission_configs_leave_logging_unparsed() {
        let mut bm = BucketMetadata::new("bucket");
        bm.logging_config_xml = b"<BucketLoggingStatus/>".to_vec();
        bm.parse_admission_configs();
        assert!(bm.logging_config.is_none());
        bm.parse_all_configs().expect("parse logging config");
        assert!(bm.logging_config.is_some());
    }

    #[test]
    fn parse_all_configs_parses_stored_configs_without_store_dependency() {
        let mut bm = BucketMetadata::new("test-bucket");
        bm.policy_config_json = br#"{"Version":"2012-10-17","Statement":[]}"#.to_vec();
        bm.bucket_targets_config_json =
            br#"{"targets":[{"endpoint":"s3.amazonaws.com","targetbucket":"target-bucket","arn":"arn:aws:s3:::target-bucket"}]}"#
                .to_vec();

        bm.parse_all_configs().unwrap();

        assert!(bm.policy_config.is_some());
        let bucket_targets = bm.bucket_target_config.unwrap();
        assert_eq!(bucket_targets.targets.len(), 1);
        assert_eq!(bucket_targets.targets[0].endpoint, "s3.amazonaws.com");
        assert_eq!(bucket_targets.targets[0].target_bucket, "target-bucket");
    }

    /// rustfs/backlog#2282: a stored targets blob this build cannot decode
    /// must not become the empty target set, and must stay distinguishable
    /// from a bucket that never configured a target.
    #[test]
    fn unreadable_bucket_targets_never_degrade_to_an_empty_target_set() {
        let truncated = br#"{"targets":[{"endpoint":"s3.example.com","#.to_vec();
        let mut corrupt = BucketMetadata::new("corrupt-targets");
        corrupt.bucket_targets_config_json = truncated.clone();

        corrupt
            .parse_all_configs()
            .expect("one unreadable sub-config must not fail the whole metadata load");

        assert!(
            corrupt.bucket_target_config.is_none(),
            "an undecodable targets blob must not produce a target set at all"
        );
        assert!(corrupt.bucket_targets_unreadable());
        assert_eq!(
            corrupt.bucket_targets_config_json, truncated,
            "the raw bytes must survive so the configuration stays recoverable"
        );

        // The genuinely-absent case is unchanged, and the two now diverge.
        let mut absent = BucketMetadata::new("no-targets");
        absent.parse_all_configs().expect("absent targets parse");
        assert!(
            absent.bucket_target_config.as_ref().is_some_and(BucketTargets::is_empty),
            "a bucket that configured no target still reads as an empty target set"
        );
        assert!(!absent.bucket_targets_unreadable());
    }

    /// `Credentials` carries no struct-level `serde(default)`, so one target
    /// missing `secretKey` is a hard parse error for the whole document. That
    /// must surface as "unreadable", never as "no targets configured".
    #[test]
    fn bucket_targets_missing_secret_key_are_unreadable_not_empty() {
        let mut bm = BucketMetadata::new("missing-secret-key");
        bm.bucket_targets_config_json = br#"{"targets":[{"endpoint":"s3.example.com","targetbucket":"remote","arn":"arn:rustfs:replication:us-east-1:src:1","credentials":{"accessKey":"AKIAEXAMPLE"}}]}"#.to_vec();

        bm.parse_all_configs()
            .expect("a rejected targets document must not fail the whole metadata load");

        assert!(
            bm.bucket_targets_unreadable(),
            "a targets document rejected for a missing secretKey is unreadable, not empty"
        );
        assert!(bm.bucket_target_config.is_none());
    }

    /// rustfs/backlog#2309: the MinIO-origin `.metadata.bin` this repository
    /// already carries as a compatibility fixture stores
    /// `BucketTargetsConfigJSON` as a bare JSON array, which `BucketTargets`
    /// (a `{"targets":[…]}` struct with no array fallback) cannot decode. The
    /// bytes below are the exact payload the fixture in
    /// `metadata_test.rs::TEST_BUCKET_METADATA_HEX` decodes to, so if RustFS
    /// ever grows the array-shaped compatibility parse, this test is where the
    /// upgrade break is pinned and where the decision has to be recorded.
    #[test]
    fn minio_array_shaped_bucket_targets_are_unreadable() {
        let minio_array = br#"[{"endpoint":"http://target.example.com","targetBucket":"tb","region":"us-east-1"}]"#.to_vec();
        let mut bm = BucketMetadata::new("minio-array-targets");
        bm.bucket_targets_config_json = minio_array.clone();

        bm.parse_all_configs()
            .expect("a MinIO-shaped targets blob must not fail the whole metadata load");

        assert!(
            bm.bucket_targets_unreadable(),
            "an array-shaped MinIO targets blob is unreadable, not an empty target set"
        );
        assert!(bm.bucket_target_config.is_none());
        assert_eq!(
            bm.bucket_targets_config_json, minio_array,
            "the raw MinIO bytes must survive so the configuration stays recoverable"
        );
    }

    /// The invariant every branch of `parse_all_configs` shares: a stored but
    /// undecodable payload keeps its raw bytes and leaves the typed field
    /// `None`, so no branch fabricates a value. What a reader may then do with
    /// that state is decided per config; see the table on `parse_all_configs`.
    #[test]
    fn every_config_branch_retains_its_parse_failure_instead_of_defaulting() {
        let malformed_xml = b"<not-a-valid-document".to_vec();
        let malformed_json = b"{not-json".to_vec();

        let mut bm = BucketMetadata::new("all-configs-malformed");
        bm.policy_config_json = malformed_json.clone();
        bm.quota_config_json = malformed_json.clone();
        bm.bucket_targets_config_json = malformed_json.clone();
        bm.notification_config_xml = malformed_xml.clone();
        bm.lifecycle_config_xml = malformed_xml.clone();
        bm.object_lock_config_xml = malformed_xml.clone();
        bm.versioning_config_xml = malformed_xml.clone();
        bm.encryption_config_xml = malformed_xml.clone();
        bm.tagging_config_xml = malformed_xml.clone();
        bm.replication_config_xml = malformed_xml.clone();
        bm.cors_config_xml = malformed_xml.clone();
        bm.logging_config_xml = malformed_xml.clone();
        bm.website_config_xml = malformed_xml.clone();
        bm.accelerate_config_xml = malformed_xml.clone();
        bm.request_payment_config_xml = malformed_xml.clone();
        bm.public_access_block_config_xml = malformed_xml.clone();
        // `bucket_acl_config_json` is only checked for UTF-8, so only invalid
        // UTF-8 exercises its failure branch.
        bm.bucket_acl_config_json = vec![0xff, 0xfe];

        bm.parse_all_configs()
            .expect("a bucket whose every config is corrupt must still load its metadata");

        let cleared: [(&str, bool); 17] = [
            ("policy", bm.policy_config.is_none()),
            ("quota", bm.quota_config.is_none()),
            ("bucket_targets", bm.bucket_target_config.is_none()),
            ("notification", bm.notification_config.is_none()),
            ("lifecycle", bm.lifecycle_config.is_none()),
            ("object_lock", bm.object_lock_config.is_none()),
            ("versioning", bm.versioning_config.is_none()),
            ("encryption", bm.sse_config.is_none()),
            ("tagging", bm.tagging_config.is_none()),
            ("replication", bm.replication_config.is_none()),
            ("cors", bm.cors_config.is_none()),
            ("logging", bm.logging_config.is_none()),
            ("website", bm.website_config.is_none()),
            ("accelerate", bm.accelerate_config.is_none()),
            ("request_payment", bm.request_payment_config.is_none()),
            ("public_access_block", bm.public_access_block_config.is_none()),
            ("bucket_acl", bm.bucket_acl_config.is_none()),
        ];
        for (config, is_cleared) in cleared {
            assert!(is_cleared, "{config}: a corrupt payload must not be replaced by a default");
        }

        assert_eq!(bm.bucket_targets_config_json, malformed_json, "raw bytes are retained");
        assert_eq!(bm.lifecycle_config_xml, malformed_xml, "raw bytes are retained");
    }

    const REPARSE_XML_FIXTURES: [(&str, &[u8]); 13] = [
        (BUCKET_NOTIFICATION_CONFIG, br#"<NotificationConfiguration/>"#),
        (
            BUCKET_LIFECYCLE_CONFIG,
            br#"<LifecycleConfiguration><Rule><ID>keep</ID><Status>Enabled</Status><Expiration><Days>30</Days></Expiration></Rule></LifecycleConfiguration>"#,
        ),
        (
            OBJECT_LOCK_CONFIG,
            br#"<ObjectLockConfiguration><ObjectLockEnabled>Enabled</ObjectLockEnabled><Rule><DefaultRetention><Mode>GOVERNANCE</Mode><Days>7</Days></DefaultRetention></Rule></ObjectLockConfiguration>"#,
        ),
        (BUCKET_VERSIONING_CONFIG, br#"<VersioningConfiguration><Status>Enabled</Status></VersioningConfiguration>"#),
        (
            BUCKET_SSECONFIG,
            br#"<ServerSideEncryptionConfiguration><Rule><ApplyServerSideEncryptionByDefault><SSEAlgorithm>AES256</SSEAlgorithm></ApplyServerSideEncryptionByDefault></Rule></ServerSideEncryptionConfiguration>"#,
        ),
        (BUCKET_TAGGING_CONFIG, br#"<Tagging><TagSet><Tag><Key>team</Key><Value>blue</Value></Tag></TagSet></Tagging>"#),
        (
            BUCKET_REPLICATION_CONFIG,
            br#"<ReplicationConfiguration><Role>arn:aws:iam::123456789012:role/replication-role</Role><Rule><ID>copy</ID><Status>Enabled</Status><Prefix>documents/</Prefix><Destination><Bucket>arn:aws:s3:::destination-bucket</Bucket></Destination></Rule></ReplicationConfiguration>"#,
        ),
        (
            BUCKET_CORS_CONFIG,
            br#"<CORSConfiguration><CORSRule><AllowedOrigin>https://example.test</AllowedOrigin><AllowedMethod>GET</AllowedMethod></CORSRule></CORSConfiguration>"#,
        ),
        (BUCKET_LOGGING_CONFIG, br#"<BucketLoggingStatus/>"#),
        (BUCKET_WEBSITE_CONFIG, br#"<WebsiteConfiguration><IndexDocument><Suffix>index.html</Suffix></IndexDocument></WebsiteConfiguration>"#),
        (BUCKET_ACCELERATE_CONFIG, br#"<AccelerateConfiguration><Status>Enabled</Status></AccelerateConfiguration>"#),
        (BUCKET_REQUEST_PAYMENT_CONFIG, br#"<RequestPaymentConfiguration><Payer>BucketOwner</Payer></RequestPaymentConfiguration>"#),
        (
            BUCKET_PUBLIC_ACCESS_BLOCK_CONFIG,
            br#"<PublicAccessBlockConfiguration><BlockPublicAcls>true</BlockPublicAcls><IgnorePublicAcls>true</IgnorePublicAcls><BlockPublicPolicy>true</BlockPublicPolicy><RestrictPublicBuckets>true</RestrictPublicBuckets></PublicAccessBlockConfiguration>"#,
        ),
    ];

    fn reparse_xml_state(bm: &BucketMetadata, config: &str) -> &'static str {
        fn state<T>(raw: &[u8], parsed: &Option<T>) -> &'static str {
            match ConfigState::of(raw, parsed) {
                ConfigState::Absent => "absent",
                ConfigState::Valid(_) => "valid",
                ConfigState::Unreadable { .. } => "unreadable",
            }
        }
        match config {
            BUCKET_NOTIFICATION_CONFIG => state(&bm.notification_config_xml, &bm.notification_config),
            BUCKET_LIFECYCLE_CONFIG => state(&bm.lifecycle_config_xml, &bm.lifecycle_config),
            OBJECT_LOCK_CONFIG => state(&bm.object_lock_config_xml, &bm.object_lock_config),
            BUCKET_VERSIONING_CONFIG => state(&bm.versioning_config_xml, &bm.versioning_config),
            BUCKET_SSECONFIG => state(&bm.encryption_config_xml, &bm.sse_config),
            BUCKET_TAGGING_CONFIG => state(&bm.tagging_config_xml, &bm.tagging_config),
            BUCKET_REPLICATION_CONFIG => state(&bm.replication_config_xml, &bm.replication_config),
            BUCKET_CORS_CONFIG => state(&bm.cors_config_xml, &bm.cors_config),
            BUCKET_LOGGING_CONFIG => state(&bm.logging_config_xml, &bm.logging_config),
            BUCKET_WEBSITE_CONFIG => state(&bm.website_config_xml, &bm.website_config),
            BUCKET_ACCELERATE_CONFIG => state(&bm.accelerate_config_xml, &bm.accelerate_config),
            BUCKET_REQUEST_PAYMENT_CONFIG => state(&bm.request_payment_config_xml, &bm.request_payment_config),
            BUCKET_PUBLIC_ACCESS_BLOCK_CONFIG => state(&bm.public_access_block_config_xml, &bm.public_access_block_config),
            _ => panic!("unknown XML config: {config}"),
        }
    }

    // A persisted payload can change without going through the request decoder.
    fn replace_xml_raw(bm: &mut BucketMetadata, config: &str, raw: Vec<u8>) {
        match config {
            BUCKET_NOTIFICATION_CONFIG => bm.notification_config_xml = raw,
            BUCKET_LIFECYCLE_CONFIG => bm.lifecycle_config_xml = raw,
            OBJECT_LOCK_CONFIG => bm.object_lock_config_xml = raw,
            BUCKET_VERSIONING_CONFIG => bm.versioning_config_xml = raw,
            BUCKET_SSECONFIG => bm.encryption_config_xml = raw,
            BUCKET_TAGGING_CONFIG => bm.tagging_config_xml = raw,
            BUCKET_REPLICATION_CONFIG => bm.replication_config_xml = raw,
            BUCKET_CORS_CONFIG => bm.cors_config_xml = raw,
            BUCKET_LOGGING_CONFIG => bm.logging_config_xml = raw,
            BUCKET_WEBSITE_CONFIG => bm.website_config_xml = raw,
            BUCKET_ACCELERATE_CONFIG => bm.accelerate_config_xml = raw,
            BUCKET_REQUEST_PAYMENT_CONFIG => bm.request_payment_config_xml = raw,
            BUCKET_PUBLIC_ACCESS_BLOCK_CONFIG => bm.public_access_block_config_xml = raw,
            _ => panic!("unknown XML config: {config}"),
        }
    }

    #[test]
    fn reparse_xml_rejects_stale_views_after_corruption() {
        let corrupt = b"<not-a-valid-document";
        for (config, valid) in REPARSE_XML_FIXTURES {
            let mut bm = BucketMetadata::new("reparse-corrupt");
            bm.update_config(config, valid.to_vec()).expect("store valid XML");
            bm.parse_all_configs().expect("parse valid XML");
            assert_eq!(reparse_xml_state(&bm, config), "valid", "{config}: valid setup");

            replace_xml_raw(&mut bm, config, corrupt.to_vec());
            let before = bm.marshal_msg().expect("marshal corrupt raw metadata");
            bm.parse_all_configs()
                .expect("one corrupt config must not fail the metadata load");

            assert_eq!(reparse_xml_state(&bm, config), "unreadable", "{config}: stale view accepted");
            assert_eq!(bm.xml_config_unreadable_len(config), Some(corrupt.len()), "{config}: missing refusal");
            assert_eq!(
                bm.marshal_msg().expect("marshal reparsed metadata"),
                before,
                "{config}: persisted bytes changed"
            );
        }
    }

    #[test]
    fn reparse_xml_clears_stale_views_after_raw_is_removed() {
        for (config, valid) in REPARSE_XML_FIXTURES {
            let mut bm = BucketMetadata::new("reparse-removed");
            bm.update_config(config, valid.to_vec()).expect("store valid XML");
            bm.parse_all_configs().expect("parse valid XML");
            assert_eq!(reparse_xml_state(&bm, config), "valid", "{config}: valid setup");

            replace_xml_raw(&mut bm, config, Vec::new());
            let before = bm.marshal_msg().expect("marshal absent raw metadata");
            bm.parse_all_configs().expect("parse removed XML");

            assert_eq!(reparse_xml_state(&bm, config), "absent", "{config}: stale view survived removal");
            assert!(!bm.xml_config_unreadable(config), "{config}: absence is not corruption");
            assert_eq!(
                bm.marshal_msg().expect("marshal reparsed metadata"),
                before,
                "{config}: persisted bytes changed"
            );
        }
    }

    #[test]
    fn reparse_xml_recovers_after_corrupt_raw_is_repaired() {
        for (config, valid) in REPARSE_XML_FIXTURES {
            let mut bm = BucketMetadata::new("reparse-repaired");
            bm.update_config(config, valid.to_vec()).expect("store valid XML");
            bm.parse_all_configs().expect("parse valid XML");
            replace_xml_raw(&mut bm, config, b"<not-a-valid-document".to_vec());
            bm.parse_all_configs().expect("parse corrupt XML");
            assert_eq!(reparse_xml_state(&bm, config), "unreadable", "{config}: corrupt setup");

            replace_xml_raw(&mut bm, config, valid.to_vec());
            let before = bm.marshal_msg().expect("marshal repaired raw metadata");
            bm.parse_all_configs().expect("parse repaired XML");

            assert_eq!(reparse_xml_state(&bm, config), "valid", "{config}: repaired config must become readable");
            assert!(!bm.xml_config_unreadable(config), "{config}: repaired config is not corrupt");
            assert_eq!(
                bm.marshal_msg().expect("marshal reparsed metadata"),
                before,
                "{config}: persisted bytes changed"
            );
        }
    }

    #[test]
    fn lifecycle_update_config_clears_parsed_config_on_delete() {
        let mut bm = BucketMetadata::new("test-bucket");
        let lifecycle_xml = br#"<LifecycleConfiguration><Rule><ID>rule1</ID><Status>Enabled</Status><Expiration><Days>30</Days></Expiration></Rule></LifecycleConfiguration>"#;

        bm.update_config(BUCKET_LIFECYCLE_CONFIG, lifecycle_xml.to_vec())
            .expect("lifecycle config should update");
        bm.parse_all_configs().expect("lifecycle config should parse");
        assert!(bm.lifecycle_config.is_some());

        bm.update_config(BUCKET_LIFECYCLE_CONFIG, Vec::new())
            .expect("lifecycle config delete should update metadata");

        assert!(bm.lifecycle_config_xml.is_empty());
        assert!(bm.lifecycle_config.is_none());
    }

    /// Companion to the lifecycle case above. `parse_all_configs` skips empty
    /// XML rather than clearing, so without the explicit reset a cleared
    /// tagging config would keep serving the previously parsed tags.
    #[test]
    fn tagging_update_config_clears_parsed_config_on_delete() {
        let mut bm = BucketMetadata::new("test-bucket");
        let tagging_xml = br#"<Tagging><TagSet><Tag><Key>env</Key><Value>prod</Value></Tag></TagSet></Tagging>"#;

        bm.update_config(BUCKET_TAGGING_CONFIG, tagging_xml.to_vec())
            .expect("tagging config should update");
        bm.parse_all_configs().expect("tagging config should parse");
        assert!(bm.tagging_config.is_some());

        bm.update_config(BUCKET_TAGGING_CONFIG, Vec::new())
            .expect("tagging config delete should update metadata");

        assert!(bm.tagging_config_xml.is_empty());
        assert!(bm.tagging_config.is_none());

        // A re-parse must not resurrect them either.
        bm.parse_all_configs().expect("cleared tagging should parse");
        assert!(bm.tagging_config.is_none());
    }

    #[test]
    fn delete_admission_configs_update_parsed_state_atomically() {
        let mut bm = BucketMetadata::new("test-bucket");
        let versioning_xml = b"<VersioningConfiguration><Status>Enabled</Status></VersioningConfiguration>";
        let replication_xml = b"<ReplicationConfiguration><Role>arn:aws:s3:::target-bucket</Role><Rule><ID>rule1</ID><Status>Enabled</Status><Prefix></Prefix><Destination><Bucket>arn:aws:s3:::target-bucket</Bucket></Destination></Rule></ReplicationConfiguration>";

        bm.update_config(BUCKET_VERSIONING_CONFIG, versioning_xml.to_vec())
            .expect("valid versioning config should update parsed state");
        bm.update_config(BUCKET_REPLICATION_CONFIG, replication_xml.to_vec())
            .expect("valid replication config should update parsed state");

        assert!(bm.versioning_config.as_ref().is_some_and(VersioningConfiguration::enabled));
        assert_eq!(
            bm.replication_config.as_ref().map(|config| config.role.as_str()),
            Some("arn:aws:s3:::target-bucket")
        );

        assert!(
            bm.update_config(BUCKET_VERSIONING_CONFIG, b"<VersioningConfiguration>".to_vec())
                .is_err()
        );
        assert!(
            bm.update_config(BUCKET_REPLICATION_CONFIG, b"<ReplicationConfiguration>".to_vec())
                .is_err()
        );

        assert_eq!(bm.versioning_config_xml, versioning_xml);
        assert_eq!(bm.replication_config_xml, replication_xml);
        assert!(bm.versioning_config.as_ref().is_some_and(VersioningConfiguration::enabled));
        assert_eq!(
            bm.replication_config.as_ref().map(|config| config.role.as_str()),
            Some("arn:aws:s3:::target-bucket")
        );

        assert!(
            bm.update_config(
                BUCKET_VERSIONING_CONFIG,
                b"<VersioningConfiguration><Status>Enabld</Status></VersioningConfiguration>".to_vec(),
            )
            .is_err()
        );
        assert!(
            bm.update_config(
                BUCKET_REPLICATION_CONFIG,
                b"<ReplicationConfiguration><Role>arn:aws:s3:::target-bucket</Role><Rule><ID>rule1</ID><Status>Enabld</Status><Prefix></Prefix><Destination><Bucket>arn:aws:s3:::target-bucket</Bucket></Destination></Rule></ReplicationConfiguration>".to_vec(),
            )
            .is_err()
        );
        assert_eq!(bm.versioning_config_xml, versioning_xml);
        assert_eq!(bm.replication_config_xml, replication_xml);

        bm.versioning_config_xml = b"<VersioningConfiguration>".to_vec();
        bm.replication_config_xml = b"<ReplicationConfiguration>".to_vec();
        bm.parse_all_configs()
            .expect("bulk config parsing reports malformed fields through cleared typed state");

        assert!(bm.versioning_config.is_none());
        assert!(bm.replication_config.is_none());
    }

    #[tokio::test]
    async fn marshal_msg_complete_example() {
        // Create a complete BucketMetadata with various configurations
        let mut bm = BucketMetadata::new("test-bucket");

        // Set creation time to current time
        bm.created = OffsetDateTime::now_utc();
        bm.lock_enabled = true;

        // Add policy configuration
        let policy_json = r#"{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Principal":"*","Action":"s3:GetObject","Resource":"arn:aws:s3:::test-bucket/*"}]}"#;
        bm.policy_config_json = policy_json.as_bytes().to_vec();
        bm.policy_config_updated_at = OffsetDateTime::now_utc();

        // Add lifecycle configuration
        let lifecycle_xml = r#"<LifecycleConfiguration><Rule><ID>rule1</ID><Status>Enabled</Status><Expiration><Days>30</Days></Expiration></Rule></LifecycleConfiguration>"#;
        bm.lifecycle_config_xml = lifecycle_xml.as_bytes().to_vec();
        bm.lifecycle_config_updated_at = OffsetDateTime::now_utc();

        // Add versioning configuration
        let versioning_xml = r#"<VersioningConfiguration><Status>Enabled</Status></VersioningConfiguration>"#;
        bm.versioning_config_xml = versioning_xml.as_bytes().to_vec();
        bm.versioning_config_updated_at = OffsetDateTime::now_utc();

        // Add encryption configuration
        let encryption_xml = r#"<ServerSideEncryptionConfiguration><Rule><ApplyServerSideEncryptionByDefault><SSEAlgorithm>AES256</SSEAlgorithm></ApplyServerSideEncryptionByDefault></Rule></ServerSideEncryptionConfiguration>"#;
        bm.encryption_config_xml = encryption_xml.as_bytes().to_vec();
        bm.encryption_config_updated_at = OffsetDateTime::now_utc();

        // Add tagging configuration
        let tagging_xml = r#"<Tagging><TagSet><Tag><Key>Environment</Key><Value>Test</Value></Tag><Tag><Key>Owner</Key><Value>RustFS</Value></Tag></TagSet></Tagging>"#;
        bm.tagging_config_xml = tagging_xml.as_bytes().to_vec();
        bm.tagging_config_updated_at = OffsetDateTime::now_utc();

        // Add quota configuration
        let quota_json =
            r#"{"quota":1073741824,"quota_type":"Hard","created_at":"2024-01-01T00:00:00Z","updated_at":"2024-01-01T00:00:00Z"}"#; // 1GB quota
        bm.quota_config_json = quota_json.as_bytes().to_vec();
        bm.quota_config_updated_at = OffsetDateTime::now_utc();

        // Add object lock configuration
        let object_lock_xml = r#"<ObjectLockConfiguration><ObjectLockEnabled>Enabled</ObjectLockEnabled><Rule><DefaultRetention><Mode>GOVERNANCE</Mode><Days>7</Days></DefaultRetention></Rule></ObjectLockConfiguration>"#;
        bm.object_lock_config_xml = object_lock_xml.as_bytes().to_vec();
        bm.object_lock_config_updated_at = OffsetDateTime::now_utc();

        // Add notification configuration
        bm.notification_config_xml = NOTIFICATION_QUEUE_XML.to_vec();
        bm.notification_config_updated_at = OffsetDateTime::now_utc();

        // Add replication configuration
        let replication_xml = r#"<ReplicationConfiguration><Role>arn:aws:iam::123456789012:role/replication-role</Role><Rule><ID>rule1</ID><Status>Enabled</Status><Prefix>documents/</Prefix><Destination><Bucket>arn:aws:s3:::destination-bucket</Bucket></Destination></Rule></ReplicationConfiguration>"#;
        bm.replication_config_xml = replication_xml.as_bytes().to_vec();
        bm.replication_config_updated_at = OffsetDateTime::now_utc();

        // Add bucket targets configuration
        let bucket_targets_json = r#"[{"endpoint":"http://target1.example.com","credentials":{"accessKey":"key1","secretKey":"secret1"},"targetBucket":"target-bucket-1","region":"us-east-1"},{"endpoint":"http://target2.example.com","credentials":{"accessKey":"key2","secretKey":"secret2"},"targetBucket":"target-bucket-2","region":"us-west-2"}]"#;
        bm.bucket_targets_config_json = bucket_targets_json.as_bytes().to_vec();
        bm.bucket_targets_config_updated_at = OffsetDateTime::now_utc();

        // Add bucket targets meta configuration
        let bucket_targets_meta_json = r#"{"replicationId":"repl-123","syncMode":"async","bandwidth":"100MB"}"#;
        bm.bucket_targets_config_meta_json = bucket_targets_meta_json.as_bytes().to_vec();
        bm.bucket_targets_config_meta_updated_at = OffsetDateTime::now_utc();

        // Add public access block configuration
        let public_access_block_xml = r#"<PublicAccessBlockConfiguration><BlockPublicAcls>true</BlockPublicAcls><IgnorePublicAcls>true</IgnorePublicAcls><BlockPublicPolicy>true</BlockPublicPolicy><RestrictPublicBuckets>false</RestrictPublicBuckets></PublicAccessBlockConfiguration>"#;
        bm.public_access_block_config_xml = public_access_block_xml.as_bytes().to_vec();
        bm.public_access_block_config_updated_at = OffsetDateTime::now_utc();

        let bucket_acl = r#"{"owner":{"id":"rustfsadmin","display_name":"RustFS Tester"},"grants":[{"grantee":{"grantee_type":"CanonicalUser","id":"rustfsadmin","display_name":"RustFS Tester","uri":null,"email_address":null},"permission":"FULL_CONTROL"}]}"#;
        bm.bucket_acl_config_json = bucket_acl.as_bytes().to_vec();
        bm.bucket_acl_config_updated_at = OffsetDateTime::now_utc();

        let table_bucket_marker = r#"{"enabled":true}"#;
        bm.table_bucket_config_json = table_bucket_marker.as_bytes().to_vec();
        bm.table_bucket_config_updated_at = OffsetDateTime::now_utc();

        // Test serialization
        let buf = bm.marshal_msg().unwrap();
        assert!(!buf.is_empty(), "Serialized buffer should not be empty");

        // Test deserialization
        let mut deserialized_bm = BucketMetadata::unmarshal(&buf).unwrap();

        // Verify all fields are correctly serialized and deserialized
        assert_eq!(bm.name, deserialized_bm.name);
        assert_eq!(bm.created.unix_timestamp(), deserialized_bm.created.unix_timestamp());
        assert_eq!(bm.lock_enabled, deserialized_bm.lock_enabled);

        // Verify configuration data
        assert_eq!(bm.policy_config_json, deserialized_bm.policy_config_json);
        assert_eq!(bm.lifecycle_config_xml, deserialized_bm.lifecycle_config_xml);
        assert_eq!(bm.versioning_config_xml, deserialized_bm.versioning_config_xml);
        assert_eq!(bm.encryption_config_xml, deserialized_bm.encryption_config_xml);
        assert_eq!(bm.tagging_config_xml, deserialized_bm.tagging_config_xml);
        assert_eq!(bm.quota_config_json, deserialized_bm.quota_config_json);
        assert_eq!(bm.public_access_block_config_xml, deserialized_bm.public_access_block_config_xml);
        assert_eq!(bm.bucket_acl_config_json, deserialized_bm.bucket_acl_config_json);
        assert_eq!(bm.table_bucket_config_json, deserialized_bm.table_bucket_config_json);
        assert_eq!(bm.object_lock_config_xml, deserialized_bm.object_lock_config_xml);
        assert_eq!(bm.notification_config_xml, deserialized_bm.notification_config_xml);
        assert_eq!(bm.replication_config_xml, deserialized_bm.replication_config_xml);
        assert_eq!(bm.bucket_targets_config_json, deserialized_bm.bucket_targets_config_json);
        assert_eq!(bm.bucket_targets_config_meta_json, deserialized_bm.bucket_targets_config_meta_json);

        assert_notification_queue(&mut deserialized_bm);

        // Verify timestamps (comparing unix timestamps to avoid precision issues)
        assert_eq!(
            bm.policy_config_updated_at.unix_timestamp(),
            deserialized_bm.policy_config_updated_at.unix_timestamp()
        );
        assert_eq!(
            bm.lifecycle_config_updated_at.unix_timestamp(),
            deserialized_bm.lifecycle_config_updated_at.unix_timestamp()
        );
        assert_eq!(
            bm.versioning_config_updated_at.unix_timestamp(),
            deserialized_bm.versioning_config_updated_at.unix_timestamp()
        );
        assert_eq!(
            bm.encryption_config_updated_at.unix_timestamp(),
            deserialized_bm.encryption_config_updated_at.unix_timestamp()
        );
        assert_eq!(
            bm.tagging_config_updated_at.unix_timestamp(),
            deserialized_bm.tagging_config_updated_at.unix_timestamp()
        );
        assert_eq!(
            bm.quota_config_updated_at.unix_timestamp(),
            deserialized_bm.quota_config_updated_at.unix_timestamp()
        );
        assert_eq!(
            bm.object_lock_config_updated_at.unix_timestamp(),
            deserialized_bm.object_lock_config_updated_at.unix_timestamp()
        );
        assert_eq!(
            bm.notification_config_updated_at.unix_timestamp(),
            deserialized_bm.notification_config_updated_at.unix_timestamp()
        );
        assert_eq!(
            bm.replication_config_updated_at.unix_timestamp(),
            deserialized_bm.replication_config_updated_at.unix_timestamp()
        );
        assert_eq!(
            bm.bucket_targets_config_updated_at.unix_timestamp(),
            deserialized_bm.bucket_targets_config_updated_at.unix_timestamp()
        );
        assert_eq!(
            bm.bucket_targets_config_meta_updated_at.unix_timestamp(),
            deserialized_bm.bucket_targets_config_meta_updated_at.unix_timestamp()
        );
        assert_eq!(
            bm.table_bucket_config_updated_at.unix_timestamp(),
            deserialized_bm.table_bucket_config_updated_at.unix_timestamp()
        );
        assert!(deserialized_bm.table_bucket_enabled());

        // Test that the serialized data contains expected content
        let buf_str = String::from_utf8_lossy(&buf);
        assert!(buf_str.contains("test-bucket"), "Serialized data should contain bucket name");

        // Verify the buffer size is reasonable (should be larger due to all the config data)
        assert!(buf.len() > 1000, "Buffer should be substantial in size due to all configurations");

        println!("✅ Complete BucketMetadata serialization test passed");
        println!("   - Bucket name: {}", deserialized_bm.name);
        println!("   - Lock enabled: {}", deserialized_bm.lock_enabled);
        println!("   - Policy config size: {} bytes", deserialized_bm.policy_config_json.len());
        println!("   - Lifecycle config size: {} bytes", deserialized_bm.lifecycle_config_xml.len());
        println!("   - Serialized buffer size: {} bytes", buf.len());
    }

    #[test]
    fn table_bucket_marker_tracks_config_presence() {
        let mut bm = BucketMetadata::new("table-bucket");
        assert!(!bm.table_bucket_enabled());

        bm.update_config(BUCKET_TABLE_CONFIG, br#"{"enabled":true}"#.to_vec())
            .unwrap();
        assert!(bm.table_bucket_enabled());
        assert!(!bm.table_bucket_config_json.is_empty());

        bm.update_config(BUCKET_TABLE_CONFIG, Vec::new()).unwrap();
        assert!(!bm.table_bucket_enabled());
    }

    const ODM_JSON: &[u8] = br#"{"version":1,"enabled":true,"source":{"provider":"minio","endpoint":"https://legacy.example.com:9000","region":"auto","bucket":"legacy-bucket","credentials":{"access_key":"AK","secret_key":"SK"}}}"#;

    #[test]
    fn migration_revision_advances_on_same_value_clear_and_local_clock_rollback() {
        let mut metadata = BucketMetadata::new("migration-clock");
        let mut previous = OffsetDateTime::now_utc() + time::Duration::hours(1);
        metadata.on_demand_migration_config_updated_at = previous;
        for data in [ODM_JSON, ODM_JSON, &[], &[], ODM_JSON] {
            let revision = metadata
                .update_config(BUCKET_ON_DEMAND_MIGRATION_CONFIG, data.to_vec())
                .expect("write next migration revision");
            assert!(revision > previous);
            let decoded = BucketMetadata::unmarshal(&metadata.marshal_msg().expect("encode")).expect("reopen");
            assert_eq!(decoded.on_demand_migration_config_updated_at, revision);
            previous = revision;
        }
    }

    /// The metadata codec preserves application-owned bytes and timestamps.
    #[test]
    fn on_demand_migration_config_round_trips_and_tracks_updates() {
        let mut bm = BucketMetadata::new("odm-bucket");
        assert_eq!(bm.on_demand_migration_config(), None, "fresh metadata carries no config");
        bm.update_config(BUCKET_ON_DEMAND_MIGRATION_CONFIG, ODM_JSON.to_vec())
            .expect("opaque config is accepted");
        let stamped = bm.on_demand_migration_config_updated_at;
        assert_ne!(stamped, OffsetDateTime::UNIX_EPOCH);
        assert_eq!(bm.on_demand_migration_config(), Some((ODM_JSON, stamped)));
        let back = BucketMetadata::unmarshal(&bm.marshal_msg().unwrap()).unwrap();
        assert_eq!(back.on_demand_migration_config_json, bm.on_demand_migration_config_json);
        assert_eq!(back.on_demand_migration_config_updated_at.unix_timestamp(), stamped.unix_timestamp());
        bm.update_config(BUCKET_ON_DEMAND_MIGRATION_CONFIG, Vec::new()).unwrap();
        assert!(bm.on_demand_migration_config_json.is_empty());
        assert_eq!(bm.on_demand_migration_config(), None);
        assert!(bm.on_demand_migration_config_updated_at >= stamped);
        bm.update_config(BUCKET_ON_DEMAND_MIGRATION_CONFIG, b"not-json".to_vec())
            .unwrap();
        let back = BucketMetadata::unmarshal(&bm.marshal_msg().unwrap()).unwrap();
        assert_eq!(
            back.on_demand_migration_config_json, b"not-json",
            "metadata must not reinterpret application bytes"
        );
    }

    /// The engine binding is stored and returned as opaque bytes with its update time.
    #[test]
    fn engine_config_round_trips_and_tracks_updates() {
        const BINDING: &[u8] = br#"{"engine":"kv-cache","config_version":1,"config":{}}"#;
        let mut bm = BucketMetadata::new("engine-bucket");
        assert_eq!(bm.engine_config(), None, "fresh metadata uses the object engine");
        bm.update_config(BUCKET_ENGINE_CONFIG, BINDING.to_vec())
            .expect("opaque engine binding is accepted");
        let stamped = bm.engine_config_updated_at;
        assert_ne!(stamped, OffsetDateTime::UNIX_EPOCH);
        assert_eq!(bm.engine_config(), Some((BINDING, stamped)));
        let back = BucketMetadata::unmarshal(&bm.marshal_msg().unwrap()).unwrap();
        assert_eq!(back.engine_config_json, BINDING);
        assert_eq!(back.engine_config_updated_at.unix_timestamp(), stamped.unix_timestamp());
        assert_eq!(back.etag_config_json, bm.etag_config_json, "neighbouring entries survive the new keys");
        bm.update_config(BUCKET_ENGINE_CONFIG, Vec::new()).unwrap();
        assert_eq!(bm.engine_config(), None, "clearing the entry returns the bucket to the object engine");
    }

    /// A `.metadata.bin` written before the engine keys existed decodes with no binding.
    #[test]
    fn engine_config_absent_in_older_blob_defaults_to_object_engine() {
        let mut bm = BucketMetadata::new("engine-legacy");
        bm.update_config(BUCKET_ETAG_CONFIG, br#"{"algorithm":"xxh3"}"#.to_vec())
            .unwrap();
        let mut older = bm.clone();
        older.engine_config_json.clear();
        older.engine_config_updated_at = OffsetDateTime::UNIX_EPOCH;
        let back = BucketMetadata::unmarshal(&older.marshal_msg().unwrap()).unwrap();
        assert_eq!(back.engine_config(), None);
        assert_eq!(back.etag_config_json, bm.etag_config_json);
    }

    /// rustfs/backlog#2148: a `.metadata.bin` written before the on-demand
    /// migration keys existed decodes with an empty blob and an epoch
    /// timestamp that `default_timestamps` back-fills from `created`.
    #[test]
    fn on_demand_migration_config_absent_in_legacy_blob_defaults_to_created() {
        let blob = decode_hex(include_str!("../../tests/fixtures/minio/bucket_metadata.blob.hex"));
        let mut bm = BucketMetadata::unmarshal(&blob[4..]).expect("unmarshal MinIO bucket metadata");
        assert!(bm.on_demand_migration_config_json.is_empty());
        assert_eq!(bm.on_demand_migration_config_updated_at, OffsetDateTime::UNIX_EPOCH);
        assert_eq!(bm.on_demand_migration_config(), None);

        bm.default_timestamps();
        assert_ne!(bm.created, OffsetDateTime::UNIX_EPOCH, "fixture must carry a real creation time");
        assert_eq!(bm.on_demand_migration_config_updated_at, bm.created);

        // A metadata blob from this build with no config set stays
        // indistinguishable from the legacy one for these fields.
        let fresh = BucketMetadata::unmarshal(&BucketMetadata::new("fresh").marshal_msg().unwrap()).unwrap();
        assert!(fresh.on_demand_migration_config_json.is_empty());
        assert_eq!(fresh.on_demand_migration_config_updated_at, OffsetDateTime::UNIX_EPOCH);
    }

    /// rustfs/backlog#2148: a reader that predates the two on-demand
    /// migration keys takes `decode_from`'s unknown-field branch, which is
    /// `skip_msgp_value`. Walk the new-format blob with exactly that
    /// primitive and prove both keys are skipped without desynchronising the
    /// stream, so the fields that follow them still decode.
    #[test]
    fn old_decoder_skips_on_demand_migration_fields_without_desync() {
        let mut bm = BucketMetadata::new("odm-skip");
        bm.update_config(BUCKET_ON_DEMAND_MIGRATION_CONFIG, ODM_JSON.to_vec())
            .unwrap();
        bm.update_config(BUCKET_DURABILITY_CONFIG, br#"{"mode":"relaxed"}"#.to_vec())
            .unwrap();
        let buf = bm.marshal_msg().unwrap();

        let mut rd = std::io::Cursor::new(buf.as_slice());
        let fields = rmp::decode::read_map_len(&mut rd).unwrap();
        let mut skipped = Vec::new();
        let mut durability_json = Vec::new();
        for _ in 0..fields {
            let key_len = rmp::decode::read_str_len(&mut rd).unwrap();
            let mut key = vec![0u8; key_len as usize];
            rd.read_exact(&mut key).unwrap();
            let key = String::from_utf8(key).unwrap();
            match key.as_str() {
                // The field an old reader knows that is encoded *after* the
                // unknown JSON key and *before* the unknown timestamp key.
                "DurabilityConfigJSON" => durability_json = read_msgp_bin(&mut rd).unwrap(),
                other => {
                    if other.starts_with("OnDemandMigration") {
                        skipped.push(other.to_string());
                    }
                    skip_msgp_value(&mut rd).unwrap();
                }
            }
        }
        assert_eq!(skipped, ["OnDemandMigrationConfigJSON", "OnDemandMigrationConfigUpdatedAt"]);
        assert_eq!(durability_json, br#"{"mode":"relaxed"}"#);
        assert_eq!(rd.position() as usize, buf.len(), "old-style walk must consume the blob exactly");
    }

    #[test]
    fn bucket_write_mode_resets_advance_even_when_the_clock_moves_backwards() {
        let mut bm = BucketMetadata::new("write-mode-clock");
        let future = OffsetDateTime::now_utc() + time::Duration::days(1);
        bm.durability_config_updated_at = future;
        bm.etag_config_updated_at = future;
        for key in [BUCKET_DURABILITY_CONFIG, BUCKET_ETAG_CONFIG] {
            let reset = bm.update_config(key, Vec::new()).unwrap();
            assert!(reset > future);
            assert!(bm.update_config(key, Vec::new()).unwrap() > reset);
        }
    }

    /// HP-5b (rustfs/backlog#938): the durability override is a RustFS
    /// extension entry and must survive an encode/decode round trip.
    #[test]
    fn etag_config_round_trips_and_tracks_updates() {
        let mut bm = BucketMetadata::new("etag-bucket");
        assert!(bm.etag_config().is_none());
        bm.update_config(BUCKET_ETAG_CONFIG, br#"{"algorithm":"xxh3"}"#.to_vec())
            .expect("set etag config");
        assert_ne!(bm.etag_config_updated_at, OffsetDateTime::UNIX_EPOCH);
        assert!(bm.etag_config().expect("parsed").uses_xxh3());

        let back = BucketMetadata::unmarshal(&bm.marshal_msg().expect("marshal")).expect("unmarshal");
        assert_eq!(back.etag_config_json, bm.etag_config_json);
        assert_eq!(back.etag_config_updated_at.unix_timestamp(), bm.etag_config_updated_at.unix_timestamp());
        // The durability entry is independent of the ETag entry.
        assert!(back.durability_config_json.is_empty());

        bm.update_config(BUCKET_ETAG_CONFIG, Vec::new()).expect("clear etag config");
        assert!(bm.etag_config().is_none());

        bm.etag_config_json = b"not-json".to_vec();
        assert!(bm.etag_config().is_none(), "garbage must keep MD5 ETags");
    }

    #[test]
    fn durability_config_round_trips_and_tracks_updates() {
        let mut bm = BucketMetadata::new("durability-bucket");
        assert!(bm.durability_config().is_none(), "fresh metadata carries no override");

        bm.update_config(BUCKET_DURABILITY_CONFIG, br#"{"mode":"relaxed"}"#.to_vec())
            .unwrap();
        assert_ne!(bm.durability_config_updated_at, OffsetDateTime::UNIX_EPOCH);

        let buf = bm.marshal_msg().unwrap();
        let back = BucketMetadata::unmarshal(&buf).unwrap();
        assert_eq!(back.durability_config_json, bm.durability_config_json);
        assert_eq!(
            back.durability_config_updated_at.unix_timestamp(),
            bm.durability_config_updated_at.unix_timestamp()
        );
        assert_eq!(back.durability_config().and_then(|c| c.normalized_mode()).as_deref(), Some("relaxed"));

        // Clearing the entry removes the override.
        bm.update_config(BUCKET_DURABILITY_CONFIG, Vec::new()).unwrap();
        assert!(bm.durability_config().is_none());

        // Corrupted payloads must degrade to "no override", never to a tier.
        bm.durability_config_json = b"not-json".to_vec();
        assert!(bm.durability_config().is_none());
    }

    #[test]
    fn legacy_null_if_exists_loads_only_from_stored_bucket_metadata() {
        use crate::storage_api_contracts::bucket::ManagedBucketConfigMutation;

        let policy_json = br#"{"Version":"2012-10-17","Statement":[{"Effect":"Deny","Principal":"*","Action":"s3:GetObject","Resource":"arn:aws:s3:::example-bucket/*","Condition":{"NullIfExists":{"aws:UserAgent":"false"}}}]}"#.to_vec();
        let mut bm = BucketMetadata::new("example-bucket");
        bm.policy_config_json = policy_json.clone();
        bm.parse_policy_config().expect("reload persisted bucket policy");
        let policy = bm.policy_config.as_ref().unwrap();
        assert!(serde_json::to_string(policy).unwrap().contains("NullIfExists"));
        assert!(
            bm.managed_config_mutation_data(ManagedBucketConfigMutation::PutPolicy { policy_json })
                .is_err()
        );
    }

    /// After policy deletion (policy_config_json cleared), parse_policy_config sets policy_config to None.
    #[test]
    fn test_parse_policy_config_clears_cache_when_json_empty() {
        let policy_json = r#"{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Principal":"*","Action":"s3:GetObject","Resource":"arn:aws:s3:::b/*"}]}"#;
        let mut bm = BucketMetadata::new("b");
        bm.policy_config_json = policy_json.as_bytes().to_vec();
        bm.parse_policy_config().unwrap();
        assert!(bm.policy_config.is_some(), "policy_config should be set when JSON non-empty");

        bm.policy_config_json.clear();
        bm.parse_policy_config().unwrap();
        assert!(
            bm.policy_config.is_none(),
            "policy_config should be None after JSON cleared (e.g. policy deleted)"
        );
    }
}

#[cfg(test)]
mod bucket_identity_tests {
    use super::*;

    fn vector_identity() -> BucketHandle {
        BucketHandle::try_from_parts(
            BucketKind::Vector,
            AccountNamespaceId::empty(),
            "us-east-1".to_owned(),
            BucketPublicName::try_new("vectors".to_owned()).expect("valid name"),
            StorageBucketId::try_new("rustfs-v-012345678901234567890123456789012345678901234567".to_owned()).expect("valid ID"),
            BucketIncarnation::try_new(Uuid::new_v4()).expect("non-nil incarnation"),
        )
        .expect("valid identity")
    }

    fn committed_metadata(identity: &BucketHandle) -> BucketMetadata {
        let mut metadata = BucketMetadata::new(identity.storage_bucket_id().as_str());
        metadata.set_vector_identity(identity).expect("install identity");
        metadata.bucket_incarnation_sidecar = true;
        metadata.bucket_creation_committed = true;
        metadata.bucket_creation_commit_record_present = true;
        metadata.encryption_config_xml = b"<ServerSideEncryptionConfiguration><Rule><ApplyServerSideEncryptionByDefault><SSEAlgorithm>AES256</SSEAlgorithm></ApplyServerSideEncryptionByDefault></Rule></ServerSideEncryptionConfiguration>".to_vec();
        metadata.public_access_block_config_xml = b"<PublicAccessBlockConfiguration><BlockPublicAcls>true</BlockPublicAcls><IgnorePublicAcls>true</IgnorePublicAcls><BlockPublicPolicy>true</BlockPublicPolicy><RestrictPublicBuckets>true</RestrictPublicBuckets></PublicAccessBlockConfiguration>".to_vec();
        metadata
    }

    #[test]
    fn bucket_identity_msgpack_json_roundtrip() {
        let identity = vector_identity();
        let metadata = committed_metadata(&identity);
        metadata.validate_bucket_handle(&identity).expect("valid committed binding");
        let bytes = metadata.marshal_msg().expect("encode metadata");
        let mut decoded = BucketMetadata::unmarshal(&bytes).expect("decode metadata");
        assert_eq!(decoded.bucket_identity_config_json, metadata.bucket_identity_config_json);
        assert_eq!(decoded.bucket_incarnation_id, identity.incarnation().as_uuid());
        assert!(decoded.bucket_creation_committed);
        assert!(
            decoded.validate_bucket_handle(&identity).is_err(),
            "wire bytes do not prove the sidecar exists"
        );
        decoded.bucket_incarnation_sidecar = true;
        assert_eq!(
            decoded
                .bucket_handle(identity.account_namespace_id(), identity.region())
                .expect("validated handle"),
            identity
        );
    }

    #[test]
    fn bucket_identity_unencrypted_roundtrip_preserves_empty_configuration() {
        let identity = vector_identity();
        let mut metadata = committed_metadata(&identity);
        metadata.encryption_config_xml.clear();
        metadata
            .validate_bucket_handle(&identity)
            .expect("unencrypted committed identity");
        let bytes = metadata.marshal_msg().expect("encode unencrypted metadata");
        let mut decoded = BucketMetadata::unmarshal(&bytes).expect("decode unencrypted metadata");
        decoded.bucket_incarnation_sidecar = true;
        decoded
            .validate_bucket_handle(&identity)
            .expect("unencrypted decoded identity");
        assert!(decoded.encryption_config_xml.is_empty());
        assert!(decoded.sse_config.is_none());
        assert!(
            decoded
                .update_config(BUCKET_SSECONFIG, metadata.encryption_config_xml)
                .is_err()
        );
    }

    #[test]
    fn bucket_identity_legacy_general_and_table_remain_readable() {
        let mut metadata = BucketMetadata::new("legacy-bucket");
        assert_eq!(metadata.bucket_kind().expect("legacy general"), BucketKind::General);
        metadata.table_bucket_config_json = b"legacy-marker".to_vec();
        assert_eq!(metadata.bucket_kind().expect("legacy table"), BucketKind::Table);
        let decoded = BucketMetadata::unmarshal(&metadata.marshal_msg().expect("encode legacy")).expect("read legacy");
        assert_eq!(decoded.bucket_kind().expect("legacy table kind"), BucketKind::Table);
        assert!(decoded.bucket_identity_config_json.is_empty());
        let fresh = BucketMetadata::new_with_default_durability("new-bucket");
        assert_eq!(fresh.bucket_kind().expect("explicit general kind"), BucketKind::General);
        assert!(!fresh.bucket_identity_config_json.is_empty());
    }

    #[test]
    fn bucket_identity_rejects_corruption_and_conflicts() {
        let identity = vector_identity();
        let metadata = committed_metadata(&identity);
        for bytes in [
            b"".as_slice(),
            b"{}",
            b"not-json",
            br#"{"version":2,"kind":"vector"}"#,
            br#"{"version":1,"kind":"unknown"}"#,
            br#"{"version":1,"kind":"vector"}"#,
            br#"{"version":1,"kind":"general"}"#,
        ] {
            let mut invalid = metadata.clone();
            invalid.bucket_identity_config_json = bytes.to_vec();
            assert!(invalid.bucket_kind().is_err(), "invalid identity bytes must fail closed");
        }
        let mut invalid = metadata.clone();
        invalid.name = "different-bucket".into();
        assert!(invalid.bucket_kind().is_err());
        let mut invalid = metadata.clone();
        invalid.bucket_incarnation_id = Uuid::new_v4();
        assert!(invalid.validate_bucket_handle(&identity).is_err());
        let mut invalid = metadata.clone();
        invalid.bucket_creation_committed = false;
        assert!(invalid.validate_bucket_handle(&identity).is_err());
        let mut invalid = metadata.clone();
        invalid.bucket_incarnation_sidecar = false;
        assert!(invalid.validate_bucket_handle(&identity).is_err());
        let mut record: serde_json::Value = serde_json::from_slice(&metadata.bucket_identity_config_json).expect("identity JSON");
        record["binding"]["bucket_incarnation_id"] = serde_json::json!(Uuid::nil());
        invalid.bucket_identity_config_json = serde_json::to_vec(&record).expect("invalid binding JSON");
        invalid.bucket_incarnation_id = Uuid::nil();
        assert!(invalid.bucket_kind().is_err());
    }

    #[test]
    fn bucket_identity_rejects_duplicate_messagepack_fields() {
        let mut bytes = Vec::new();
        rmp::encode::write_map_len(&mut bytes, 2).expect("map header");
        for _ in 0..2 {
            write_bin_field(&mut bytes, "BucketIdentityConfigJSON", br#"{"version":1,"kind":"general"}"#)
                .expect("identity field");
        }
        assert!(BucketMetadata::unmarshal(&bytes).is_err());
    }

    #[test]
    fn bucket_identity_rejects_unsupported_managed_configuration() {
        let identity = vector_identity();
        let metadata = committed_metadata(&identity);
        let mut invalid = metadata.clone();
        invalid.on_demand_migration_config_json = b"{}".to_vec();
        assert!(invalid.validate_bucket_handle(&identity).is_err());
        let mut invalid = metadata.clone();
        invalid.public_access_block_config_xml.clear();
        assert!(invalid.validate_bucket_handle(&identity).is_err());
        let mut invalid = metadata;
        assert!(invalid.update_config(BUCKET_SSECONFIG, Vec::new()).is_err());
        assert!(invalid.update_config(BUCKET_TABLE_CONFIG, b"marker".to_vec()).is_err());
        for s3_only in [
            BUCKET_NOTIFICATION_CONFIG,
            BUCKET_CORS_CONFIG,
            BUCKET_LOGGING_CONFIG,
            BUCKET_WEBSITE_CONFIG,
            BUCKET_ACCELERATE_CONFIG,
            BUCKET_REQUEST_PAYMENT_CONFIG,
            BUCKET_ACL_CONFIG,
            BUCKET_DURABILITY_CONFIG,
            BUCKET_ETAG_CONFIG,
        ] {
            assert!(
                invalid.update_config(s3_only, Vec::new()).is_err(),
                "vector bucket must reject S3-only config {s3_only}"
            );
        }
        assert!(
            invalid
                .update_config(BUCKET_QUOTA_CONFIG_FILE, br#"{"quota":1048576,"type":"hard"}"#.to_vec())
                .is_ok(),
            "vector bucket must retain internal quota config mutability"
        );
    }

    #[test]
    fn legacy_general_rustfs_v_bucket_stays_general_while_canonical_ids_fail_closed() {
        let session_key = format!(".rustfs-table/{}/query-results/{}.session", Uuid::new_v4(), "a".repeat(64));
        for legacy in [
            "rustfs-v-prod",
            "rustfs-v-archive",
            "rustfs-v-UPPER0123456789012345678901234567",
        ] {
            assert!(!is_canonical_vector_storage_bucket_id(legacy));
            assert!(!is_vector_pagination_session(legacy, &session_key));
            let metadata = BucketMetadata::new(legacy);
            assert_eq!(metadata.bucket_kind().expect("legacy general bucket"), BucketKind::General);
        }
        for canonical in [
            "rustfs-v-0123456789abcdef0123456789abcdef",
            "rustfs-v-0123456789abcdef0123456789abcdef0123456789abcdef",
        ] {
            assert!(is_canonical_vector_storage_bucket_id(canonical));
            assert!(is_vector_pagination_session(canonical, &session_key));
            let metadata = BucketMetadata::new(canonical);
            assert!(metadata.bucket_kind().is_err(), "unconfigured canonical ID must fail closed");
        }
    }

    #[test]
    fn retiring_vector_bucket_metadata_fences_base_revision_legacy_importer_and_preserves_upgraded_handle() {
        let account = AccountNamespaceId::empty();
        let region = "us-east-1";
        let public_name = BucketPublicName::try_new("legacy-rolling-upgrade".to_owned()).expect("public name");
        let storage_id =
            StorageBucketId::try_new(format!("rustfs-v-{}", "a".repeat(48))).expect("48-hex legacy storage bucket ID");
        let incarnation = BucketIncarnation::try_new(Uuid::new_v4()).expect("incarnation");
        let identity =
            BucketHandle::try_from_parts(BucketKind::Vector, account, region.to_owned(), public_name, storage_id, incarnation)
                .expect("legacy vector bucket handle");

        let mut retiring = committed_metadata(&identity);
        retiring.bucket_retirement_committed = true;
        retiring.bucket_creation_committed = false;
        retiring.bucket_creation_commit_record_present = true;

        let wire_bytes = retiring.marshal_msg().expect("marshal retiring metadata");

        // 1. Upgraded binary round-trips `BucketRetirementCommitted = true`, distinguishes
        //    retiring metadata from an uncommitted creation intent, keeps handle validation
        //    readable for background GC/cleanup, and never triggers creation-commit migration.
        let mut upgraded = BucketMetadata::unmarshal(&wire_bytes).expect("unmarshal retiring metadata");
        upgraded.bucket_incarnation_sidecar = true;
        assert!(upgraded.is_retiring_vector_bucket().expect("retiring check"));
        assert!(!upgraded.is_uncommitted_vector_creation_intent().expect("intent check"));
        assert!(!upgraded.is_uncommitted_creation_intent());
        assert!(!upgraded.needs_bucket_creation_commit());
        upgraded
            .validate_bucket_handle(&identity)
            .expect("upgraded background GC/cleanup still validates retiring bucket handle");
        upgraded
            .validate_managed_bucket_delete_identity(&identity)
            .expect("upgraded cleanup validates retiring delete identity");

        // 2. Simulate an unmodified base-revision (`origin/main`) binary decoding the exact
        //    same `.metadata.bin` MessagePack payload: it skips unknown `BucketRetirementCommitted`,
        //    reads `BucketCreationCommitted = false`, and treats the record as an uncommitted
        //    creation intent so `import_legacy_vector_bucket` returns `Ok(())` without re-importing.
        let mut rd = std::io::Cursor::new(wire_bytes.as_slice());
        let mut fields = rmp::decode::read_map_len(&mut rd).expect("map len");
        let mut saw_creation_committed = None;
        let mut saw_retirement_committed = None;
        while fields > 0 {
            fields -= 1;
            let key_len = rmp::decode::read_str_len(&mut rd).expect("key len");
            let mut key_buf = vec![0u8; key_len as usize];
            std::io::Read::read_exact(&mut rd, &mut key_buf).expect("key bytes");
            let key = String::from_utf8(key_buf).expect("utf8 key");
            match key.as_str() {
                "BucketCreationCommitted" => {
                    saw_creation_committed = Some(read_msgp_bool(&mut rd).expect("bool"));
                }
                "BucketRetirementCommitted" => {
                    saw_retirement_committed = Some(read_msgp_bool(&mut rd).expect("bool"));
                }
                _ => skip_msgp_value(&mut rd).expect("skip field"),
            }
        }
        assert_eq!(
            saw_creation_committed,
            Some(false),
            "base-revision binary must observe BucketCreationCommitted=false on disk"
        );
        assert_eq!(saw_retirement_committed, Some(true));
    }
}
