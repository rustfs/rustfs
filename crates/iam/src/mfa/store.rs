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

//! Persistence for MFA records.
//!
//! Records live in the same object store and under the same at-rest encryption
//! as IAM identities, one object per identity:
//!
//! ```text
//! .rustfs.sys/config/mfa/<access-key>/totp.json
//! ```
//!
//! # Why `config/mfa/` and not `config/iam/mfa/`
//!
//! The IAM cache loader walks the whole of `config/iam/` on startup and buckets
//! every key it finds by its first path segment. A new prefix under there would
//! be swept into that walk for no benefit, so MFA records sit in a sibling
//! prefix. They still go through the IAM at-rest crypto, which is the part worth
//! sharing.
//!
//! # Concurrency
//!
//! Every mutation is a read-modify-write, and two of them racing would lose an
//! update — including, in the worst case, a replay high-water mark or a spent
//! recovery code. Rather than holding a distributed lock across the round trip,
//! writes carry the ETag they read as an `If-Match` precondition and retry when
//! the store reports a conflict. That is the same optimistic scheme the IAM
//! lazy-rewrite path already uses, and it degrades to a retry rather than to a
//! held lock that a crashed node would have to time out.
//!
//! # No caching
//!
//! Records are read from the store on every verification. A cache would need
//! cluster-wide invalidation to keep the replay mark and the lockout counter
//! honest, and getting that wrong reopens exactly the holes this module exists
//! to close. Verifications are rare enough that the read is not worth
//! optimising.

use super::record::MfaRecord;
use crate::error::{Error, Result, is_err_config_not_found};
use crate::storage_api::object_store::{HTTPPreconditions, read_config_limited_preserve_empty_with_metadata_opts};
use crate::store::object::{ObjectStore, decrypt_iam_blob, decrypt_mfa_summary_blob, encrypt_iam_blob, references};
use crate::{
    IAM_CONFIG_ROOT_PREFIX, IamStorageError, IamStore, delete_iam_config, keyring, read_iam_config_with_metadata,
    save_iam_config_with_opts,
};
use std::sync::Arc;
use time::OffsetDateTime;
use tracing::warn;

type IamObjectOptions = <IamStore as crate::storage_api::object_store::ObjectOperations>::ObjectOptions;

/// Attempts before a contended write gives up.
///
/// A conflict means another request for the *same identity* wrote first, which
/// is rare; more than a few in a row means something is wrong rather than busy.
const MAX_WRITE_ATTEMPTS: usize = 5;

/// Path of the record for `access_key`.
pub(crate) fn record_path(access_key: &str) -> String {
    format!("{IAM_CONFIG_ROOT_PREFIX}/mfa/{access_key}/totp.json")
}

/// Whether the server can protect a TOTP secret at rest.
///
/// Enrollment is refused when this is false. A TOTP secret is credential-
/// equivalent — anyone holding it can mint valid codes forever — so writing one
/// in plaintext would let the second factor be lifted straight off a disk,
/// leaving the user with a false sense of protection. IAM identities tolerate a
/// missing master key for backward compatibility with existing deployments;
/// a new feature has no such history to honour.
pub fn at_rest_protection_available() -> bool {
    keyring::encrypt_key().is_some()
}

/// Operator-facing explanation for a refused enrollment.
pub const ENROLLMENT_UNAVAILABLE_REASON: &str =
    "two-factor authentication requires RUSTFS_IAM_MASTER_KEY to be configured so the shared secret can be encrypted at rest";

/// A record plus the ETag it was read at, for a subsequent conditional write.
#[derive(Debug)]
pub struct LoadedRecord {
    pub record: MfaRecord,
    /// `None` when the record does not exist yet.
    etag: Option<String>,
}

impl LoadedRecord {
    /// Whether this identity has ever had a record written.
    pub const fn is_new(&self) -> bool {
        self.etag.is_none()
    }
}

fn decode_record(plain: &[u8], invalid: impl FnOnce(serde_json::Error) -> Error) -> Result<MfaRecord> {
    let record: MfaRecord = serde_json::from_slice(plain).map_err(invalid)?;
    record.validate_version().map_err(|err| Error::other(err.to_string()))?;
    Ok(record)
}

// A TOTP enrollment and its fixed recovery-code batch fit in a few KiB.
// Bound the entire stored object, including the encryption envelope.
const MAX_ADMIN_MFA_RECORD_BYTES: usize = 64 * 1024;

/// Physical record version for conditional administrative reset. An absent
/// record and a pending enrollment both report disabled, but are distinct.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum EnrollmentRevision {
    Absent,
    Stored([u8; 16]),
}

/// A read-only administrative projection, without any factor or recovery data.
#[derive(Debug, Default, PartialEq, Eq)]
pub struct AdminEnrollment {
    pub enabled: bool,
    pub activated_at: Option<OffsetDateTime>,
}

/// The authenticated account's own summary. Recovery codes and their hashes
/// never leave the IAM record.
#[derive(Debug, Default, PartialEq, Eq)]
pub struct AccountEnrollment {
    pub enabled: bool,
    pub activated_at: Option<OffsetDateTime>,
    pub last_verified_at: Option<OffsetDateTime>,
    pub recovery_codes_remaining: u32,
}

pub(crate) async fn blocks_user_deletion(api: Arc<IamStore>, access_key: &str) -> Result<bool> {
    Ok(read_enrollment(api, access_key)
        .await?
        .is_some_and(|record| record.is_enabled() || record.has_pending_enrollment(OffsetDateTime::now_utc())))
}

/// Read enrollment from the supplied server's store without lazy writes or repairs.
///
/// # Errors
/// Fails for invalid identity segments, unreadable records and identity mismatches.
/// Only a missing object is equivalent to an identity that never enrolled.
pub async fn admin_enrollment(api: Arc<IamStore>, access_key: &str) -> Result<AdminEnrollment> {
    Ok(admin_enrollment_with_revision(api, access_key).await?.0)
}

/// Project a record and its physical revision from the same read. A legacy
/// object without a usable generation is readable but not editable.
///
/// # Errors
/// Returns the same errors as [`admin_enrollment`].
pub async fn admin_enrollment_with_revision(
    api: Arc<IamStore>,
    access_key: &str,
) -> Result<(AdminEnrollment, Option<EnrollmentRevision>)> {
    let (record, revision) = read_enrollment_with_opts(api, access_key, &IamObjectOptions::default()).await?;
    let enrollment = record
        .map(|record| AdminEnrollment {
            enabled: record.is_enabled(),
            activated_at: record.activated_at,
        })
        .unwrap_or_default();
    Ok((enrollment, revision))
}

/// Read a self-service summary for the authenticated account. Use
/// [`admin_enrollment`] when inspecting another identity.
///
/// # Errors
/// Returns an error on unreadable or invalid records, including existing
/// zero-byte objects. Only an absent record yields the default summary.
pub async fn account_enrollment(api: Arc<IamStore>, access_key: &str) -> Result<AccountEnrollment> {
    let Some(record) = read_enrollment(api, access_key).await? else {
        return Ok(AccountEnrollment::default());
    };
    Ok(AccountEnrollment {
        enabled: record.is_enabled(),
        activated_at: record.activated_at,
        last_verified_at: record.last_verified_at,
        recovery_codes_remaining: record.recovery_codes_remaining(),
    })
}

async fn read_enrollment(api: Arc<IamStore>, access_key: &str) -> Result<Option<MfaRecord>> {
    Ok(read_enrollment_with_opts(api, access_key, &IamObjectOptions::default())
        .await?
        .0)
}

pub(crate) async fn read_enrollment_with_opts(
    api: Arc<IamStore>,
    access_key: &str,
    opts: &IamObjectOptions,
) -> Result<(Option<MfaRecord>, Option<EnrollmentRevision>)> {
    if matches!(access_key, "" | "." | "..")
        || access_key.trim() != access_key
        || access_key.contains(['/', '\\'])
        || access_key.chars().any(char::is_control)
    {
        return Err(Error::InvalidArgument);
    }
    let mut opts = opts.clone();
    opts.suppress_read_repair = true;
    let (data, info) = match read_config_limited_preserve_empty_with_metadata_opts(
        api,
        &record_path(access_key),
        &opts,
        MAX_ADMIN_MFA_RECORD_BYTES,
    )
    .await
    {
        Ok((data, info)) if !data.is_empty() => (data, info),
        Ok(_) => return Err(Error::other("empty MFA record")),
        Err(IamStorageError::ConfigNotFound) => return Ok((None, Some(EnrollmentRevision::Absent))),
        Err(err) => return Err(err.into()),
    };
    let plain = decrypt_mfa_summary_blob(&data)?;
    let record = decode_record(&plain, |_| Error::other("invalid MFA record"))?;
    if record.access_key != access_key
        || (!record.is_enabled()
            && (record.activated_at.is_some() || !record.recovery_codes.is_empty() || record.last_used_step.is_some()))
        || record.pending_secret_b32.is_some() != record.pending_expires_at.is_some()
        || record
            .secret_b32
            .iter()
            .chain(&record.pending_secret_b32)
            .any(|value| super::TotpSecret::from_base32(value).is_err())
    {
        return Err(Error::other("inconsistent MFA record"));
    }
    let revision = info
        .data_dir
        .filter(|id| !id.is_nil())
        .map(|id| EnrollmentRevision::Stored(id.into_bytes()));
    Ok((Some(record), revision))
}

/// Load the record for `access_key`, or a fresh one if none exists.
///
/// An absent record is not an error: it is the state every identity starts in.
pub async fn load(api: Arc<IamStore>, access_key: &str, now: OffsetDateTime) -> Result<LoadedRecord> {
    let path = record_path(access_key);

    match read_iam_config_with_metadata(api, &path, &IamObjectOptions::default()).await {
        Ok((data, info)) => {
            let plain = decrypt_iam_blob(&data)?;
            let record = decode_record(&plain, |err| {
                // A record that cannot be parsed must not silently become "no
                // second factor": that would turn corruption into a bypass.
                warn!(
                    path = %path,
                    error = %err,
                    "MFA record is unreadable; refusing to treat it as absent"
                );
                Error::other(format!("the stored MFA record for this identity is unreadable: {err}"))
            })?;

            Ok(LoadedRecord { record, etag: info.etag })
        }
        Err(err) if is_err_config_not_found(&err.clone().into()) => Ok(LoadedRecord {
            record: MfaRecord::new(access_key, now),
            etag: None,
        }),
        Err(err) => Err(err.into()),
    }
}

/// Read-only view of whether `access_key` has an active second factor.
///
/// Returns `false` for an identity with no record, and propagates a read
/// failure rather than defaulting: the login path calls this to decide whether
/// to demand a second factor, and a store outage must not be an automatic
/// bypass.
pub async fn is_enabled(api: Arc<IamStore>, access_key: &str, now: OffsetDateTime) -> Result<bool> {
    Ok(load(api, access_key, now).await?.record.is_enabled())
}

/// Apply `mutate` to the identity's record and persist the result.
///
/// Retries on a lost race, re-reading so the mutation always applies to current
/// state. `mutate` may therefore run more than once and must not have side
/// effects of its own.
///
/// Generic over the closure's error so a caller can return its own typed
/// failure — a rejected code, say — without encoding it into a string and
/// decoding it on the way out. Storage failures arrive through `From<Error>`.
///
/// A rejection is not a rollback: a failed verification increments
/// `failed_attempts` and may engage `locked_until`, and that rate-limiting
/// state must persist even when the caller receives an `Err`. Any mutation
/// that changes the record is therefore written through the compare-and-set
/// loop before returning `outcome`; an `Err` that leaves the record untouched
/// (such as not enrolled or already locked) returns immediately without writing.
pub async fn update<T, E, F>(api: Arc<IamStore>, access_key: &str, now: OffsetDateTime, mutate: F) -> std::result::Result<T, E>
where
    F: FnMut(&mut MfaRecord) -> std::result::Result<T, E>,
    E: From<Error>,
{
    update_inner(api, access_key, now, None, mutate).await
}

pub(super) async fn update_for_owner<T, E, F>(
    api: Arc<IamStore>,
    access_key: &str,
    now: OffsetDateTime,
    owner: Option<[u8; 16]>,
    mutate: F,
) -> std::result::Result<T, E>
where
    F: FnMut(&mut MfaRecord) -> std::result::Result<T, E>,
    E: From<Error>,
{
    // The request layer requires a revision for shared IAM principals.
    // Other authentication sources do not own a regular IAM record.
    let owner = if let Some(expected) = owner.filter(|_| references::distributed(&api)) {
        let edit = ObjectStore::new(api.clone()).lock_user(access_key).await.map_err(E::from)?;
        let (identity, revision) = edit.current(access_key).await.map_err(E::from)?;
        if revision != expected || !identity.credentials.is_valid() {
            return Err(E::from(Error::UserRevisionMismatch));
        }
        Some(edit)
    } else {
        None
    };
    update_inner(api, access_key, now, owner.as_ref(), mutate).await
}

async fn update_inner<T, E, F>(
    api: Arc<IamStore>,
    access_key: &str,
    now: OffsetDateTime,
    owner: Option<&crate::store::object::user_edit::UserEdit>,
    mut mutate: F,
) -> std::result::Result<T, E>
where
    F: FnMut(&mut MfaRecord) -> std::result::Result<T, E>,
    E: From<Error>,
{
    let path = record_path(access_key);

    for attempt in 1..=MAX_WRITE_ATTEMPTS {
        let loaded = load(api.clone(), access_key, now).await.map_err(E::from)?;
        let mut record = loaded.record;
        let before = record.clone();
        let outcome = mutate(&mut record);
        if outcome.is_err() && record == before {
            return outcome;
        }

        let plain = serde_json::to_vec(&record).map_err(|err| E::from(Error::other(err.to_string())))?;
        let encrypted = encrypt_iam_blob(&plain).map_err(E::from)?;

        let mut opts = IamObjectOptions {
            max_parity: true,
            ..Default::default()
        };
        if let Some(owner) = owner {
            owner.fence(&mut opts).map_err(E::from)?;
        }
        // A new record must not overwrite one another request created between
        // our read and our write, so an absent ETag becomes `If-None-Match: *`
        // rather than an unconditional put.
        opts.http_preconditions = Some(match loaded.etag {
            Some(etag) => HTTPPreconditions {
                if_match: Some(etag),
                ..Default::default()
            },
            None => HTTPPreconditions {
                if_none_match: Some("*".to_string()),
                ..Default::default()
            },
        });

        match save_iam_config_with_opts(api.clone(), &path, encrypted, &opts).await {
            Ok(()) => return outcome,
            Err(IamStorageError::PreconditionFailed) => {
                warn!(
                    path = %path,
                    attempt,
                    "MFA record write lost a race; retrying against current state"
                );
            }
            Err(err) => return Err(E::from(err.into())),
        }
    }

    Err(E::from(Error::other(
        "the MFA record for this identity is being modified concurrently; retry the request",
    )))
}

/// Remove the record entirely.
///
/// Used by the administrative reset, where leaving a disabled-but-present
/// record would only preserve a stale lockout counter.
pub async fn delete(api: Arc<IamStore>, access_key: &str) -> Result<()> {
    let path = record_path(access_key);
    match delete_iam_config(api, &path).await {
        Ok(()) => Ok(()),
        // Already absent is the desired end state.
        Err(err) if is_err_config_not_found(&err.clone().into()) => Ok(()),
        Err(err) => Err(err.into()),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    #[serial_test::serial]
    async fn admin_enrollment_distinguishes_missing_empty_invalid_and_oversized_records() {
        let temp = tempfile::tempdir().expect("MFA fixture directory");
        let env = Box::pin(
            rustfs_test_utils::TestECStoreEnv::builder()
                .base_dir(temp.path())
                .init_bucket_metadata(false)
                .build(),
        )
        .await;
        let api = env.ecstore;
        let id = "mfa-fixture";
        let path = record_path(id);
        assert_eq!(admin_enrollment(api.clone(), id).await.unwrap(), AdminEnrollment::default());
        assert!(!blocks_user_deletion(api.clone(), id).await.unwrap());
        assert_eq!(account_enrollment(api.clone(), id).await.unwrap(), AccountEnrollment::default());
        let now = OffsetDateTime::UNIX_EPOCH;
        let mut record = MfaRecord::new(id, now);
        record.secret_b32 = Some(crate::mfa::TotpSecret::generate().to_base32());
        record.activated_at = Some(now);
        record.last_verified_at = Some(now + time::Duration::seconds(60));
        record.recovery_codes = crate::mfa::recovery::generate().stored;
        record.recovery_codes[0].used_at = record.last_verified_at;
        let mut pending = MfaRecord::new(id, now);
        for (when, blocked) in [(now, false), (OffsetDateTime::now_utc(), true)] {
            pending.begin_enrollment(&crate::mfa::TotpSecret::generate(), when);
            crate::save_iam_config(api.clone(), &path, serde_json::to_vec(&pending).unwrap())
                .await
                .unwrap();
            assert_eq!(blocks_user_deletion(api.clone(), id).await.unwrap(), blocked);
        }
        let mut data = serde_json::to_vec(&record).unwrap();
        crate::save_iam_config(api.clone(), &path, data.clone()).await.unwrap();
        assert!(blocks_user_deletion(api.clone(), id).await.unwrap());
        assert_eq!(
            admin_enrollment(api.clone(), id).await.unwrap(),
            AdminEnrollment {
                enabled: true,
                activated_at: Some(now)
            }
        );
        assert_eq!(
            account_enrollment(api.clone(), id).await.unwrap(),
            AccountEnrollment {
                enabled: true,
                activated_at: Some(now),
                last_verified_at: record.last_verified_at,
                recovery_codes_remaining: u32::try_from(record.recovery_codes.len() - 1).unwrap(),
            }
        );

        data.resize(MAX_ADMIN_MFA_RECORD_BYTES + 1, b' ');
        let other = serde_json::to_vec(&MfaRecord::new("different-user", now)).unwrap();
        let mut unsupported = MfaRecord::new(id, now);
        unsupported.version += 1;
        let unsupported = serde_json::to_vec(&unsupported).unwrap();
        record.secret_b32 = Some("!".into());
        let invalid_secret = serde_json::to_vec(&record).unwrap();
        record.secret_b32 = None;
        let missing_secret = serde_json::to_vec(&record).unwrap();
        record.activated_at = None;
        let orphan_codes = serde_json::to_vec(&record).unwrap();
        record.disable();
        record.pending_secret_b32 = Some("!".into());
        record.pending_expires_at = Some(now);
        let invalid_pending = serde_json::to_vec(&record).unwrap();
        for bad in [
            data,
            other,
            unsupported,
            invalid_secret,
            missing_secret,
            orphan_codes,
            invalid_pending,
            b"{".to_vec(),
            Vec::new(),
        ] {
            crate::save_iam_config(api.clone(), &path, bad).await.unwrap();
            assert!(admin_enrollment(api.clone(), id).await.is_err());
            assert!(account_enrollment(api.clone(), id).await.is_err());
        }
        assert!(load(api, id, now).await.unwrap().is_new());
    }

    #[tokio::test]
    #[serial_test::serial]
    async fn account_enrollment_accepts_legacy_optional_fields_and_disabled_records() {
        let temp = tempfile::tempdir().expect("MFA fixture directory");
        let env = Box::pin(
            rustfs_test_utils::TestECStoreEnv::builder()
                .base_dir(temp.path())
                .init_bucket_metadata(false)
                .build(),
        )
        .await;
        let api = env.ecstore;
        let id = "legacy-mfa";
        let now = OffsetDateTime::UNIX_EPOCH;
        let mut record = MfaRecord::new(id, now);
        record.secret_b32 = Some(crate::mfa::TotpSecret::generate().to_base32());
        let mut legacy = serde_json::to_value(&record).unwrap();
        let fields = legacy.as_object_mut().unwrap();
        fields.remove("recovery_codes");
        fields.remove("failed_attempts");
        crate::save_iam_config(api.clone(), &record_path(id), serde_json::to_vec(&legacy).unwrap())
            .await
            .unwrap();
        assert_eq!(
            account_enrollment(api.clone(), id).await.unwrap(),
            AccountEnrollment {
                enabled: true,
                ..Default::default()
            }
        );

        record.last_verified_at = Some(now);
        record.disable();
        record.begin_enrollment(&crate::mfa::TotpSecret::generate(), now);
        crate::save_iam_config(api.clone(), &record_path(id), serde_json::to_vec(&record).unwrap())
            .await
            .unwrap();
        assert_eq!(
            account_enrollment(api.clone(), id).await.unwrap(),
            AccountEnrollment {
                last_verified_at: Some(now),
                ..Default::default()
            }
        );
        for invalid in ["", ".", "..", "other/user", "other\\user", "leading ", "bad\nkey"] {
            assert!(matches!(account_enrollment(api.clone(), invalid).await, Err(Error::InvalidArgument)));
        }
    }

    #[test]
    fn record_paths_sit_beside_the_iam_tree_not_inside_it() {
        // Inside `config/iam/` the IAM cache loader would sweep these into its
        // startup walk; this pins them out of it.
        let path = record_path("sinan");

        assert_eq!(path, "config/mfa/sinan/totp.json");
        assert!(!path.starts_with("config/iam/"));
    }

    #[test]
    fn record_paths_are_scoped_per_identity() {
        assert_ne!(record_path("sinan"), record_path("someone-else"));
        assert!(record_path("sinan").contains("/sinan/"));
    }

    #[test]
    fn the_unavailable_reason_names_the_variable_an_operator_must_set() {
        // The message is the whole remediation path for a blocked enrollment.
        assert!(ENROLLMENT_UNAVAILABLE_REASON.contains("RUSTFS_IAM_MASTER_KEY"));
    }

    #[test]
    fn a_loaded_record_reports_whether_it_is_new() {
        let now = OffsetDateTime::from_unix_timestamp(1_700_000_000).expect("valid timestamp");

        let fresh = LoadedRecord {
            record: MfaRecord::new("sinan", now),
            etag: None,
        };
        assert!(fresh.is_new());

        let existing = LoadedRecord {
            record: MfaRecord::new("sinan", now),
            etag: Some("etag".to_string()),
        };
        assert!(!existing.is_new());
    }
}
