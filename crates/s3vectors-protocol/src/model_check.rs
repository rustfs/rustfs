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

//! Offline AWS S3 Vectors (`2025-07-15`) botocore protocol model verifier and diff reporter.
//!
//! Verifies the pinned upstream `botocore` `service-2.json`, `paginators-1.json`, and
//! `paginators-1.sdk-extras.json` artifacts (including SHA-256 integrity digests) against
//! RustFS's modeled operations, HTTP/URI/query bindings, recursive input/output shape trees,
//! required fields, types, enums, min/max/pattern constraints, exception catalogs, pagination
//! contracts, IAM action registrations, and explicitly scoped baseline differences.

mod baseline;
pub mod canonical;
mod probes;

use canonical::{CanonicalServiceModel, diff_canonical_models};
use serde_json::Value;
use sha2::{Digest, Sha256};
use std::collections::BTreeSet;
use std::fmt;

/// Pinned upstream `boto/botocore` commit containing `botocore/data/s3vectors/2025-07-15/`.
pub const PINNED_BOTOCORE_COMMIT: &str = "d35cf0069c50e5234db964ba441221409cfa79f9";

/// AWS S3 Vectors service API version.
pub const PINNED_API_VERSION: &str = "2025-07-15";

/// Expected SHA-256 digest (lowercase hex) of `service-2.json` at [`PINNED_BOTOCORE_COMMIT`].
pub const PINNED_SERVICE_MODEL_SHA256: &str = "5e8b6fce5eefeb6073a2251db79d0362b8ff49f22a6fe96d4d2d48095e5b083e";

/// Expected SHA-256 digest (lowercase hex) of `paginators-1.json` at [`PINNED_BOTOCORE_COMMIT`].
pub const PINNED_PAGINATORS_SHA256: &str = "47663274604de42e4b2b04eb04b39a12619b6e537a5ca1754f82ec2efb9c1f52";

/// Expected SHA-256 digest (lowercase hex) of `paginators-1.sdk-extras.json` at [`PINNED_BOTOCORE_COMMIT`].
pub const PINNED_PAGINATORS_EXTRAS_SHA256: &str = "eb22111e9221148699c84b95fa2dbd97c8bb2c6c15bd9edcba6401b22785a842";

/// Operations present in `botocore` `2025-07-15` that are explicitly deferred in RustFS (`#3557`).
pub const DEFERRED_OPERATIONS: [&str; 2] = ["GetVectorBucketLogging", "PutVectorBucketLogging"];

const BUNDLED_SERVICE_JSON: &[u8] = include_bytes!("../testdata/botocore/2025-07-15/service-2.json");
const BUNDLED_PAGINATORS_JSON: &[u8] = include_bytes!("../testdata/botocore/2025-07-15/paginators-1.json");
const BUNDLED_PAGINATORS_EXTRAS_JSON: &[u8] = include_bytes!("../testdata/botocore/2025-07-15/paginators-1.sdk-extras.json");
const BUNDLED_SHA256SUMS: &str = include_str!("../testdata/botocore/2025-07-15/SHA256SUMS");

#[derive(Debug, thiserror::Error)]
pub enum ModelCheckError {
    #[error("SHA-256 mismatch for {artifact}: expected {expected}, actual {actual}")]
    ChecksumMismatch {
        artifact: String,
        expected: String,
        actual: String,
    },
    #[error("malformed SHA256SUMS manifest: {0}")]
    InvalidManifest(String),
    #[error("failed to parse {artifact} JSON: {source}")]
    InvalidJson {
        artifact: &'static str,
        #[source]
        source: serde_json::Error,
    },
    #[error("invalid botocore model structure: {0}")]
    InvalidModel(String),
}

/// A self-contained `botocore` S3 Vectors model bundle (`service-2.json` + paginator definitions).
#[derive(Debug, Clone)]
pub struct ModelBundle {
    pub commit: String,
    pub service: Value,
    pub paginators: Value,
    pub paginators_extras: Option<Value>,
}

impl ModelBundle {
    /// Load and verify the offline pinned `botocore` bundle embedded in `rustfs-s3vectors-protocol`,
    /// checking every artifact against [`PINNED_SERVICE_MODEL_SHA256`], [`PINNED_PAGINATORS_SHA256`],
    /// [`PINNED_PAGINATORS_EXTRAS_SHA256`], and `SHA256SUMS`.
    pub fn bundled() -> Result<Self, ModelCheckError> {
        Self::from_verified_bytes(
            BUNDLED_SERVICE_JSON,
            BUNDLED_PAGINATORS_JSON,
            Some(BUNDLED_PAGINATORS_EXTRAS_JSON),
            BUNDLED_SHA256SUMS,
        )
    }

    /// Construct a bundle from raw artifact bytes and verify all SHA-256 digests against a
    /// `SHA256SUMS` manifest as well as the pinned commit metadata.
    pub fn from_verified_bytes(
        service_bytes: &[u8],
        paginators_bytes: &[u8],
        paginators_extras_bytes: Option<&[u8]>,
        sha256sums_manifest: &str,
    ) -> Result<Self, ModelCheckError> {
        let manifest = parse_sha256sums(sha256sums_manifest)?;
        if manifest.commit != PINNED_BOTOCORE_COMMIT {
            return Err(ModelCheckError::InvalidManifest(format!(
                "expected pinned commit {PINNED_BOTOCORE_COMMIT}, found {}",
                manifest.commit
            )));
        }
        verify_digest("service-2.json", service_bytes, PINNED_SERVICE_MODEL_SHA256, &manifest)?;
        verify_digest("paginators-1.json", paginators_bytes, PINNED_PAGINATORS_SHA256, &manifest)?;
        if let Some(extras_bytes) = paginators_extras_bytes {
            verify_digest("paginators-1.sdk-extras.json", extras_bytes, PINNED_PAGINATORS_EXTRAS_SHA256, &manifest)?;
        }

        let service: Value = serde_json::from_slice(service_bytes).map_err(|source| ModelCheckError::InvalidJson {
            artifact: "service-2.json",
            source,
        })?;
        let paginators: Value = serde_json::from_slice(paginators_bytes).map_err(|source| ModelCheckError::InvalidJson {
            artifact: "paginators-1.json",
            source,
        })?;
        let paginators_extras = match paginators_extras_bytes {
            Some(bytes) => Some(serde_json::from_slice(bytes).map_err(|source| ModelCheckError::InvalidJson {
                artifact: "paginators-1.sdk-extras.json",
                source,
            })?),
            None => None,
        };
        Ok(Self {
            commit: manifest.commit,
            service,
            paginators,
            paginators_extras,
        })
    }

    /// Construct an unverified/mutated bundle in memory (e.g. for candidate model upgrades or
    /// mutation testing).
    pub fn from_values(commit: impl Into<String>, service: Value, paginators: Value, paginators_extras: Option<Value>) -> Self {
        Self {
            commit: commit.into(),
            service,
            paginators,
            paginators_extras,
        }
    }

    /// Normalize this bundle into a canonical, recursively expanded protocol AST.
    pub fn canonicalize(&self) -> Result<CanonicalServiceModel, ModelCheckError> {
        CanonicalServiceModel::from_botocore(&self.service, &self.paginators, self.paginators_extras.as_ref())
    }
}

/// Structured protocol drift record reporting `(operation, field_path, old_definition, new_definition)`.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
pub struct ModelDiff {
    pub operation: String,
    pub field_path: String,
    pub old_definition: String,
    pub new_definition: String,
}

impl ModelDiff {
    pub fn new(
        operation: impl Into<String>,
        field_path: impl Into<String>,
        old_definition: impl Into<String>,
        new_definition: impl Into<String>,
    ) -> Self {
        Self {
            operation: operation.into(),
            field_path: field_path.into(),
            old_definition: old_definition.into(),
            new_definition: new_definition.into(),
        }
    }
}

impl fmt::Display for ModelDiff {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            formatter,
            "[{}] {}: old={} -> new={}",
            self.operation, self.field_path, self.old_definition, self.new_definition
        )
    }
}

/// Classification of intentional, narrowly scoped baseline differences between AWS `botocore`
/// `2025-07-15` and RustFS (`rustfs/backlog#3557`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub enum ScopedDifferenceKind {
    /// Access-logging operation explicitly deferred in `#3557`.
    DeferredLoggingOperation,
    /// `ENHANCED`-only index mode; explicit `CLASSIC` returns `400 ValidationException`.
    EnhancedOnlyIndexMode,
    /// Public ARN format `arn:aws:s3vectors:<region>::bucket/<bucket>[/index/<index>]` (empty account, no internal physical ID).
    PublicArnFormat,
    /// Omitting `encryptionConfiguration` leaves a bucket unencrypted and causes indexes to inherit bucket encryption.
    DefaultUnencryptedAndInheritance,
    /// Server-side semantic or bound validation stricter than the unconstrained client JSON shape.
    ServerValidationRefinement,
}

/// Explicit per-`(operation, field_path)` declaration of an intentional RustFS protocol difference.
///
/// Scoped differences never suppress canonical AST diffs on `service-2.json` or `paginators-1.json`
/// (neither on sibling fields nor on the upstream botocore definition of the target field itself);
/// instead, they document the exact behavioral delta and are actively verified via live runtime probes.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ScopedDifference {
    pub operation: &'static str,
    pub field_path: &'static str,
    pub kind: ScopedDifferenceKind,
    pub botocore_definition: &'static str,
    pub rustfs_definition: &'static str,
}

/// Set of registered `s3vectors:<Operation>` IAM action strings supplied to the model verifier.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct IamActionSet {
    actions: BTreeSet<String>,
}

impl IamActionSet {
    /// Collect the IAM action strings served by [`crate::gateway::serves`] across modeled and
    /// deferred operations.
    pub fn from_gateway() -> Self {
        let mut actions = BTreeSet::new();
        for op in super::Operation::ALL {
            let candidate = format!("s3vectors:{}", op.name());
            if super::gateway::serves(&candidate) {
                actions.insert(candidate);
            }
        }
        for deferred in DEFERRED_OPERATIONS {
            let candidate = format!("s3vectors:{deferred}");
            if super::gateway::serves(&candidate) {
                actions.insert(candidate);
            }
        }
        Self { actions }
    }

    /// Construct from an explicit iterator of IAM action names (e.g. from `rustfs_policy` +
    /// `rustfs::vector::access_core` or a mutated set in tests).
    pub fn from_actions<I, S>(iter: I) -> Self
    where
        I: IntoIterator<Item = S>,
        S: Into<String>,
    {
        Self {
            actions: iter.into_iter().map(Into::into).collect(),
        }
    }

    pub fn contains(&self, action: &str) -> bool {
        self.actions.contains(action)
    }

    pub fn actions(&self) -> &BTreeSet<String> {
        &self.actions
    }

    pub fn without_action(&self, action: &str) -> Self {
        let mut actions = self.actions.clone();
        actions.remove(action);
        Self { actions }
    }

    pub fn with_action(&self, action: impl Into<String>) -> Self {
        let mut actions = self.actions.clone();
        actions.insert(action.into());
        Self { actions }
    }
}

/// Complete verification report produced by [`verify_protocol_model`].
#[derive(Debug, Clone)]
pub struct ModelCheckReport {
    pub commit: String,
    pub active_operations: Vec<String>,
    pub deferred_operations: Vec<String>,
    pub paginated_operations: Vec<String>,
    pub scoped_differences: Vec<ScopedDifference>,
    pub diffs: Vec<ModelDiff>,
}

impl ModelCheckReport {
    pub fn is_clean(&self) -> bool {
        self.diffs.is_empty()
    }

    pub fn format_diffs(&self) -> String {
        self.diffs.iter().map(ToString::to_string).collect::<Vec<_>>().join("\n")
    }
}

/// Compute exact `(operation, field_path, old_definition, new_definition)` diffs between two
/// `botocore` model bundles.
pub fn diff_botocore_models(old_bundle: &ModelBundle, new_bundle: &ModelBundle) -> Result<Vec<ModelDiff>, ModelCheckError> {
    let old_canonical = old_bundle.canonicalize()?;
    let new_canonical = new_bundle.canonicalize()?;
    Ok(diff_canonical_models(&old_canonical, &new_canonical))
}

/// Verify a `botocore` model bundle against RustFS's independent protocol baseline specification,
/// live `Route`/`Request`/`Response`/`ErrorCode`/`gateway` probes, pagination rules, scoped
/// differences, and registered IAM actions.
pub fn verify_protocol_model(bundle: &ModelBundle, iam_actions: &IamActionSet) -> Result<ModelCheckReport, ModelCheckError> {
    let candidate = bundle.canonicalize()?;
    let baseline = baseline::rustfs_baseline_model();
    let mut diffs = diff_canonical_models(&baseline, &candidate);
    probes::run_all_probes(&candidate, iam_actions, &mut diffs);
    diffs.sort();
    diffs.dedup();

    let active_operations = super::Operation::ALL.iter().map(|op| op.name().to_owned()).collect();
    let deferred_operations = DEFERRED_OPERATIONS.iter().map(|name| (*name).to_owned()).collect();
    let paginated_operations = candidate.paginators.keys().cloned().collect();

    Ok(ModelCheckReport {
        commit: bundle.commit.clone(),
        active_operations,
        deferred_operations,
        paginated_operations,
        scoped_differences: probes::scoped_differences().to_vec(),
        diffs,
    })
}

/// Expose the declared scoped baseline differences for inspection and cross-crate tests.
pub fn declared_scoped_differences() -> &'static [ScopedDifference] {
    probes::scoped_differences()
}

/// Compute lowercase hex SHA-256 of raw artifact bytes.
pub fn sha256_hex(bytes: &[u8]) -> String {
    hex_simd::encode_to_string(Sha256::digest(bytes), hex_simd::AsciiCase::Lower)
}

struct ParsedManifest {
    commit: String,
    entries: std::collections::BTreeMap<String, String>,
}

fn parse_sha256sums(manifest: &str) -> Result<ParsedManifest, ModelCheckError> {
    let mut commit = None;
    let mut entries = std::collections::BTreeMap::new();
    for raw_line in manifest.lines() {
        let line = raw_line.trim();
        if line.is_empty() {
            continue;
        }
        if let Some(comment) = line.strip_prefix('#') {
            if let Some(value) = comment.trim().strip_prefix("botocore commit:") {
                commit = Some(value.trim().to_owned());
            }
            continue;
        }
        let mut parts = line.split_whitespace();
        let Some(digest) = parts.next() else {
            return Err(ModelCheckError::InvalidManifest(format!("missing digest in line: {line}")));
        };
        let Some(name) = parts.next() else {
            return Err(ModelCheckError::InvalidManifest(format!("missing filename in line: {line}")));
        };
        if parts.next().is_some() || digest.len() != 64 || !digest.bytes().all(|b| b.is_ascii_hexdigit()) {
            return Err(ModelCheckError::InvalidManifest(format!("invalid checksum entry: {line}")));
        }
        let clean_name = name.strip_prefix('*').unwrap_or(name);
        if entries.insert(clean_name.to_owned(), digest.to_ascii_lowercase()).is_some() {
            return Err(ModelCheckError::InvalidManifest(format!("duplicate entry for {clean_name}")));
        }
    }
    let commit = commit.ok_or_else(|| ModelCheckError::InvalidManifest("missing `# botocore commit:` header".into()))?;
    Ok(ParsedManifest { commit, entries })
}

fn verify_digest(artifact: &str, bytes: &[u8], pinned_expected: &str, manifest: &ParsedManifest) -> Result<(), ModelCheckError> {
    let manifest_digest = manifest
        .entries
        .get(artifact)
        .ok_or_else(|| ModelCheckError::InvalidManifest(format!("missing SHA256SUMS entry for {artifact}")))?;
    if manifest_digest != pinned_expected {
        return Err(ModelCheckError::ChecksumMismatch {
            artifact: format!("{artifact} (SHA256SUMS vs pinned constant)"),
            expected: pinned_expected.to_owned(),
            actual: manifest_digest.clone(),
        });
    }
    let actual = sha256_hex(bytes);
    if actual != pinned_expected {
        return Err(ModelCheckError::ChecksumMismatch {
            artifact: artifact.to_owned(),
            expected: pinned_expected.to_owned(),
            actual,
        });
    }
    Ok(())
}

#[cfg(test)]
#[path = "model_check_tests.rs"]
mod tests;
