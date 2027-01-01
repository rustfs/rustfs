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

use uuid::{Uuid, Variant, Version};

pub(super) const MAX_VALIDITY_SECONDS: i64 = 30 * 24 * 60 * 60;
const MAX_FUTURE_SKEW_SECONDS: i64 = 300;

pub(super) fn valid_artifact_window(produced: i64, expires: i64, now: i64) -> bool {
    produced <= now.saturating_add(MAX_FUTURE_SKEW_SECONDS)
        && expires > now
        && expires
            .checked_sub(produced)
            .is_some_and(|seconds| (1..=MAX_VALIDITY_SECONDS).contains(&seconds))
}

// Keep the producer's error type and report consent failures before artifact expiry.
macro_rules! validate_artifact_consent {
    ($request:ident, $now:ident, $error:ident) => {{
        let consent = &$request.consent;
        if !consent.confirmed || consent.policy_revision == 0 {
            Err($error::ConsentRequired)
        } else if consent.expires_at_unix <= $now || $request.expires_at_unix > consent.expires_at_unix {
            Err($error::ConsentExpired)
        } else if !$crate::diagnostics::validation::valid_artifact_window(
            $request.produced_at_unix,
            $request.expires_at_unix,
            $now,
        ) {
            Err($error::Expired)
        } else {
            Ok(())
        }
    }};
}

pub(super) use validate_artifact_consent;

pub(super) fn uuid7(value: &str) -> bool {
    Uuid::parse_str(value).is_ok_and(|uuid| {
        uuid.get_version() == Some(Version::SortRand) && uuid.get_variant() == Variant::RFC4122 && uuid.to_string() == value
    })
}

pub(super) fn resource_names_match(organization_name: &str, cluster_name: &str, device_name: &str) -> bool {
    let Some(organization_uid) = organization_name.strip_prefix("organizations/") else {
        return false;
    };
    if !uuid7(organization_uid) {
        return false;
    }
    let cluster_prefix = format!("{organization_name}/clusters/");
    let Some(cluster_uid) = cluster_name.strip_prefix(&cluster_prefix) else {
        return false;
    };
    if !uuid7(cluster_uid) {
        return false;
    }
    let device_prefix = format!("{cluster_name}/clusterDevices/");
    device_name.strip_prefix(&device_prefix).is_some_and(uuid7)
}

pub(super) fn lower_hex(value: &str, length: usize) -> bool {
    value.len() == length
        && value
            .bytes()
            .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte))
}

pub(super) fn version(value: &str) -> bool {
    if value.is_empty()
        || value.len() > 64
        || !value
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'.' | b'-'))
    {
        return false;
    }
    let (core, suffix) = value
        .split_once('-')
        .map_or((value, None), |(core, suffix)| (core, Some(suffix)));
    if suffix.is_some_and(str::is_empty) {
        return false;
    }
    let mut parts = core.split('.');
    parts.clone().count() == 3 && parts.all(|part| !part.is_empty() && part.bytes().all(|byte| byte.is_ascii_digit()))
}

pub(super) fn build_feature(value: &str) -> bool {
    value.len() <= 64
        && value.as_bytes().first().is_some_and(u8::is_ascii_lowercase)
        && value
            .bytes()
            .all(|byte| byte.is_ascii_lowercase() || byte.is_ascii_digit() || matches!(byte, b'_' | b'-'))
}
