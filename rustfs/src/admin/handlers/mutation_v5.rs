// Copyright 2026 RustFS Team
// SPDX-License-Identifier: Apache-2.0

//! Admin V5 mutation query types. Update and delete queries validate a supplied request ID
//! during decoding. Handlers still check their own field masks and ETags.

use serde::Deserialize;

/// Handlers validate the UUID separately to preserve the order of body and permission checks.
#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub(super) struct RequestIdQuery {
    pub(super) request_id: Option<String>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub(super) struct UpdateQuery {
    pub(super) update_mask: String,
    #[serde(default, deserialize_with = "present_request_id")]
    pub(super) request_id: Option<String>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub(super) struct DeleteQuery {
    pub(super) etag: String,
    #[serde(default, deserialize_with = "present_request_id")]
    pub(super) request_id: Option<String>,
}

pub(super) fn present_request_id<'de, D: serde::Deserializer<'de>>(decoder: D) -> Result<Option<String>, D::Error> {
    let value = String::deserialize(decoder)?;
    if super::upload_v5::canonical_id(&value).is_none() {
        return Err(serde::de::Error::custom("requestId must be a canonical UUIDv4"));
    }
    Ok(Some(value))
}
