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

//! Fuzzing for internode FlatBuffers (`models.fbs`), Heal-Control MessagePack envelopes,
//! Scoped Dirty Usage / Usage Watch validators, and `node_service` Protobuf canonical/redacted codecs.

use arbitrary::Unstructured;
use flatbuffers::FlatBufferBuilder;
use prost::Message;
use rustfs_protos::heal_control::{
    Envelope, Outcome, RequestMetadata, ResultEnvelope, decode_envelope, decode_result, encode_envelope, encode_result,
};
use rustfs_protos::models::{PingBody, PingBodyArgs};
use rustfs_protos::proto_gen::node_service::{
    DeleteVersionRequest, DeleteVersionsRequest, MakeBucketRequest, RecoverMultipartSourceRequest,
    RecoverMultipartSourceResponse, RenameDataBatchRequest, RenameDataRequest, RenameDataResponse,
    ScannerScopedDirtyUsageAckRequest, ScannerScopedDirtyUsageAckResponse, ScannerUsageWatchRequest, ScannerUsageWatchResponse,
    UpdateMetadataRequest, WriteAllRequest, WriteMetadataRequest,
};
use rustfs_protos::scoped_dirty_usage::{
    canonical_scoped_dirty_usage_request, canonical_scoped_dirty_usage_response, validate_scoped_dirty_usage_request,
};
use rustfs_protos::usage_watch::{canonical_usage_watch_request, canonical_usage_watch_response, validate_usage_watch_response};
use rustfs_protos::{
    CanonicalMutationBody, canonical_delete_version_request_body, canonical_delete_versions_request_body,
    canonical_recover_multipart_source_request_body, canonical_rename_data_batch_request_body,
    canonical_rename_data_request_body, canonical_update_metadata_request_body, canonical_write_all_request_body,
    canonical_write_metadata_request_body, decode_remote_version_state_capability, encode_remote_version_state_capability,
    heal_control_capability_probe, heal_control_coordinator_epoch, is_cross_pool_fence_capability_probe,
    is_heal_control_capability_probe, is_remote_version_state_capability_probe, remote_version_state_capability_probe,
};

const MAX_WIRE_BYTES: usize = 32 * 1024;

pub fn fuzz_internode_protos(data: &[u8]) {
    if let [lo, hi, elapsed, ..] = data {
        rustfs_ecstore::fuzz_exports::fuzz_rpc_replay_clock(u16::from_le_bytes([*lo, *hi]), *elapsed);
    }

    let capped = if data.len() > MAX_WIRE_BYTES {
        &data[..MAX_WIRE_BYTES]
    } else {
        data
    };

    // 1. FlatBuffers (`models.fbs` PingBody) zero-copy verification + field access + round-trip.
    if let Ok(ping) = flatbuffers::root::<PingBody<'_>>(capped)
        && let Some(payload) = ping.payload()
    {
        assert!(payload.len() <= capped.len());
    }
    let sample_slice = &capped[..capped.len().min(512)];
    let mut fbb = FlatBufferBuilder::with_capacity(sample_slice.len() + 64);
    let vec_off = fbb.create_vector(sample_slice);
    let root_off = PingBody::create(&mut fbb, &PingBodyArgs { payload: Some(vec_off) });
    fbb.finish(root_off, None);
    let fb_bytes = fbb.finished_data();
    let verified = flatbuffers::root::<PingBody<'_>>(fb_bytes).expect("built PingBody FlatBuffer must verify");
    assert_eq!(verified.payload().expect("payload").bytes(), sample_slice);

    // 2. Bounded Heal-Control MessagePack codecs (`BoundedBytesVisitor` anti-OOM & trailing-byte checks).
    if let Ok(env) = decode_envelope(capped) {
        let _ = env.validate_execution(1_750_000_000_000, 1);
        if let Ok(reencoded) = encode_envelope(&env) {
            let redecoded = decode_envelope(&reencoded).expect("re-encoded heal envelope must decode");
            assert_eq!(redecoded, env);
        }
        let _ = env.into_execution();
    }
    if let Ok(res_env) = decode_result(capped)
        && let Ok(reencoded) = encode_result(&res_env)
    {
        let _ = decode_result(&reencoded).expect("re-encoded heal result envelope must decode");
    }

    // 3. Scoped Dirty Usage & Usage Watch Protobuf decoding + domain validators.
    if let Ok(req) = ScannerScopedDirtyUsageAckRequest::decode(capped) {
        let is_valid = validate_scoped_dirty_usage_request(&req).is_ok();
        let canon = canonical_scoped_dirty_usage_request(&req);
        assert_eq!(is_valid, canon.is_ok());
        if let Ok(body) = canon {
            let resp = ScannerScopedDirtyUsageAckResponse::decode(capped).unwrap_or_default();
            let _ = canonical_scoped_dirty_usage_response(&body, &resp);
        }
    }
    if let Ok(watch_req) = ScannerUsageWatchRequest::decode(capped)
        && let Ok(req_canon) = canonical_usage_watch_request(&watch_req)
    {
        let watch_resp = ScannerUsageWatchResponse::decode(capped).unwrap_or_default();
        let _ = validate_usage_watch_response(&watch_req, &watch_resp);
        let _ = canonical_usage_watch_response(&req_canon, &watch_resp);
    }

    // 4. `node_service` Protobuf decoders, canonical mutation bodies, and secret-redacting Debug impls.
    if let Ok(req) = RenameDataRequest::decode(capped) {
        let _ = canonical_rename_data_request_body(&req);
    }
    if let Ok(req) = RenameDataBatchRequest::decode(capped) {
        // Exercises internal debug_assert_eq! pre-computed capacity check.
        let _ = canonical_rename_data_batch_request_body(&req);
    }
    if let Ok(req) = DeleteVersionRequest::decode(capped) {
        let _ = canonical_delete_version_request_body(&req);
    }
    if let Ok(req) = DeleteVersionsRequest::decode(capped) {
        let _ = canonical_delete_versions_request_body(&req);
    }
    if let Ok(req) = WriteMetadataRequest::decode(capped) {
        let _ = canonical_write_metadata_request_body(&req);
    }
    if let Ok(req) = UpdateMetadataRequest::decode(capped) {
        let _ = canonical_update_metadata_request_body(&req);
    }
    if let Ok(req) = WriteAllRequest::decode(capped) {
        let _ = canonical_write_all_request_body(&req);
    }
    if let Ok(req) = MakeBucketRequest::decode(capped) {
        let _ = req.canonical_body();
    }

    // Verify custom redacted Debug implementations never leak raw secret bytes.
    let canary = b"CANARY_INTERNODE_METADATA_SECRET_8821";
    let mut recover_req = RecoverMultipartSourceRequest::decode(capped).unwrap_or_default();
    recover_req.operation = canary.to_vec().into();
    let _ = canonical_recover_multipart_source_request_body(&recover_req);
    assert!(
        !format!("{recover_req:?}").contains("CANARY_INTERNODE_METADATA_SECRET_8821"),
        "RecoverMultipartSourceRequest Debug leaked operation bytes"
    );

    let mut recover_resp = RecoverMultipartSourceResponse::decode(capped).unwrap_or_default();
    recover_resp.result = canary.to_vec().into();
    assert!(
        !format!("{recover_resp:?}").contains("CANARY_INTERNODE_METADATA_SECRET_8821"),
        "RecoverMultipartSourceResponse Debug leaked result bytes"
    );

    let mut rename_resp = RenameDataResponse::decode(capped).unwrap_or_default();
    rename_resp.rename_data_resp_bin = canary.to_vec().into();
    assert!(
        !format!("{rename_resp:?}").contains("CANARY_INTERNODE_METADATA_SECRET_8821"),
        "RenameDataResponse Debug leaked rename_data_resp_bin"
    );

    // 5. Capability probes & structured heal-control round-trips.
    let _ = is_heal_control_capability_probe(capped);
    let _ = is_remote_version_state_capability_probe(capped);
    let _ = is_cross_pool_fence_capability_probe(capped);
    let _ = decode_remote_version_state_capability(capped);

    let mut u = Unstructured::new(capped);
    let epoch_bytes: [u8; 16] = u.arbitrary().unwrap_or([0x42; 16]);
    let hc_probe = heal_control_capability_probe(&epoch_bytes);
    assert!(is_heal_control_capability_probe(&hc_probe));
    let rvs_probe = remote_version_state_capability_probe(&epoch_bytes);
    assert!(is_remote_version_state_capability_probe(&rvs_probe));

    let member = u.arbitrary::<String>().unwrap_or_else(|_| "http://node1:9000".to_string());
    let member = crate::clamp_utf8(&member, 128);
    let _ = heal_control_coordinator_epoch(member);
    if !member.is_empty()
        && let Ok(cap_bytes) = encode_remote_version_state_capability(member, &epoch_bytes)
    {
        let (decoded_member, decoded_epoch) = decode_remote_version_state_capability(&cap_bytes).expect("capability round-trip");
        assert_eq!(decoded_member, member);
        assert_eq!(decoded_epoch, &epoch_bytes);
    }

    let req_id = non_empty_id(&mut u, "req-1");
    let heal_path = non_empty_id(&mut u, "bucket/prefix");
    let client_token = non_empty_id(&mut u, "tok-1");
    let coord_epoch: u64 = u.int_in_range(1..=10_000).unwrap_or(1);
    let meta = RequestMetadata::new(epoch_bytes, 1_750_000_000_000, 1_750_000_060_000, coord_epoch);
    if let Ok(q_env) = Envelope::query(req_id.clone(), meta, heal_path, client_token, u.arbitrary().ok()) {
        let bytes = encode_envelope(&q_env).expect("encode query envelope");
        let parsed = decode_envelope(&bytes).expect("decode query envelope");
        assert_eq!(parsed, q_env);
        assert!(parsed.validate_execution(1_750_000_010_000, coord_epoch).is_ok());
        assert!(parsed.validate_execution(1_750_000_010_000, coord_epoch + 1).is_err());
    }
    let ch_outcome = Outcome::Channel {
        success: true,
        data: Some(b"ok".to_vec()),
        error: None,
    };
    if let Ok(r_env) = ResultEnvelope::new(req_id.clone(), coord_epoch, ch_outcome) {
        let bytes = encode_result(&r_env).expect("encode result envelope");
        let parsed = decode_result(&bytes).expect("decode result envelope");
        assert!(parsed.clone().into_outcome(&req_id, coord_epoch).is_ok());
        assert!(parsed.into_outcome(&req_id, coord_epoch + 1).is_err());
    }
}

fn non_empty_id(u: &mut Unstructured<'_>, fallback: &str) -> String {
    match u.arbitrary::<String>() {
        Ok(s) => {
            let trimmed = crate::clamp_utf8(s.trim(), 64);
            if trimmed.is_empty() || trimmed.chars().any(char::is_control) {
                fallback.to_string()
            } else {
                trimmed.to_string()
            }
        }
        Err(_) => fallback.to_string(),
    }
}
