// Copyright 2026 RustFS Team
// SPDX-License-Identifier: Apache-2.0

use super::*;
use crate::vector::protocol::ErrorCode;

#[test]
fn engine_row_locator_session_preserves_rfsvpg01_on_disk_and_digest_layout() {
    let state = SessionState {
        binding: SessionBinding {
            resource: [1; 32],
            principal: [2; 32],
            request: [3; 32],
        },
        snapshot_version: 42,
        snapshot_digest: [4; 32],
        issued_at: 1000,
        expires_at: 1900,
        results: SessionResults::Query {
            matches: (0..101)
                .map(|index| StoredMatch {
                    key: format!("key-{index}"),
                    locator: EngineRowLocator::from_raw(index),
                    bm25_bits: Default::default(),
                    fused_bits: None,
                    distance_bits: Some((index as f64).to_bits()),
                })
                .collect(),
        },
    };
    assert_eq!(
        hex_simd::encode_to_string(digest_session_state(&state).unwrap(), hex_simd::AsciiCase::Lower),
        "848336776012c4e114c3eb6152c726c7730807842737fcaa0ffb738597855fc7"
    );
    assert_eq!(digest_session_state(&state).unwrap(), digest(&state).unwrap());

    let session = PaginationSession::new(state).unwrap();
    let encoded = session.encode().unwrap();
    assert_eq!(&encoded[..8], SESSION_MAGIC);
    let json: serde_json::Value = serde_json::from_slice(&encoded[40..]).unwrap();
    assert_eq!(json["results"]["operation"], "Query");
    assert_eq!(
        json["results"]["matches"][1],
        serde_json::json!({"key": "key-1", "row_id": 1, "distance_bits": 1.0_f64.to_bits()})
    );

    let token = ParsedToken::parse(&session.token(100).unwrap()).unwrap();
    let decoded = PaginationSession::decode(&encoded, &session.id()).unwrap();
    assert_eq!(decoded.verify(&token, &session.state.binding, 1100).unwrap(), 100);
}

#[test]
fn catalog_query_results_retention_and_invalid_token_error_contract_hold() {
    const {
        assert!(
            crate::table_catalog::VECTOR_QUERY_RESULTS_RETENTION_SECONDS
                > SESSION_TTL_SECONDS + 2 * SESSION_CLOCK_ALLOWANCE_SECONDS
        );
    }
    let retention = std::hint::black_box(crate::table_catalog::VECTOR_QUERY_RESULTS_RETENTION_SECONDS);
    assert!(retention > SESSION_TTL_SECONDS + 2 * SESSION_CLOCK_ALLOWANCE_SECONDS);
    let error = PaginationError::invalid_token();
    assert_eq!(error.code(), ErrorCode::Validation);
}
