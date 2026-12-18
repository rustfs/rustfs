// Copyright 2026 RustFS Team
// SPDX-License-Identifier: Apache-2.0

use super::*;

fn session() -> PaginationSession<u64> {
    PaginationSession::new(SessionState {
        binding: SessionBinding {
            resource: [1; 32],
            principal: [2; 32],
            request: [3; 32],
        },
        snapshot_version: 42,
        snapshot_digest: [4; 32],
        issued_at: 1000,
        expires_at: 1900,
        results: SessionResults::List,
    })
    .unwrap()
}

#[test]
fn persisted_session_verifies_on_another_instance_and_keeps_original_expiry() {
    let first = session();
    let token = ParsedToken::parse(&first.token(123).unwrap()).unwrap();
    let second = PaginationSession::<u64>::decode(&first.encode().unwrap(), &first.id()).unwrap();
    assert_eq!(second.verify(&token, &first.state.binding, 1200).unwrap(), 123);
    let next = ParsedToken::parse(&second.token(456).unwrap()).unwrap();
    assert_eq!(next.claims.expires_at, 1900);
    assert_eq!(first.verify(&next, &first.state.binding, 1899).unwrap(), 456);
    assert!(first.verify(&next, &first.state.binding, 1900).is_err());
    assert!(first.verify(&next, &first.state.binding, 939).is_err());
}

#[test]
fn edited_claims_cannot_be_signed_with_the_public_session_identifier() {
    let session = session();
    let original = ParsedToken::parse(&session.token(100).unwrap()).unwrap();
    let mut claims = original.claims;
    claims.expires_at += 3600;
    let payload = serde_json::to_vec(&claims).unwrap();
    let mut mac = <HmacSha256 as KeyInit>::new_from_slice(session.id().as_bytes()).unwrap();
    mac.update(TOKEN_DOMAIN);
    mac.update(&payload);
    let forged = format!(
        "{}.{}",
        URL_SAFE_NO_PAD.encode_to_string(payload),
        URL_SAFE_NO_PAD.encode_to_string(mac.finalize().into_bytes())
    );
    assert!(
        session
            .verify(&ParsedToken::parse(&forged).unwrap(), &session.state.binding, 1100)
            .is_err()
    );
}

#[test]
fn session_and_all_identity_bindings_are_required() {
    let first = session();
    let token = ParsedToken::parse(&first.token(1).unwrap()).unwrap();
    let second = session();
    assert_ne!(first.id(), second.id());
    assert!(second.verify(&token, &first.state.binding, 1000).is_err());
    for field in 0..3 {
        let mut binding = first.state.binding.clone();
        match field {
            0 => binding.resource[0] ^= 1,
            1 => binding.principal[0] ^= 1,
            _ => binding.request[0] ^= 1,
        }
        assert!(first.verify(&token, &binding, 1000).is_err());
    }
    assert!(PaginationSession::<u64>::decode(&first.encode().unwrap(), &second.id()).is_err());
}

#[test]
fn malformed_tokens_and_session_records_are_rejected_without_exposing_secret() {
    let session = session();
    assert!(ParsedToken::parse(&"x".repeat(4097)).is_err());
    assert!(ParsedToken::parse("../../dataset.abc").is_err());
    let mut record = session.encode().unwrap();
    record[0] ^= 1;
    assert!(PaginationSession::<u64>::decode(&record, &session.id()).is_err());
    let token = session.token(100).unwrap();
    assert!(!token.contains(&URL_SAFE_NO_PAD.encode_to_string(session.session_signing_key.as_ref())));
    assert!(token.len() <= 2048);
}

#[test]
fn changed_result_state_cannot_reuse_an_existing_token() {
    let first = session();
    let token = ParsedToken::parse(&first.token(100).unwrap()).unwrap();
    let mut second = PaginationSession::<u64>::decode(&first.encode().unwrap(), &first.id()).unwrap();
    second.state.results = SessionResults::Query {
        matches: (0..101)
            .map(|index| StoredMatch {
                key: format!("key-{index}"),
                locator: index,
                bm25_bits: Default::default(),
                fused_bits: None,
                distance_bits: Some((index as f64).to_bits()),
            })
            .collect(),
    };
    assert!(second.verify(&token, &first.state.binding, 1100).is_err());
}

#[test]
fn stored_query_distances_preserve_every_bit() {
    let mut state = session().state;
    let distance = 2.0_f64.sqrt();
    state.results = SessionResults::Query {
        matches: (0..101)
            .map(|index| StoredMatch {
                key: format!("key-{index}"),
                locator: index,
                bm25_bits: Default::default(),
                fused_bits: None,
                distance_bits: Some(distance.to_bits()),
            })
            .collect(),
    };
    let first = PaginationSession::new(state).unwrap();
    let second = PaginationSession::<u64>::decode(&first.encode().unwrap(), &first.id()).unwrap();
    let SessionResults::Query { matches } = &second.state.results else {
        panic!("ranked results");
    };
    assert!(matches.iter().all(|row| row.distance_bits == Some(distance.to_bits())));
    let token = ParsedToken::parse(&first.token(100).unwrap()).unwrap();
    assert_eq!(second.verify(&token, &first.state.binding, 1100).unwrap(), 100);
}

#[test]
fn token_and_session_decoders_reject_duplicates_and_tolerate_additive_rolling_upgrade_fields() {
    let mut base = session();
    base.state.results = SessionResults::Query {
        matches: (0..101)
            .map(|index| StoredMatch {
                key: format!("key-{index}"),
                locator: index,
                bm25_bits: Default::default(),
                fused_bits: None,
                distance_bits: Some((index as f64).to_bits()),
            })
            .collect(),
    };
    let session = PaginationSession::new(base.state).unwrap();
    let original = ParsedToken::parse(&session.token(100).unwrap()).unwrap();
    let payload = String::from_utf8(original.payload.clone()).unwrap();

    // Duplicate claims remain syntax-rejected before verification.
    let duplicate_payload = format!("{{\"version\":1,{}", &payload[1..]);
    let duplicate_token = format!(
        "{}.{}",
        URL_SAFE_NO_PAD.encode_to_string(duplicate_payload),
        URL_SAFE_NO_PAD.encode_to_string(&original.tag)
    );
    assert!(ParsedToken::parse(&duplicate_token).is_err());

    // Tampered unsigned extra claims are rejected by HMAC verification.
    let unsigned_extra_payload = format!("{{\"extra\":true,{}", &payload[1..]);
    let unsigned_extra_token = format!(
        "{}.{}",
        URL_SAFE_NO_PAD.encode_to_string(&unsigned_extra_payload),
        URL_SAFE_NO_PAD.encode_to_string(&original.tag)
    );
    let parsed_unsigned = ParsedToken::parse(&unsigned_extra_token).unwrap();
    assert!(session.verify(&parsed_unsigned, &session.state.binding, 1100).is_err());

    // The v1 query token signs the canonical JSON containing the persisted row_id.
    assert_eq!(
        hex_simd::encode_to_string(original.claims.state_digest, hex_simd::AsciiCase::Lower),
        "848336776012c4e114c3eb6152c726c7730807842737fcaa0ffb738597855fc7"
    );
    let encoded = session.encode().unwrap();
    let mut json: serde_json::Value = serde_json::from_slice(&encoded[40..]).unwrap();
    assert_eq!(
        json["results"]["matches"][1],
        serde_json::json!({"key": "key-1", "row_id": 1, "distance_bits": 1.0_f64.to_bits()})
    );
    json["future_session_hint"] = serde_json::json!("v2-node");
    json["binding"]["future_binding_flag"] = serde_json::json!(true);
    json["results"]["matches"][0]["future_match_field"] = serde_json::json!(7);
    let mut upgraded_bytes = encoded[..40].to_vec();
    serde_json::to_writer(&mut upgraded_bytes, &json).unwrap();
    let decoded = PaginationSession::<u64>::decode(&upgraded_bytes, &session.id()).unwrap();
    assert_eq!(decoded.verify(&original, &session.state.binding, 1100).unwrap(), 100);
}

#[test]
fn streaming_state_digest_matches_canonical_dom_digest_across_list_and_10k_query() {
    let list_session = session();
    assert_eq!(digest_session_state(&list_session.state).unwrap(), digest(&list_session.state).unwrap());

    let mut query_state = list_session.state;
    query_state.results = SessionResults::Query {
        matches: (0_u32..10_000)
            .map(|index| StoredMatch {
                key: format!("row-{index:05}-\"escaped\"-é"),
                locator: (u64::from(index) << 32) | u64::from(index),
                bm25_bits: (0..10).map(|position| (position, 1.25_f32.to_bits())).collect(),
                fused_bits: Some(0.02_f64.to_bits()),
                distance_bits: Some((f64::from(index) * 0.125).to_bits()),
            })
            .collect(),
    };
    assert_eq!(digest_session_state(&query_state).unwrap(), digest(&query_state).unwrap());
    let query_session = PaginationSession::new(query_state).unwrap();
    let token = ParsedToken::parse(&query_session.token(100).unwrap()).unwrap();
    let decoded = PaginationSession::<u64>::decode(&query_session.encode().unwrap(), &query_session.id()).unwrap();
    assert!(decoded.state_digest.get().is_none());
    assert_eq!(decoded.verify(&token, &query_session.state.binding, 1100).unwrap(), 100);
    assert!(decoded.state_digest.get().is_some());
    let next_token = ParsedToken::parse(&decoded.token(200).unwrap()).unwrap();
    assert_eq!(decoded.verify(&next_token, &query_session.state.binding, 1100).unwrap(), 200);
}

#[test]
fn vector_only_session_keeps_its_pre_text_search_state_digest() {
    // The legacy state signed these three JSON members per row, with no projection or relevance members.
    let session = session();
    let mut legacy = serde_json::to_value(&session.state).unwrap();
    let matches: Vec<_> = (0..101_u32)
        .map(|i| {
            serde_json::json!({
                "key":format!("row-{i}"), "row_id":i, "distance_bits":f64::from(i).to_bits()
            })
        })
        .collect();
    legacy["results"] = serde_json::json!({"operation":"Query", "matches":matches});
    let mut bytes = SESSION_MAGIC.to_vec();
    bytes.extend_from_slice(session.session_signing_key.as_ref());
    bytes.extend_from_slice(&serde_json::to_vec(&legacy).unwrap());
    let reopened = PaginationSession::<u64>::decode(&bytes, &session.id()).expect("legacy session readable");
    assert_eq!(digest_session_state(&reopened.state).unwrap(), digest(&legacy).unwrap());
}
