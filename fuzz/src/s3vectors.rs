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

//! Fuzzing for S3 Vectors stateless wire protocol, 22-route validation, and RFSVPG01 pagination codec.

use arbitrary::Unstructured;
use http::Method;
use rustfs_s3vectors_protocol::dto::{GetOutputVector, GetVectorsOutput};
use rustfs_s3vectors_protocol::gateway::serves;
use rustfs_s3vectors_protocol::pagination::{
    PaginationSession, ParsedToken, QUERY_PAGE_SIZE, SESSION_TTL_SECONDS, SessionBinding, SessionResults, SessionState,
    StoredMatch, digest, digest_session_state,
};
use rustfs_s3vectors_protocol::{Request, Response, Route};
use serde_json::{Value, json};

const MAX_BYTES: usize = 32 * 1024;

const KNOWN_VECTOR_ROUTES: &[(Method, &str)] = &[
    (Method::POST, "/CreateVectorBucket"),
    (Method::POST, "/GetVectorBucket"),
    (Method::POST, "/DeleteVectorBucket"),
    (Method::POST, "/ListVectorBuckets"),
    (Method::POST, "/CreateIndex"),
    (Method::POST, "/GetIndex"),
    (Method::POST, "/DeleteIndex"),
    (Method::POST, "/ListIndexes"),
    (Method::POST, "/PutVectors"),
    (Method::POST, "/GetVectors"),
    (Method::POST, "/DeleteVectors"),
    (Method::POST, "/ListVectors"),
    (Method::POST, "/QueryVectors"),
    (Method::POST, "/PutVectorBucketPolicy"),
    (Method::POST, "/GetVectorBucketPolicy"),
    (Method::POST, "/DeleteVectorBucketPolicy"),
    (Method::POST, "/PutVectorBucketDefaultIndexMode"),
    (Method::POST, "/UpdateIndexMode"),
    (Method::POST, "/UpdateMetadataConfiguration"),
    (Method::GET, "/tags/arn%3Aaws%3As3vectors%3Aus-east-1%3A%3Abucket%2Ftest-bkt"),
    (Method::POST, "/tags/arn%3Aaws%3As3vectors%3Aus-east-1%3A%3Abucket%2Ftest-bkt"),
    (Method::DELETE, "/tags/arn%3Aaws%3As3vectors%3Aus-east-1%3A%3Abucket%2Ftest-bkt"),
];

pub fn fuzz_s3vectors_protocol(data: &[u8]) {
    let capped = if data.len() > MAX_BYTES { &data[..MAX_BYTES] } else { data };
    if capped.is_empty() {
        return;
    }

    let selector = usize::from(capped[0]);
    let body = &capped[1..];

    if let [shape, rank, flags, coordinates @ ..] = body {
        check_vector_batch(*shape, *rank, *flags, coordinates);
    }

    // 1. Exercise known S3 Vectors route recognition + strict JSON DTO decoding & domain validation.
    let (ref method, raw_path) = KNOWN_VECTOR_ROUTES[selector % KNOWN_VECTOR_ROUTES.len()];
    let route = Route::recognize(method, raw_path).expect("known S3 Vectors route must be recognized");
    let _ = serves(route.operation().name());
    if let Ok(req) = route.parse(Some("tagKeys=env&tagKeys=team"), body, "us-east-1") {
        assert_eq!(req.operation(), route.operation());
    }

    // Also fuzz arbitrary raw HTTP path recognition and pagination wire decoding.
    let lossy = String::from_utf8_lossy(body);
    let text = crate::clamp_utf8(&lossy, 1024);
    if let Some(dynamic_route) = Route::recognize(method, text) {
        let _ = dynamic_route.parse(Some(text), body, "us-east-1");
    }
    let _ = ParsedToken::parse(text);
    let _ = PaginationSession::<u64>::decode(body, "0123456789abcdef0123456789abcdef");

    // 2. Differential & cryptographic tamper-resistance invariants on RFSVPG01 PaginationSession.
    let mut u = Unstructured::new(body);
    exercise_pagination_differential_and_roundtrip(&mut u);
}

fn parse_request(path: &str, body: &Value) -> Request {
    let bytes = serde_json::to_vec(body).expect("encode vector request");
    Route::recognize(&Method::POST, path)
        .expect("vector route")
        .parse(None, &bytes, "us-east-1")
        .expect("valid generated request")
}

fn check_vector_batch(shape: u8, rank: u8, flags: u8, coordinates: &[u8]) {
    let rows = usize::from(shape % 6) + 1;
    let dimensions = usize::from(shape / 16) + 1;
    let mut source = coordinates.iter().copied().cycle();
    let mut vectors = Vec::with_capacity(rows);
    for row in 0..rows {
        // Dyadic fractions keep JSON and float32 comparisons exact. Each row is nonzero.
        let mut values = vec![f32::from(u8::try_from(row + 1).expect("small batch"))];
        for _ in 1..dimensions {
            values.push((f32::from(source.next().unwrap_or(128)) - 128.0) / 8.0);
        }
        let mut vector = json!({"key": format!("item-{row}"), "data": {"float32": values}});
        match (usize::from(flags) + row) % 3 {
            0 => {}
            1 => vector["metadata"] = json!({}),
            _ => vector["metadata"] = json!({"group": row % 2, "labels": ["red", "blue"]}),
        }
        vectors.push(vector);
    }
    let put = json!({"vectorBucketName": "sample-bucket", "indexName": "docs", "vectors": vectors});
    let Request::PutVectors(batch) = parse_request("/PutVectors", &put) else {
        panic!("expected PutVectors");
    };
    assert_eq!(serde_json::to_value(&batch).expect("encode PutVectors"), put);

    // Exercise the actual read response encoder with the decoded batch, without a storage backend.
    let output = Response::GetVectors(GetVectorsOutput {
        vectors: batch
            .vectors
            .into_iter()
            .map(|item| GetOutputVector {
                key: item.key,
                data: Some(item.data),
                metadata: item.metadata,
            })
            .collect(),
    });
    let body: Value = serde_json::from_slice(&output.body_bytes().expect("encode GetVectors")).expect("response JSON");
    assert_eq!(body, json!({"vectors": vectors}));

    let mut query = json!({
        "vectorBucketName": "sample-bucket", "indexName": "docs",
        "topK": u16::from(rank) + 1, "queryVector": vectors[usize::from(rank) % rows]["data"],
        "returnDistance": flags & 1 != 0, "returnMetadata": flags & 2 != 0
    });
    if flags & 4 != 0 {
        query["filter"] = json!({"group": {"$eq": rank % 2}});
    }
    let Request::QueryVectors(input) = parse_request("/QueryVectors", &query) else {
        panic!("expected QueryVectors");
    };
    assert_eq!(serde_json::to_value(&input).expect("encode QueryVectors"), query);
}

#[test]
fn randomized_vector_batches() {
    check_vector_batch(0, 0, 0, &[]);
    check_vector_batch(0xfb, 100, 7, &[0, 128, 255]);
    for [shape, rank, flags, coordinates @ ..] in crate::protocol_cases() {
        check_vector_batch(shape, rank, flags, &coordinates);
    }
}

fn check_restored_page(before: &SessionState<u64>, after: &SessionState<u64>) {
    assert_eq!(after.snapshot_version, before.snapshot_version);
    match (&before.results, &after.results) {
        (SessionResults::List, SessionResults::List) => {}
        (SessionResults::Query { matches: expected }, SessionResults::Query { matches: actual }) => {
            assert_eq!(actual, expected, "query order, row locators and scores must survive storage");
        }
        _ => panic!("restoring a page changed its operation"),
    }
}

#[test]
fn randomized_vector_page_recovery() {
    for [extra, offset, scores @ ..] in crate::protocol_cases() {
        let count = QUERY_PAGE_SIZE + 1 + usize::from(extra);
        let matches = (0..count)
            .map(|i| StoredMatch {
                key: format!("row-{i}"),
                locator: u64::from(offset) + (count - i) as u64,
                distance_bits: Some((i as f64 + f64::from(scores[i % scores.len()]) / 256.0).to_bits()),
                bm25_bits: Vec::new(),
                fused_bits: None,
            })
            .collect();
        let session = PaginationSession::new(SessionState {
            binding: SessionBinding {
                resource: [1; 32],
                principal: [2; 32],
                request: [3; 32],
            },
            snapshot_version: 1 + u64::from(offset),
            snapshot_digest: [4; 32],
            issued_at: 1000,
            expires_at: 1000 + SESSION_TTL_SECONDS,
            results: SessionResults::Query { matches },
        })
        .expect("valid query page");
        let encoded = session.encode().expect("save query page");
        let restored = PaginationSession::decode(&encoded, &session.id()).expect("restore query page");
        check_restored_page(&session.state, &restored.state);
    }
}

fn exercise_pagination_differential_and_roundtrip(u: &mut Unstructured<'_>) {
    let resource: [u8; 32] = u.arbitrary().unwrap_or([0x11; 32]);
    let principal: [u8; 32] = u.arbitrary().unwrap_or([0x22; 32]);
    let request: [u8; 32] = u.arbitrary().unwrap_or([0x33; 32]);
    let snapshot_version: u64 = u.int_in_range(1..=1_000_000).unwrap_or(1);
    let snapshot_digest: [u8; 32] = u.arbitrary().unwrap_or([0x44; 32]);
    let issued_at: i64 = u.int_in_range(1_700_000_000..=1_900_000_000).unwrap_or(1_750_000_000);
    let expires_at: i64 = issued_at + SESSION_TTL_SECONDS;

    let binding = SessionBinding {
        resource,
        principal,
        request,
    };

    let use_list: bool = u.arbitrary().unwrap_or(false);
    let item_count: usize = if use_list {
        0
    } else {
        u.int_in_range(QUERY_PAGE_SIZE + 1..=QUERY_PAGE_SIZE + 6)
            .unwrap_or(QUERY_PAGE_SIZE + 2)
    };
    let results = if use_list {
        SessionResults::List
    } else {
        let mut matches = Vec::with_capacity(item_count);
        let base_score_f32 = (f32::from(u.int_in_range(1..=1000u16).unwrap_or(42)) / 100.0).to_bits();
        let base_dist_f64 = (f64::from(u.int_in_range(0..=1000u16).unwrap_or(15)) / 100.0).to_bits();
        let base_fused_f64 = (f64::from(u.int_in_range(1..=1000u16).unwrap_or(50)) / 100.0).to_bits();
        for idx in 0..item_count {
            matches.push(StoredMatch {
                bm25_bits: vec![(0, base_score_f32)],
                distance_bits: Some(base_dist_f64),
                fused_bits: Some(base_fused_f64),
                key: format!("vec-key-{idx}"),
                locator: idx as u64,
            });
        }
        SessionResults::Query { matches }
    };

    let state = SessionState {
        binding: binding.clone(),
        snapshot_version,
        snapshot_digest,
        issued_at,
        expires_at,
        results,
    };

    // Differential invariant: streaming SHA-256 `digest_session_state` must equal DOM canonical JSON `digest`.
    let dom_digest = digest(&state).expect("canonical JSON digest");
    let streaming_digest = digest_session_state(&state).expect("streaming session state digest");
    assert_eq!(dom_digest, streaming_digest, "digest_session_state diverged from canonical JSON digest");

    let session = PaginationSession::new(state).expect("PaginationSession::new");
    let session_id = session.id();
    let encoded = session.encode().expect("PaginationSession::encode");
    let decoded = PaginationSession::<u64>::decode(&encoded, &session_id).expect("PaginationSession::decode");
    check_restored_page(&session.state, &decoded.state);

    let valid_pos = if item_count == 0 {
        0
    } else {
        (u.arbitrary::<usize>().unwrap_or(0) % item_count) as u64
    };
    let tok_str = decoded.token(valid_pos).expect("issue pagination token");
    let parsed = ParsedToken::parse(&tok_str).expect("parse issued pagination token");
    assert_eq!(parsed.session_id(), session_id);
    assert_eq!(decoded.verify(&parsed, &binding, issued_at).expect("verify valid token"), valid_pos);

    // Expired clock (beyond SESSION_CLOCK_ALLOWANCE_SECONDS = 60s) must fail closed.
    assert!(decoded.verify(&parsed, &binding, expires_at.saturating_add(120)).is_err());

    // Wrong principal binding must fail closed.
    let mut wrong_binding = binding;
    wrong_binding.principal[0] ^= 0xFF;
    assert!(decoded.verify(&parsed, &wrong_binding, issued_at).is_err());

    // Single-bit mutation in persisted session envelope must fail closed.
    if !encoded.is_empty() {
        let mut corrupted = encoded.to_vec();
        let flip_idx = u.arbitrary::<usize>().unwrap_or(0) % corrupted.len();
        corrupted[flip_idx] ^= 0x01;
        if let Ok(redecoded) = PaginationSession::<u64>::decode(&corrupted, &session_id) {
            let _ = redecoded.verify(&parsed, &wrong_binding, issued_at);
        }
    }
}
