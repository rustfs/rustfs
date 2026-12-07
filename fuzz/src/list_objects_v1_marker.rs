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

//! Fuzz target for ListObjects V1 delimiter scan-cursor resumption and marker
//! escaping invariants (`rustfs/rustfs#10053`).
//!
//! Exercises the real `rustfs-ecstore` `encode_listing_scan_marker`,
//! `ListPathOptions::parse_object_marker`, and `escape_list_marker` functions
//! along with the V1 passthrough/stripping bijection to guarantee:
//! 1. Untrusted marker inputs never panic during scan-cursor decoding.
//! 2. Multi-page V1 resumption past hidden delete markers strictly advances
//!    `(after, pending_prefix)` while keeping `fallback` constant and never
//!    nesting `[rustfs_cache:...]` cursor tags.
//! 3. Literal keys containing `[rustfs_cache:...]` (including literal
//!    `scan:1,payload:` keys with arbitrary trailing `[rustfs_cache:v2,return:]`
//!    tags) round-trip bijectively without colliding with scan continuations.
//! 4. Forged or cross-scope (`bucket` / `prefix` / `delimiter`) scan cursors
//!    always fail closed.

use arbitrary::{Arbitrary, Unstructured};
use rustfs_ecstore::fuzz_exports::{fuzz_encode_listing_scan_marker, fuzz_escape_list_marker, fuzz_parse_object_marker};

const LIST_CACHE_MARKER_PREFIX: &str = "[rustfs_cache:";
const LIST_SCAN_MARKER_TAG_PREFIX: &str = "rustfs_cache:v2,scan:1,payload:";
const LIST_RETURN_ESCAPE_SUFFIX: &str = "[rustfs_cache:v2,return:]";

fn has_trailing_listing_scan_tag(marker: &str) -> bool {
    marker
        .rfind(LIST_CACHE_MARKER_PREFIX)
        .and_then(|start| marker[start..].strip_suffix(']').map(|tag| &tag[1..]))
        .is_some_and(|tag| tag.starts_with(LIST_SCAN_MARKER_TAG_PREFIX))
}

fn is_v1_passthrough_cursor(marker: &str) -> bool {
    let mut stem = marker;
    while let Some(stripped) = stem.strip_suffix(LIST_RETURN_ESCAPE_SUFFIX) {
        stem = stripped;
    }
    has_trailing_listing_scan_tag(stem)
}

fn v1_expose_next_marker(cursor: &str) -> String {
    cursor
        .strip_suffix(LIST_RETURN_ESCAPE_SUFFIX)
        .filter(|key| {
            key.rfind(LIST_CACHE_MARKER_PREFIX)
                .is_some_and(|start| key[start..].contains(']'))
                && !is_v1_passthrough_cursor(key)
        })
        .unwrap_or(cursor)
        .to_owned()
}

fn v1_route_marker_to_store(marker: &str) -> String {
    if is_v1_passthrough_cursor(marker) {
        marker.to_owned()
    } else {
        fuzz_escape_list_marker(marker.to_owned())
    }
}

#[derive(Arbitrary, Debug)]
struct StructuredInput {
    use_dash_delimiter: bool,
    with_fallback_prefix: bool,
    pages: u8,
    literal_suffix_kind: u8,
    return_tag_repeats: u8,
    raw_marker: String,
    stem_seed: String,
}

fn sanitize_segment(raw: &str, fallback: &str) -> String {
    let cleaned: String = raw
        .chars()
        .filter(|c| c.is_ascii_alphanumeric() || matches!(c, '_' | '.'))
        .take(24)
        .collect();
    if cleaned.is_empty() { fallback.to_owned() } else { cleaned }
}

pub fn fuzz_list_objects_v1_marker(data: &[u8]) {
    // 1. Raw untrusted byte string must never panic when parsed as a V1 or V2 marker.
    if let Ok(raw_str) = std::str::from_utf8(data) {
        let clamped = crate::clamp_utf8(raw_str, 20_000);
        let _ = fuzz_parse_object_marker("synology", "p/", Some("/"), Some(clamped));
        let _ = fuzz_parse_object_marker("synology", "p/", Some("-"), Some(clamped));
        let _ = fuzz_parse_object_marker("synology", "p/", None, Some(clamped));
        let routed = v1_route_marker_to_store(clamped);
        let _ = fuzz_parse_object_marker("synology", "p/", Some("/"), Some(&routed));
    }

    let mut u = Unstructured::new(data);
    let Ok(input) = StructuredInput::arbitrary(&mut u) else {
        return;
    };

    let delimiter = if input.use_dash_delimiter { "-" } else { "/" };
    let bucket = "synology";
    let prefix = format!("p{delimiter}");
    let fallback_prefix = format!("{prefix}A{delimiter}");
    let pending_prefix = format!("{prefix}C{delimiter}");
    let leaf = sanitize_segment(&input.stem_seed, "dm");
    let pages = (input.pages % 12).max(2) as usize;

    // 2. Multi-page V1 hidden-scan cursor progression must advance strictly without nesting.
    let initial_prefixes = if input.with_fallback_prefix {
        vec![fallback_prefix.clone()]
    } else {
        Vec::new()
    };
    let mut after = format!("{pending_prefix}{leaf}_0000");
    let raw_cursor = fuzz_encode_listing_scan_marker(bucket, &prefix, delimiter, None, None, false, &after, &initial_prefixes)
        .expect("valid initial scan cursor");
    let mut wire_next_marker = v1_expose_next_marker(&raw_cursor);
    assert_eq!(wire_next_marker, raw_cursor, "scan cursor must pass through V1 NextMarker verbatim");
    assert_eq!(wire_next_marker.matches(LIST_CACHE_MARKER_PREFIX).count(), 1);
    let initial_len = wire_next_marker.len();

    // Cross-scope tampering must fail closed when routed through V1.
    for (bad_bucket, bad_prefix, bad_delim) in [
        ("other-bucket", prefix.as_str(), Some(delimiter)),
        (bucket, "other/", Some(delimiter)),
        (bucket, prefix.as_str(), Some(if delimiter == "/" { "-" } else { "/" })),
        (bucket, prefix.as_str(), None),
    ] {
        let routed = v1_route_marker_to_store(&wire_next_marker);
        assert!(
            fuzz_parse_object_marker(bad_bucket, bad_prefix, bad_delim, Some(&routed)).is_err(),
            "cross-scope V1 scan cursor must fail closed"
        );
    }

    for page in 1..=pages {
        let routed = v1_route_marker_to_store(&wire_next_marker);
        let parsed = fuzz_parse_object_marker(bucket, &prefix, Some(delimiter), Some(&routed))
            .expect("V1 routed scan cursor must resume cleanly");
        assert!(parsed.scan_marker, "V1 scan cursor must be recognized as scan_marker=true");
        assert_eq!(parsed.marker.as_deref(), Some(after.as_str()));
        assert_eq!(parsed.pending_prefix.as_deref(), Some(pending_prefix.as_str()));
        let expected_fallback = input.with_fallback_prefix.then_some(fallback_prefix.as_str());
        assert_eq!(parsed.logical_marker.as_deref(), expected_fallback);

        let next_after = format!("{pending_prefix}{leaf}_{page:04}");
        assert!(next_after > after);
        let next_raw = fuzz_encode_listing_scan_marker(
            bucket,
            &prefix,
            delimiter,
            parsed.marker.as_deref(),
            parsed.logical_marker.as_deref(),
            parsed.scan_marker,
            &next_after,
            &[],
        )
        .expect("next scan cursor");
        let next_wire = v1_expose_next_marker(&next_raw);
        assert_eq!(
            next_wire.matches(LIST_CACHE_MARKER_PREFIX).count(),
            1,
            "V1 scan cursor must never nest tags: {next_wire}"
        );
        assert!(
            next_wire.len() <= initial_len + 16,
            "V1 scan cursor length must remain bounded: {} vs {}",
            next_wire.len(),
            initial_len
        );
        after = next_after;
        wire_next_marker = next_wire;
    }

    // 3. Literal keys (including cache-shaped and scan:1-shaped literal keys) must round-trip
    //    losslessly through V1 NextMarker -> V1 marker routing -> store parsing.
    let repeats = (input.return_tag_repeats % 3) as usize;
    let base_literal = match input.literal_suffix_kind % 5 {
        0 => format!("{prefix}{leaf}"),
        1 => format!("{prefix}{leaf}[rustfs_cache:v1,return:]"),
        2 => format!("{prefix}{leaf}[rustfs_cache:v2,id:x]suffix"),
        3 => format!("{prefix}{leaf}[rustfs_cache:v2,scan:1,payload:literal]"),
        _ => format!("{prefix}{leaf}[rustfs_cache:v2,return:]"),
    };
    let literal_key = format!("{base_literal}{}", LIST_RETURN_ESCAPE_SUFFIX.repeat(repeats));
    let store_next = fuzz_escape_list_marker(literal_key.clone());
    let v1_wire = v1_expose_next_marker(&store_next);
    let v1_routed = v1_route_marker_to_store(&v1_wire);
    let parsed_lit = fuzz_parse_object_marker(bucket, &prefix, Some(delimiter), Some(&v1_routed))
        .expect("literal key must round-trip through V1");
    assert!(!parsed_lit.scan_marker, "literal key must never trigger scan_marker=true");
    assert_eq!(
        parsed_lit.marker.as_deref(),
        Some(literal_key.as_str()),
        "literal key must round-trip losslessly"
    );
    assert!(parsed_lit.pending_prefix.is_none());

    // 4. Arbitrary UTF-8 marker from structured input must never panic on V1 route + parse.
    let raw_clamped = crate::clamp_utf8(&input.raw_marker, 2048);
    let routed_raw = v1_route_marker_to_store(raw_clamped);
    let _ = fuzz_parse_object_marker(bucket, &prefix, Some(delimiter), Some(&routed_raw));
}
