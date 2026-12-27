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

//! Property tests for the untrusted-input duration parser in `rustfs-madmin`.

use std::time::Duration;

use proptest::prelude::*;
use rustfs_madmin::utils::parse_duration;

fn ascii_string_from_bytes(bytes: Vec<u8>) -> String {
    bytes.into_iter().map(char::from).collect()
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(512))]

    #[test]
    fn arbitrary_utf8_never_panics(input in any::<String>()) {
        let _ = parse_duration(&input);
    }

    #[test]
    fn arbitrary_malformed_ascii_never_panics(bytes in prop::collection::vec(0u8..=127, 0..96)) {
        let input = ascii_string_from_bytes(bytes);
        let _ = parse_duration(&input);
    }

    #[test]
    fn unicode_microsecond_units_match(
        value in 0u64..1_000_000_000u64,
        alias in prop_oneof![Just("µs"), Just("μs")],
        leading in prop_oneof![Just(""), Just(" "), Just("\u{00a0}")],
        trailing in prop_oneof![Just(""), Just("\t"), Just("\u{2003}")],
    ) {
        let input = format!("{leading}{value}{trailing}{alias}{trailing}");
        prop_assert_eq!(parse_duration(&input), Ok(Duration::from_micros(value)));
    }

    #[test]
    fn interior_whitespace_matches_compact(
        integer in 0u32..10_000u32,
        fraction in 0u32..1_000u32,
        whitespace in prop_oneof![Just(" "), Just("\t"), Just("\n"), Just("\u{00a0}"), Just("\u{2003}")],
    ) {
        let compact = format!("{integer}.{fraction:03}s");
        let spaced = format!("{integer}{whitespace}.{whitespace}{fraction:03}{whitespace}s");
        prop_assert_eq!(parse_duration(&spaced), parse_duration(&compact));
    }

    #[test]
    fn fractional_seconds_and_trailing_zeros_roundtrip(
        nanos in 0u32..1_000_000_000u32,
        extra_zeros in 0usize..64usize,
    ) {
        let zeros = "0".repeat(extra_zeros);
        let input = format!("0.{nanos:09}{zeros}s");
        prop_assert_eq!(parse_duration(&input), Ok(Duration::new(0, nanos)));
    }

    #[test]
    fn fractional_decimal_digits_roundtrip(digits in "[0-9]{1,9}") {
        let padded = format!("{digits:0<9}");
        let nanos: u32 = padded.parse().expect("nine digits fit u32");
        let input = format!("0.{digits}s");
        prop_assert_eq!(parse_duration(&input), Ok(Duration::new(0, nanos)));
    }

    #[test]
    fn multi_term_seconds_and_nanos_checked(
        seconds in any::<u64>(),
        extra_nanos in 0u128..3_000_000_000u128,
    ) {
        let input = format!("{seconds}s{extra_nanos}ns");
        let total_ns = u128::from(seconds) * 1_000_000_000 + extra_nanos;
        let max_total_ns = u128::from(u64::MAX) * 1_000_000_000 + 999_999_999;
        let expected = if total_ns <= max_total_ns {
            let secs = u64::try_from(total_ns / 1_000_000_000).expect("bounded by max_total_ns");
            let nanos = u32::try_from(total_ns % 1_000_000_000).expect("bounded by one second");
            Ok(Duration::new(secs, nanos))
        } else {
            Err("duration overflow".to_string())
        };
        prop_assert_eq!(parse_duration(&input), expected);
    }

    #[test]
    fn seconds_u64_boundary(seconds in any::<u64>()) {
        prop_assert_eq!(parse_duration(&format!("{seconds}s")), Ok(Duration::new(seconds, 0)));
        let over = u128::from(seconds) + 1;
        let expected = match u64::try_from(over) {
            Ok(secs) => Ok(Duration::new(secs, 0)),
            Err(_) => Err("duration overflow".to_string()),
        };
        prop_assert_eq!(parse_duration(&format!("{over}s")), expected);
    }

    #[test]
    fn huge_integer_strings_never_wrap(
        first in 1u8..=9u8,
        tail in prop::collection::vec(0u8..=9u8, 39..80),
    ) {
        let mut digits = String::with_capacity(1 + tail.len());
        digits.push(char::from(b'0' + first));
        digits.extend(tail.into_iter().map(|digit| char::from(b'0' + digit)));
        let integer_input = format!("{digits}s");
        prop_assert!(parse_duration(&integer_input).is_err());
        let fraction_input = format!("0.{digits}s");
        let _ = parse_duration(&fraction_input);
    }
}
