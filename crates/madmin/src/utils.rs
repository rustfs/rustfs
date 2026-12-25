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

use std::time::Duration;

const NANOS_PER_SECOND: u128 = 1_000_000_000;

fn duration_overflow() -> String {
    "duration overflow".to_string()
}

fn duration_unit_ns(unit: &str) -> Option<u128> {
    let nanos = match unit {
        "ns" | "nsec" | "nanos" => 1,
        "us" | "usec" | "µs" | "μs" => 1_000,
        "ms" | "msec" | "millis" => 1_000_000,
        "s" | "sec" | "secs" | "second" | "seconds" => NANOS_PER_SECOND,
        "m" | "min" | "mins" | "minute" | "minutes" => 60 * NANOS_PER_SECOND,
        "h" | "hr" | "hrs" | "hour" | "hours" => 3_600 * NANOS_PER_SECOND,
        "d" | "day" | "days" => 86_400 * NANOS_PER_SECOND,
        "w" | "wk" | "wks" | "week" | "weeks" => 7 * 86_400 * NANOS_PER_SECOND,
        "M" | "month" | "months" => 2_630_016 * NANOS_PER_SECOND,
        "y" | "yr" | "yrs" | "year" | "years" => 31_557_600 * NANOS_PER_SECOND,
        _ => return None,
    };
    Some(nanos)
}

fn skip_whitespace(input: &str, index: &mut usize) {
    let bytes = input.as_bytes();
    while *index < bytes.len() {
        let byte = bytes[*index];
        if byte.is_ascii_whitespace() {
            *index += 1;
        } else if byte >= 0x80 {
            let Some(ch) = input[*index..].chars().next() else {
                break;
            };
            if ch.is_whitespace() {
                *index += ch.len_utf8();
            } else {
                break;
            }
        } else {
            break;
        }
    }
}

fn parse_fraction(input: &str, index: &mut usize) -> Result<(u128, u128), String> {
    let bytes = input.as_bytes();
    let len = bytes.len();
    *index += 1;

    let mut total_digits: u128 = 0;
    let mut numerator: u128 = 0;
    let mut started = false;
    let mut pending_zeros: u32 = 0;
    let mut trailing_zeros: u32 = 0;
    let mut digit_seen = false;

    while *index < len {
        let byte = bytes[*index];
        if byte.is_ascii_digit() {
            digit_seen = true;
            let digit = u128::from(byte - b'0');
            total_digits = total_digits.checked_add(1).ok_or_else(duration_overflow)?;
            if !started {
                if digit != 0 {
                    started = true;
                    numerator = digit;
                }
            } else if digit == 0 {
                pending_zeros = pending_zeros.checked_add(1).ok_or_else(duration_overflow)?;
                trailing_zeros = trailing_zeros.saturating_add(1);
            } else {
                for _ in 0..pending_zeros {
                    numerator = numerator.checked_mul(10).ok_or_else(duration_overflow)?;
                }
                pending_zeros = 0;
                trailing_zeros = 0;
                numerator = numerator
                    .checked_mul(10)
                    .and_then(|value| value.checked_add(digit))
                    .ok_or_else(duration_overflow)?;
            }
            *index += 1;
        } else {
            let before = *index;
            skip_whitespace(input, index);
            if *index == before {
                break;
            }
        }
    }

    if !digit_seen {
        return Err("invalid duration fraction".to_string());
    }
    if !started {
        return Ok((0, 1));
    }
    let exponent = total_digits
        .checked_sub(u128::from(trailing_zeros))
        .ok_or_else(duration_overflow)?;
    let exponent = u32::try_from(exponent).map_err(|_| duration_overflow())?;
    let denominator = 10u128.checked_pow(exponent).ok_or_else(duration_overflow)?;
    Ok((numerator, denominator))
}

/// Parse a human duration such as `1h30m` into a `Duration` using checked arithmetic.
///
/// The parser intentionally avoids `humantime::parse_duration`, whose `add_current`
/// path panics on inputs such as `1000000000ns`.
pub fn parse_duration(s: &str) -> Result<Duration, String> {
    if s == "0" {
        return Ok(Duration::ZERO);
    }
    if s.is_empty() {
        return Err("empty duration".to_string());
    }

    let bytes = s.as_bytes();
    let len = bytes.len();
    let mut index = 0;
    let mut total_ns: u128 = 0;
    let mut parsed_any = false;

    while index < len {
        skip_whitespace(s, &mut index);
        if index >= len {
            break;
        }

        let mut integer: u128 = 0;
        let mut has_digit = false;
        while index < len {
            let byte = bytes[index];
            if byte.is_ascii_digit() {
                has_digit = true;
                integer = integer
                    .checked_mul(10)
                    .and_then(|value| value.checked_add(u128::from(byte - b'0')))
                    .ok_or_else(duration_overflow)?;
                index += 1;
            } else {
                let before = index;
                skip_whitespace(s, &mut index);
                if index == before {
                    break;
                }
            }
        }
        if !has_digit {
            return Err("expected a duration number".to_string());
        }

        skip_whitespace(s, &mut index);
        let fraction = if index < len && bytes[index] == b'.' {
            Some(parse_fraction(s, &mut index)?)
        } else {
            None
        };

        skip_whitespace(s, &mut index);
        let unit_start = index;
        while index < len {
            let byte = bytes[index];
            if byte.is_ascii_alphabetic() {
                index += 1;
            } else if byte >= 0x80 {
                let Some(ch) = s[index..].chars().next() else {
                    break;
                };
                if matches!(ch, 'µ' | 'μ') {
                    index += ch.len_utf8();
                } else {
                    break;
                }
            } else {
                break;
            }
        }
        if index == unit_start {
            return Err("missing duration unit".to_string());
        }
        let unit = &s[unit_start..index];
        let unit_ns = duration_unit_ns(unit).ok_or_else(|| format!("unknown duration unit: {unit}"))?;

        let mut term_ns = integer.checked_mul(unit_ns).ok_or_else(duration_overflow)?;
        if let Some((fraction_numerator, fraction_denominator)) = fraction {
            if unit_ns == 1 {
                return Err("sub-nanosecond duration is not supported".to_string());
            }
            let scaled = fraction_numerator.checked_mul(unit_ns).ok_or_else(duration_overflow)?;
            if scaled % fraction_denominator != 0 {
                return Err("fractional duration is not representable without precision loss".to_string());
            }
            term_ns = term_ns
                .checked_add(scaled / fraction_denominator)
                .ok_or_else(duration_overflow)?;
        }
        total_ns = total_ns.checked_add(term_ns).ok_or_else(duration_overflow)?;
        parsed_any = true;
    }

    if !parsed_any {
        return Err("empty duration".to_string());
    }
    let seconds = u64::try_from(total_ns / NANOS_PER_SECOND).map_err(|_| duration_overflow())?;
    let nanos = u32::try_from(total_ns % NANOS_PER_SECOND).map_err(|_| duration_overflow())?;
    Ok(Duration::new(seconds, nanos))
}

#[cfg(test)]
mod test {
    use std::time::Duration;

    use super::parse_duration;

    #[test]
    fn test_parse_dur() {
        let s = String::from("3s");
        let dur = parse_duration(&s);
        println!("{dur:?}");
        assert_eq!(Ok(Duration::from_secs(3)), dur);

        let s = String::from("3ms");
        let dur = parse_duration(&s);
        println!("{dur:?}");
        assert_eq!(Ok(Duration::from_millis(3)), dur);

        let s = String::from("3m");
        let dur = parse_duration(&s);
        println!("{dur:?}");
        assert_eq!(Ok(Duration::from_secs(3 * 60)), dur);

        let s = String::from("3h");
        let dur = parse_duration(&s);
        println!("{dur:?}");
        assert_eq!(Ok(Duration::from_secs(3 * 60 * 60)), dur);
    }

    #[test]
    fn test_parse_dur_checked_boundaries() {
        assert_eq!(parse_duration("1000000000ns"), Ok(Duration::from_secs(1)));
        assert_eq!(parse_duration("1.5h"), Ok(Duration::from_secs(5_400)));
        assert_eq!(parse_duration("1h30m"), Ok(Duration::from_secs(5_400)));
        assert_eq!(parse_duration("1h 30m"), Ok(Duration::from_secs(5_400)));
        assert_eq!(parse_duration("4.2s"), Ok(Duration::new(4, 200_000_000)));
        assert_eq!(parse_duration("0"), Ok(Duration::ZERO));
        assert!(parse_duration("0.5ns").is_err());
        assert!(parse_duration("1.0ns").is_err());
        assert!(parse_duration("1.0000000001s").is_err());
        assert_eq!(parse_duration("18446744073709551615s"), Ok(Duration::new(u64::MAX, 0)));
        assert!(parse_duration("18446744073709551615s1000000000ns").is_err());
        assert!(parse_duration("18446744073709551615s 1000000000ns").is_err());
        assert!(parse_duration("18446744073709551616s").is_err());
        assert!(parse_duration("1x").is_err());
        assert!(parse_duration("").is_err());
    }

    #[test]
    fn test_parse_dur_unicode_whitespace_and_units() {
        assert_eq!(parse_duration("1µs"), Ok(Duration::from_micros(1)));
        assert_eq!(parse_duration("1μs"), Ok(Duration::from_micros(1)));
        assert_eq!(parse_duration("1\u{00a0}s"), Ok(Duration::from_secs(1)));
        assert_eq!(parse_duration("\u{2003}1\t000\u{2003}s\u{00a0}"), Ok(Duration::from_secs(1000)));
        assert!(parse_duration(" 0 ").is_err());
        assert_eq!(parse_duration(" 0s "), Ok(Duration::ZERO));
    }

    #[test]
    fn test_parse_dur_fractional_trailing_zeros() {
        assert_eq!(parse_duration("0.5y"), Ok(Duration::from_secs(15_778_800)));
        assert_eq!(
            parse_duration("0.5000000000000000000000000000000000000000y"),
            Ok(Duration::from_secs(15_778_800))
        );
        assert_eq!(parse_duration("1.0000000000000000000000000000000000000000s"), Ok(Duration::from_secs(1)));
        assert_eq!(parse_duration("0.0000000000000000000000000000000000000000s"), Ok(Duration::ZERO));
        assert!(parse_duration("0.0000000000000000000000000000000000000001s").is_err());
    }
}
