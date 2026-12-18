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

use regex::Regex;
use std::io::{Error, Result};
use std::sync::LazyLock;

/// Parses a boolean value from a string.
///
/// # Arguments
/// `str` - A string slice representing the boolean value.
///
/// # Returns
/// A `Result` containing the parsed boolean value or an error if parsing fails.
///
/// Examples
/// ```no_run
/// use rustfs_utils::string::parse_bool;
///
/// let true_values = ["1", "t", "T", "true", "TRUE", "True", "on", "ON", "On", "enabled"];
/// let false_values = ["0", "f", "F", "false", "FALSE", "False", "off", "OFF", "Off", "disabled"];
///
/// for val in true_values.iter() {
///     assert_eq!(parse_bool(val).expect("operation should succeed"), true);
/// }
/// for val in false_values.iter() {
///     assert_eq!(parse_bool(val).expect("operation should succeed"), false);
/// }
/// ```
///
pub fn parse_bool(str: &str) -> Result<bool> {
    match str {
        "1" | "t" | "T" | "true" | "TRUE" | "True" | "on" | "ON" | "On" | "enabled" => Ok(true),
        "0" | "f" | "F" | "false" | "FALSE" | "False" | "off" | "OFF" | "Off" | "disabled" => Ok(false),
        _ => Err(Error::other(format!("ParseBool: parsing {str}"))),
    }
}

pub fn parse_bool_with_default(str: &str, default: bool) -> bool {
    match str {
        "1" | "t" | "T" | "true" | "TRUE" | "True" | "on" | "ON" | "On" | "enabled" => true,
        "0" | "f" | "F" | "false" | "FALSE" | "False" | "off" | "OFF" | "Off" | "disabled" => false,
        _ => default,
    }
}

/// Matches a simple pattern against a name using wildcards.
///
/// # Arguments
/// * `pattern` - The pattern to match, which may include wildcards '*' and '?'
/// * `name` - The name to match against the pattern
///
/// # Returns
/// * `true` if the name matches the pattern, `false` otherwise
///
/// Examples
/// ```no_run
/// use rustfs_utils::string::match_simple;
/// assert!(match_simple("file*", "file123"));
/// assert!(match_simple("file?", "file1"));
/// assert!(!match_simple("file?", "file12"));
/// ```
///
pub fn match_simple(pattern: &str, name: &str) -> bool {
    if pattern.is_empty() {
        return name == pattern;
    }
    if pattern == "*" {
        return true;
    }
    // Do an extended wildcard '*' and '?' match.
    deep_match_rune(name.as_bytes(), pattern.as_bytes(), true)
}

/// Matches a pattern against a name using wildcards.
///
/// # Arguments
/// * `pattern` - The pattern to match, which may include wildcards '*' and '?'
/// * `name` - The name to match against the pattern
///
/// # Returns
/// * `true` if the name matches the pattern, `false` otherwise
///
/// Examples
/// ```no_run
/// use rustfs_utils::string::match_pattern;
///
/// assert!(match_pattern("file*", "file123"));
/// assert!(match_pattern("file?", "file1"));
/// assert!(!match_pattern("file?", "file12"));
/// ```
///
pub fn match_pattern(pattern: &str, name: &str) -> bool {
    if pattern.is_empty() {
        return name == pattern;
    }
    if pattern == "*" {
        return true;
    }
    // Do an extended wildcard '*' and '?' match.
    deep_match_rune(name.as_bytes(), pattern.as_bytes(), false)
}

/// Checks if any pattern in the list matches the given string.
///
/// # Arguments
/// * `patterns` - A slice of patterns to match against
/// * `match_str` - The string to match against the patterns
///
/// # Returns
/// * `true` if any pattern matches the string, `false` otherwise
///
/// Examples
/// ```no_run
/// use rustfs_utils::string::has_pattern;
///
/// let patterns = vec!["file*", "data?", "image*"];
/// assert!(has_pattern(&patterns, "file123"));
/// assert!(has_pattern(&patterns, "data1"));
/// assert!(!has_pattern(&patterns, "video1"));
/// ```
///
pub fn has_pattern(patterns: &[&str], match_str: &str) -> bool {
    for pattern in patterns {
        if match_simple(pattern, match_str) {
            return true;
        }
    }
    false
}

/// Checks if the given string has any suffix from the provided list, ignoring case.
///
/// # Arguments
/// * `str` - The string to check
/// * `list` - A slice of suffixes to check against
///
/// # Returns
/// * `true` if the string ends with any of the suffixes in the list, `false` otherwise
///
/// Examples
/// ```no_run
/// use rustfs_utils::string::has_string_suffix_in_slice;
///
/// let suffixes = vec![".txt", ".md", ".rs"];
/// assert!(has_string_suffix_in_slice("document.TXT", &suffixes));
/// assert!(!has_string_suffix_in_slice("image.png", &suffixes));
/// ```
pub fn has_string_suffix_in_slice(str: &str, list: &[impl AsRef<str>]) -> bool {
    let str = str.to_lowercase();
    for v in list {
        let v = v.as_ref();
        if v == "*" {
            return true;
        }

        if str.ends_with(&v.to_lowercase()) {
            return true;
        }
    }
    false
}

fn deep_match_rune(mut str_: &[u8], mut pattern: &[u8], simple: bool) -> bool {
    // Fast path: match literal and `?` prefix without heap allocation.
    while let Some(&p) = pattern.first() {
        match p {
            b'*' => break,
            b'?' => {
                if str_.is_empty() {
                    return simple;
                }
                str_ = &str_[1..];
                pattern = &pattern[1..];
            }
            _ => {
                if str_.first() != Some(&p) {
                    return false;
                }
                str_ = &str_[1..];
                pattern = &pattern[1..];
            }
        }
    }

    if pattern.is_empty() {
        return str_.is_empty();
    }

    // Collapse consecutive leading `*` tokens; a trailing run matches everything.
    while pattern.first() == Some(&b'*') {
        pattern = &pattern[1..];
    }
    if pattern.is_empty() {
        return true;
    }

    if !pattern.contains(&b'?') {
        if !pattern.contains(&b'*') {
            return str_.ends_with(pattern);
        }
        // Reserve the suffix first. Taking each earlier literal at its first
        // occurrence leaves the most room for the remaining literals.
        // A byte-wise '?' in the prefix can leave a partial UTF-8 character.
        if let (Ok(name), Ok(pattern)) = (str::from_utf8(str_), str::from_utf8(pattern)) {
            let mut literals = pattern.split('*');
            let Some(mut rest) = name.strip_suffix(literals.next_back().unwrap_or_default()) else {
                return false;
            };
            for literal in literals.filter(|literal| !literal.is_empty()) {
                let Some((_, next)) = rest.split_once(literal) else {
                    return false;
                };
                rest = next;
            }
            return true;
        }
    } else if !simple && !pattern.contains(&b'*') {
        return str_.len() >= pattern.len()
            && pattern
                .iter()
                .zip(&str_[str_.len() - pattern.len()..])
                .all(|(&p, &c)| p == b'?' || p == c);
    }

    star_match_rune(str_, pattern, simple)
}

/// Iteratively matches the remainder of a pattern immediately following a `*`.
///
/// Maintains reachable positions in `str_` (`O(str_.len())` space independent of
/// `pattern.len()`) and collapses consecutive `*` tokens in `O(1)` each, avoiding
/// both exponential backtracking and recursion stack growth.
fn star_match_rune(str_: &[u8], pattern: &[u8], simple: bool) -> bool {
    let n = str_.len();
    // dp[j]: the pattern prefix processed so far (starting from the leading `*`)
    // matches `str_[..j]`.
    let mut dp = vec![true; n + 1];
    let mut prev_was_star = true;

    for &p in pattern {
        match p {
            b'*' => {
                if prev_was_star {
                    continue;
                }
                prev_was_star = true;
                let Some(first) = dp.iter().position(|&matched| matched) else {
                    return false;
                };
                dp[first..].fill(true);
            }
            b'?' => {
                prev_was_star = false;
                // In simple mode, reaching `?` when `str_` is exhausted accepts
                // whatever follows in `pattern`.
                if simple && dp[n] {
                    return true;
                }
                let mut any = false;
                for j in (1..=n).rev() {
                    let matched = dp[j - 1];
                    dp[j] = matched;
                    any |= matched;
                }
                dp[0] = false;
                if !any {
                    return false;
                }
            }
            literal => {
                prev_was_star = false;
                let mut any = false;
                for j in (1..=n).rev() {
                    let matched = dp[j - 1] && str_[j - 1] == literal;
                    dp[j] = matched;
                    any |= matched;
                }
                dp[0] = false;
                if !any {
                    return false;
                }
            }
        }
    }

    dp[n]
}

/// Matches a pattern as a prefix against the given text.
///
/// # Arguments
/// * `pattern` - The pattern to match, which may include wildcards '*' and '?'
/// * `text` - The text to match against the pattern
///
/// # Returns
/// * `true` if the text matches the pattern as a prefix, `false` otherwise
///
/// Examples
/// ```no_run
/// use rustfs_utils::string::match_as_pattern_prefix;
///
/// assert!(match_as_pattern_prefix("file*", "file123"));
/// assert!(match_as_pattern_prefix("file?", "file1"));
/// assert!(!match_as_pattern_prefix("file?", "file12"));
/// ```
///
pub fn match_as_pattern_prefix(pattern: &str, text: &str) -> bool {
    let (mut p, mut t) = (pattern.as_bytes().iter(), text.as_bytes().iter());
    while let (Some(&x), Some(&y)) = (p.next(), t.next()) {
        if x == b'*' {
            return true;
        }
        if x == b'?' {
            continue;
        }
        if x != y {
            return false;
        }
    }
    text.len() <= pattern.len()
}

static ELLIPSES_RE: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(r"(.*)(\{[0-9A-Fa-f]*\.\.\.[0-9A-Fa-f]*\})(.*)").expect("operation should succeed"));

/// Ellipses constants
const OPEN_BRACES: &str = "{";
const CLOSE_BRACES: &str = "}";
const ELLIPSES: &str = "...";
const MAX_ELLIPSES_RANGE_SIZE: usize = 10_000;

/// ellipses pattern, describes the range and also the
/// associated prefix and suffixes.
#[derive(Debug, Default, PartialEq, Eq)]
pub struct Pattern {
    pub prefix: String,
    pub suffix: String,
    pub seq: Vec<String>,
}

impl Pattern {
    /// expands a ellipses pattern.
    pub fn expand(&self) -> Vec<String> {
        let mut ret = Vec::with_capacity(self.suffix.len());

        for v in self.seq.iter() {
            match (self.prefix.is_empty(), self.suffix.is_empty()) {
                (false, true) => ret.push(format!("{}{}", self.prefix, v)),
                (true, false) => ret.push(format!("{}{}", v, self.suffix)),
                (true, true) => ret.push(v.to_string()),
                (false, false) => ret.push(format!("{}{}{}", self.prefix, v, self.suffix)),
            }
        }

        ret
    }

    pub fn len(&self) -> usize {
        self.seq.len()
    }

    pub fn is_empty(&self) -> bool {
        self.seq.is_empty()
    }
}

/// contains a list of patterns provided in the input.
#[derive(Debug, PartialEq, Eq)]
pub struct ArgPattern {
    inner: Vec<Pattern>,
}

impl AsRef<Vec<Pattern>> for ArgPattern {
    fn as_ref(&self) -> &Vec<Pattern> {
        &self.inner
    }
}

impl AsMut<Vec<Pattern>> for ArgPattern {
    fn as_mut(&mut self) -> &mut Vec<Pattern> {
        &mut self.inner
    }
}

impl ArgPattern {
    pub fn new(inner: Vec<Pattern>) -> Self {
        Self { inner }
    }

    /// expands all the ellipses patterns in the given argument.
    pub fn expand(&self) -> Vec<Vec<String>> {
        let ret: Vec<Vec<String>> = self.inner.iter().map(|v| v.expand()).collect();

        Self::arg_expander(&ret)
    }

    /// recursively expands labels into its respective forms.
    fn arg_expander(lbs: &[Vec<String>]) -> Vec<Vec<String>> {
        if lbs.len() == 1 {
            return lbs[0].iter().map(|v| vec![v.to_string()]).collect();
        }

        let mut ret = Vec::new();
        let (first, others) = lbs.split_at(1);

        for bs in first[0].iter() {
            let ots = Self::arg_expander(others);
            for mut obs in ots {
                obs.push(bs.to_string());
                ret.push(obs);
            }
        }

        ret
    }

    /// returns the total number of sizes in the given patterns.
    pub fn total_sizes(&self) -> usize {
        self.inner.iter().fold(1, |acc, v| acc * v.seq.len())
    }
}

/// finds all ellipses patterns, recursively and parses the ranges numerically.
///
/// # Arguments
/// * `arg` - The argument string to search for ellipses patterns
///
/// # Returns
/// * `Result<ArgPattern>` - A result containing the parsed ArgPattern or an error if parsing fails
///
/// # Errors
/// This function will return an error if the ellipses pattern format is invalid.
///
/// Examples
/// ```no_run
/// use rustfs_utils::string::find_ellipses_patterns;
///
/// let pattern = "http://rustfs{2...3}/export/set{1...64}";
/// let arg_pattern = find_ellipses_patterns(pattern).expect("operation should succeed");
/// assert_eq!(arg_pattern.total_sizes(), 128);
/// ```
pub fn find_ellipses_patterns(arg: &str) -> Result<ArgPattern> {
    let mut parts = match ELLIPSES_RE.captures(arg) {
        Some(caps) => caps,
        None => {
            return Err(Error::other(format!(
                "Invalid ellipsis format. Ellipsis range must be provided in format {{N...M}} where N and M are decimal or hexadecimal positive integers, M must be greater than N, with a maximum expanded range size of {MAX_ELLIPSES_RANGE_SIZE}"
            )));
        }
    };

    let mut patterns = Vec::new();
    while let Some(prefix) = parts.get(1) {
        let seq = parse_ellipses_range(parts[2].into())?;

        match ELLIPSES_RE.captures(prefix.into()) {
            Some(cs) => {
                patterns.push(Pattern {
                    seq,
                    prefix: String::new(),
                    suffix: parts[3].into(),
                });
                parts = cs;
            }
            None => {
                patterns.push(Pattern {
                    seq,
                    prefix: prefix.as_str().to_owned(),
                    suffix: parts[3].into(),
                });
                break;
            }
        };
    }

    // Check if any of the prefix or suffixes now have flower braces
    // left over, in such a case we generally think that there is
    // perhaps a typo in users input and error out accordingly.
    for p in patterns.iter() {
        if p.prefix.contains(OPEN_BRACES)
            || p.prefix.contains(CLOSE_BRACES)
            || p.suffix.contains(OPEN_BRACES)
            || p.suffix.contains(CLOSE_BRACES)
        {
            return Err(Error::other(format!(
                "Invalid ellipsis format. Ellipsis range must be provided in format {{N...M}} where N and M are decimal or hexadecimal positive integers, M must be greater than N, with a maximum expanded range size of {MAX_ELLIPSES_RANGE_SIZE}"
            )));
        }
    }

    Ok(ArgPattern::new(patterns))
}

/// returns true if input arg has ellipses type pattern.
///
/// # Arguments
/// * `s` - A slice of strings to check for ellipses patterns
///
/// # Returns
/// * `true` if any string contains ellipses patterns, `false` otherwise
///
/// Examples
/// ```no_run
/// use rustfs_utils::string::has_ellipses;
///
/// let args = vec!["http://rustfs{2...3}/export/set{1...64}", "mydisk-{a...z}{1...20}"];
/// assert!(has_ellipses(&args));
/// ```
///
pub fn has_ellipses<T: AsRef<str>>(s: &[T]) -> bool {
    s.iter().any(|v| {
        let v = v.as_ref();

        let mut remaining = v;
        while let Some(start) = remaining.find(OPEN_BRACES) {
            let after_start = &remaining[start + OPEN_BRACES.len()..];
            let Some(end) = after_start.find(CLOSE_BRACES) else {
                break;
            };
            // Dotted brace content covers both valid ellipsis patterns like
            // {1...64} and invalid attempts like {1..64}, while excluding
            // Windows Volume{GUID} paths (GUIDs use hyphens, not dots).
            if after_start[..end].contains('.') {
                return true;
            }
            remaining = &after_start[end + CLOSE_BRACES.len()..];
        }

        // Bare `...` without braces (e.g. "1...64") is still an ellipsis attempt.
        v.contains(ELLIPSES)
    })
}

/// Parses an ellipses range pattern of following style
///
/// example:
/// {1...64}
/// {33...64}
/// {0a...0f}
///
/// # Arguments
/// * `pattern` - A string slice representing the ellipses range pattern
///
/// # Returns
/// * `Result<Vec<String>>` - A result containing a vector of strings representing the expanded range or an error if parsing fails
///
/// # Errors
/// This function will return an error if the ellipses range format is invalid.
///
/// Examples
/// ```no_run
/// use rustfs_utils::string::parse_ellipses_range;
///
/// let range = parse_ellipses_range("{1...5}").expect("operation should succeed");
/// assert_eq!(range, vec!["1", "2", "3", "4", "5"]);
/// ```
///
pub fn parse_ellipses_range(pattern: &str) -> Result<Vec<String>> {
    if !pattern.contains(OPEN_BRACES) {
        return Err(Error::other("Invalid argument"));
    }
    if !pattern.contains(CLOSE_BRACES) {
        return Err(Error::other("Invalid argument"));
    }

    let ellipses_range: Vec<&str> = pattern
        .trim_start_matches(OPEN_BRACES)
        .trim_end_matches(CLOSE_BRACES)
        .split(ELLIPSES)
        .collect();

    if ellipses_range.len() != 2 {
        return Err(Error::other("Invalid argument"));
    }

    let is_hex_range = ellipses_range
        .iter()
        .any(|value| value.bytes().any(|ch| matches!(ch, b'a'..=b'f' | b'A'..=b'F')));
    let is_upper_hex_range = ellipses_range
        .iter()
        .any(|value| value.bytes().any(|ch| matches!(ch, b'A'..=b'F')));
    let radix = if is_hex_range { 16 } else { 10 };
    let start = usize::from_str_radix(ellipses_range[0], radix).map_err(Error::other)?;
    let end = usize::from_str_radix(ellipses_range[1], radix).map_err(Error::other)?;

    if start > end {
        return Err(Error::other("Invalid argument:range start cannot be bigger than end"));
    }

    let range_size = end
        .checked_sub(start)
        .and_then(|size| size.checked_add(1))
        .ok_or_else(|| Error::other("Invalid argument:range size overflow"))?;
    if range_size > MAX_ELLIPSES_RANGE_SIZE {
        return Err(Error::other("Invalid argument:range is too large"));
    }

    // Zero-pad to the width of the end bound only when the start bound is
    // written with a leading zero (`{01...16}`, `{0a...0f}`). Hexadecimal
    // ranges follow the same rule as decimal ones, so `{f...1a}` expands to
    // `f`, `10`, ..., `1a` just as `{8...12}` expands to `8`, ..., `12`.
    let width = if ellipses_range[0].starts_with('0') && ellipses_range[0].len() > 1 {
        ellipses_range[1].len()
    } else {
        0
    };

    let mut ret: Vec<String> = Vec::with_capacity(range_size);
    for i in start..=end {
        if is_hex_range {
            if is_upper_hex_range {
                ret.push(format!("{i:0width$X}"));
            } else {
                ret.push(format!("{i:0width$x}"));
            }
        } else {
            ret.push(format!("{i:0width$}"));
        }
    }

    Ok(ret)
}

/// Tests whether the string s begins with prefix ignoring case
///
/// # Arguments
/// * `s` - The string to test
/// * `prefix` - The prefix to look for
///
/// # Returns
/// * `true` if s starts with prefix (case-insensitive), `false` otherwise
///
/// # Examples
/// ```no_run
/// use rustfs_utils::string::strings_has_prefix_fold;
///
/// assert!(strings_has_prefix_fold("HelloWorld", "hello"));
/// assert!(!strings_has_prefix_fold("HelloWorld", "world"));
/// ```
///
pub fn strings_has_prefix_fold(s: &str, prefix: &str) -> bool {
    if s.starts_with(prefix) {
        return true;
    }

    s.get(..prefix.len())
        .is_some_and(|s_prefix| s_prefix.eq_ignore_ascii_case(prefix))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_match_many_wildcards_without_backtracking() {
        let name = "a".repeat(1000);
        let pattern = "*a".repeat(100);

        assert!(match_pattern(&pattern, &name));
        assert!(match_simple(&pattern, &name));
        assert!(!match_pattern(&format!("{pattern}*b"), &name));
        assert!(!match_simple(&format!("{pattern}*b"), &name));

        let repeated = format!("{}*b", "a*".repeat(80));
        assert!(!match_pattern(&repeated, &name));
        assert!(!match_simple(&repeated, &name));
    }

    #[test]
    fn test_match_deep_star_runs_do_not_overflow_stack() {
        let stars = "*".repeat(200_000);
        assert!(match_pattern(&stars, "tenant-bkt/report.txt"));
        assert!(match_simple(&stars, "tenant-bkt/report.txt"));

        let stars_suffix = format!("{stars}x");
        let long_name = "a".repeat(1024);
        assert!(!match_pattern(&stars_suffix, &long_name));
        assert!(!match_simple(&stars_suffix, &long_name));
        assert!(match_pattern(&stars_suffix, &format!("{long_name}x")));

        let middle_stars = format!("a{}b{}c", "*".repeat(50_000), "*".repeat(50_000));
        assert!(match_pattern(&middle_stars, &format!("a{}b{}c", "x".repeat(200), "y".repeat(200))));
        assert!(!match_pattern(&middle_stars, &format!("a{}c", "x".repeat(200))));
    }

    #[test]
    fn star_separated_literals_do_not_overlap_the_suffix() {
        for matches in [match_pattern, match_simple] {
            assert!(!matches("*aba*aba", "ababa"));
            assert!(matches("*aba**aba", "zabaaba"));
            assert!(matches("?*目录*文档", "桶/目录/文档"));
            assert!(!matches("*目录*文档", "文档/目录"));
        }
    }

    #[test]
    fn test_match_utf8_multibyte() {
        assert!(match_pattern("桶/目录/*文档*", "桶/目录/2026年文档.txt"));
        assert!(!match_pattern("桶/目录/*文档*", "桶/目录/2026年表格.txt"));
        assert!(match_simple("café*naïve", "café-et-naïve"));
        assert!(!match_simple("café*naïve", "café-et-naive"));
        assert!(match_simple("*🎉*🚀", "prefix🎉mid🚀"));
        assert!(!match_simple("*🎉*🚀", "prefix🎉mid"));
    }

    #[test]
    fn test_match_wildcards() {
        let test_cases = [
            ("my-bucket/In*/Ka*/Ban", "my-bucket/India/Karnataka/Ban/Ban/Ban", true, true),
            ("my-bucket/In*/Ka*/Ban", "my-bucket/India/Karnataka/Bangalore", false, false),
            ("my-bucket/mnop*?and?", "my-bucket/mnopqanda", true, true),
            ("*", "", true, true),
            ("**", "", true, true),
            ("*a", "", false, false),
            // Simple matching accepts a `?` reached at the end of the name, whatever follows it.
            ("a?", "a", false, true),
            ("?nobody", "", false, true),
            ("*?a*b", "xa", false, true),
            ("my-bucket/mnop*?and", "my-bucket/mnopand", false, true),
            ("*a?c", "aa", false, true),
            ("*a?*c", "aa", false, true),
        ];

        for (pattern, name, expected, expected_simple) in test_cases {
            assert_eq!(match_pattern(pattern, name), expected, "match_pattern({pattern:?}, {name:?})");
            assert_eq!(match_simple(pattern, name), expected_simple, "match_simple({pattern:?}, {name:?})");
        }
    }

    fn backtracking_match_rune(str_: &[u8], pattern: &[u8], simple: bool) -> bool {
        match pattern.split_first() {
            None => str_.is_empty(),
            Some((b'*', rest)) => {
                backtracking_match_rune(str_, rest, simple)
                    || (!str_.is_empty() && backtracking_match_rune(&str_[1..], pattern, simple))
            }
            Some((b'?', _)) if str_.is_empty() => simple,
            Some((&p, rest)) => {
                !str_.is_empty() && (p == b'?' || p == str_[0]) && backtracking_match_rune(&str_[1..], rest, simple)
            }
        }
    }

    fn small_strings(alphabet: &str, max_len: usize) -> Vec<String> {
        let mut all = vec![String::new()];
        let mut longest = all.clone();
        for _ in 0..max_len {
            longest = longest
                .iter()
                .flat_map(|s| alphabet.chars().map(move |c| format!("{s}{c}")))
                .collect();
            all.extend_from_slice(&longest);
        }
        all
    }

    #[test]
    fn test_match_agrees_with_backtracking_definition() {
        let names = small_strings("ab", 5);
        for pattern in small_strings("ab*?", 5) {
            for name in &names {
                let expected = |simple| backtracking_match_rune(name.as_bytes(), pattern.as_bytes(), simple);
                assert_eq!(match_pattern(&pattern, name), expected(false), "match_pattern({pattern:?}, {name:?})");
                assert_eq!(match_simple(&pattern, name), expected(true), "match_simple({pattern:?}, {name:?})");
            }
        }
    }

    #[test]
    fn test_has_ellipses() {
        // Tests for all args without ellipses.
        let test_cases = [
            (1, vec!["64"], false),
            // Found flower braces, still attempt to parse and throw an error.
            (2, vec!["{1..64}"], true),
            (3, vec!["{1..2..}"], true),
            // Test for valid input.
            (4, vec!["1...64"], true),
            (5, vec!["{1...2O}"], true),
            (6, vec!["..."], true),
            (7, vec!["{-1...1}"], true),
            (8, vec!["{0...-1}"], true),
            (9, vec!["{1....4}"], true),
            (10, vec!["{1...64}"], true),
            (11, vec!["{...}"], true),
            (12, vec!["{1...64}", "{65...128}"], true),
            (13, vec!["http://rustfs{2...3}/export/set{1...64}"], true),
            (
                14,
                vec![
                    "http://rustfs{2...3}/export/set{1...64}",
                    "http://rustfs{2...3}/export/set{65...128}",
                ],
                true,
            ),
            (15, vec!["mydisk-{a...z}{1...20}"], true),
            (16, vec!["mydisk-{1...4}{1..2.}"], true),
            // Windows Volume{GUID} paths must not match; GUIDs use hyphens, not dots.
            (17, vec![r"\\?\Volume{9425a190-4bb3-11f1-86de-803253b6a8b8}\"], false),
            (18, vec![r"//./Volume{9425a190-4bb3-11f1-86de-803253b6a8b8}/"], false),
            (19, vec![r"\\?\Volume{9425a190-4bb3-11f1-86de-803253b6a8b8}\disk-{1..4}"], true),
        ];

        for (i, args, expected) in test_cases {
            let ret = has_ellipses(&args);
            assert_eq!(ret, expected, "Test{i}: Expected {expected}, got {ret}");
        }
    }

    #[test]
    fn test_find_ellipses_patterns() {
        #[derive(Default)]
        struct TestCase<'a> {
            num: usize,
            pattern: &'a str,
            success: bool,
            want: Vec<Vec<&'a str>>,
        }

        let test_cases = [
            TestCase {
                num: 1,
                pattern: "{1..64}",
                ..Default::default()
            },
            TestCase {
                num: 2,
                pattern: "1...64",
                ..Default::default()
            },
            TestCase {
                num: 2,
                pattern: "...",
                ..Default::default()
            },
            TestCase {
                num: 3,
                pattern: "{1...",
                ..Default::default()
            },
            TestCase {
                num: 4,
                pattern: "...64}",
                ..Default::default()
            },
            TestCase {
                num: 5,
                pattern: "{...}",
                ..Default::default()
            },
            TestCase {
                num: 6,
                pattern: "{-1...1}",
                ..Default::default()
            },
            TestCase {
                num: 7,
                pattern: "{0...-1}",
                ..Default::default()
            },
            TestCase {
                num: 8,
                pattern: "{1...2O}",
                ..Default::default()
            },
            TestCase {
                num: 9,
                pattern: "{64...1}",
                ..Default::default()
            },
            TestCase {
                num: 10,
                pattern: "{1....4}",
                ..Default::default()
            },
            TestCase {
                num: 11,
                pattern: "mydisk-{a...z}{1...20}",
                ..Default::default()
            },
            TestCase {
                num: 12,
                pattern: "mydisk-{1...4}{1..2.}",
                ..Default::default()
            },
            TestCase {
                num: 13,
                pattern: "{1..2.}-mydisk-{1...4}",
                ..Default::default()
            },
            TestCase {
                num: 14,
                pattern: "{{1...4}}",
                ..Default::default()
            },
            TestCase {
                num: 16,
                pattern: "{4...02}",
                ..Default::default()
            },
            TestCase {
                num: 17,
                pattern: "{f...z}",
                ..Default::default()
            },
            // Test for valid input.
            TestCase {
                num: 18,
                pattern: "{1...64}",
                success: true,
                want: vec![
                    vec!["1"],
                    vec!["2"],
                    vec!["3"],
                    vec!["4"],
                    vec!["5"],
                    vec!["6"],
                    vec!["7"],
                    vec!["8"],
                    vec!["9"],
                    vec!["10"],
                    vec!["11"],
                    vec!["12"],
                    vec!["13"],
                    vec!["14"],
                    vec!["15"],
                    vec!["16"],
                    vec!["17"],
                    vec!["18"],
                    vec!["19"],
                    vec!["20"],
                    vec!["21"],
                    vec!["22"],
                    vec!["23"],
                    vec!["24"],
                    vec!["25"],
                    vec!["26"],
                    vec!["27"],
                    vec!["28"],
                    vec!["29"],
                    vec!["30"],
                    vec!["31"],
                    vec!["32"],
                    vec!["33"],
                    vec!["34"],
                    vec!["35"],
                    vec!["36"],
                    vec!["37"],
                    vec!["38"],
                    vec!["39"],
                    vec!["40"],
                    vec!["41"],
                    vec!["42"],
                    vec!["43"],
                    vec!["44"],
                    vec!["45"],
                    vec!["46"],
                    vec!["47"],
                    vec!["48"],
                    vec!["49"],
                    vec!["50"],
                    vec!["51"],
                    vec!["52"],
                    vec!["53"],
                    vec!["54"],
                    vec!["55"],
                    vec!["56"],
                    vec!["57"],
                    vec!["58"],
                    vec!["59"],
                    vec!["60"],
                    vec!["61"],
                    vec!["62"],
                    vec!["63"],
                    vec!["64"],
                ],
            },
            TestCase {
                num: 19,
                pattern: "{1...5} {65...70}",
                success: true,
                want: vec![
                    vec!["1 ", "65"],
                    vec!["2 ", "65"],
                    vec!["3 ", "65"],
                    vec!["4 ", "65"],
                    vec!["5 ", "65"],
                    vec!["1 ", "66"],
                    vec!["2 ", "66"],
                    vec!["3 ", "66"],
                    vec!["4 ", "66"],
                    vec!["5 ", "66"],
                    vec!["1 ", "67"],
                    vec!["2 ", "67"],
                    vec!["3 ", "67"],
                    vec!["4 ", "67"],
                    vec!["5 ", "67"],
                    vec!["1 ", "68"],
                    vec!["2 ", "68"],
                    vec!["3 ", "68"],
                    vec!["4 ", "68"],
                    vec!["5 ", "68"],
                    vec!["1 ", "69"],
                    vec!["2 ", "69"],
                    vec!["3 ", "69"],
                    vec!["4 ", "69"],
                    vec!["5 ", "69"],
                    vec!["1 ", "70"],
                    vec!["2 ", "70"],
                    vec!["3 ", "70"],
                    vec!["4 ", "70"],
                    vec!["5 ", "70"],
                ],
            },
            TestCase {
                num: 20,
                pattern: "{01...036}",
                success: true,
                want: vec![
                    vec!["001"],
                    vec!["002"],
                    vec!["003"],
                    vec!["004"],
                    vec!["005"],
                    vec!["006"],
                    vec!["007"],
                    vec!["008"],
                    vec!["009"],
                    vec!["010"],
                    vec!["011"],
                    vec!["012"],
                    vec!["013"],
                    vec!["014"],
                    vec!["015"],
                    vec!["016"],
                    vec!["017"],
                    vec!["018"],
                    vec!["019"],
                    vec!["020"],
                    vec!["021"],
                    vec!["022"],
                    vec!["023"],
                    vec!["024"],
                    vec!["025"],
                    vec!["026"],
                    vec!["027"],
                    vec!["028"],
                    vec!["029"],
                    vec!["030"],
                    vec!["031"],
                    vec!["032"],
                    vec!["033"],
                    vec!["034"],
                    vec!["035"],
                    vec!["036"],
                ],
            },
            TestCase {
                num: 21,
                pattern: "{001...036}",
                success: true,
                want: vec![
                    vec!["001"],
                    vec!["002"],
                    vec!["003"],
                    vec!["004"],
                    vec!["005"],
                    vec!["006"],
                    vec!["007"],
                    vec!["008"],
                    vec!["009"],
                    vec!["010"],
                    vec!["011"],
                    vec!["012"],
                    vec!["013"],
                    vec!["014"],
                    vec!["015"],
                    vec!["016"],
                    vec!["017"],
                    vec!["018"],
                    vec!["019"],
                    vec!["020"],
                    vec!["021"],
                    vec!["022"],
                    vec!["023"],
                    vec!["024"],
                    vec!["025"],
                    vec!["026"],
                    vec!["027"],
                    vec!["028"],
                    vec!["029"],
                    vec!["030"],
                    vec!["031"],
                    vec!["032"],
                    vec!["033"],
                    vec!["034"],
                    vec!["035"],
                    vec!["036"],
                ],
            },
            TestCase {
                num: 22,
                pattern: "{0a...0f}",
                success: true,
                want: vec![vec!["0a"], vec!["0b"], vec!["0c"], vec!["0d"], vec!["0e"], vec!["0f"]],
            },
            TestCase {
                num: 23,
                pattern: "{0A...0F}",
                success: true,
                want: vec![vec!["0A"], vec!["0B"], vec!["0C"], vec!["0D"], vec!["0E"], vec!["0F"]],
            },
            TestCase {
                num: 24,
                pattern: "{f...1a}",
                success: true,
                want: vec![
                    vec!["f"],
                    vec!["10"],
                    vec!["11"],
                    vec!["12"],
                    vec!["13"],
                    vec!["14"],
                    vec!["15"],
                    vec!["16"],
                    vec!["17"],
                    vec!["18"],
                    vec!["19"],
                    vec!["1a"],
                ],
            },
            TestCase {
                num: 25,
                pattern: "{F...1A}",
                success: true,
                want: vec![
                    vec!["F"],
                    vec!["10"],
                    vec!["11"],
                    vec!["12"],
                    vec!["13"],
                    vec!["14"],
                    vec!["15"],
                    vec!["16"],
                    vec!["17"],
                    vec!["18"],
                    vec!["19"],
                    vec!["1A"],
                ],
            },
        ];

        for test_case in test_cases {
            let ret = find_ellipses_patterns(test_case.pattern);
            match ret {
                Ok(v) => {
                    if !test_case.success {
                        panic!("Test{}: Expected failure but passed instead", test_case.num);
                    }

                    let got = v.expand();
                    if got.len() != test_case.want.len() {
                        panic!("Test{}: Expected {}, got {}", test_case.num, test_case.want.len(), got.len());
                    }

                    assert_eq!(got, test_case.want, "Test{}: Expected {:?}, got {:?}", test_case.num, test_case.want, got);
                }
                Err(e) => {
                    if test_case.success {
                        panic!("Test{}: Expected success but failed instead {:?}", test_case.num, e);
                    }
                }
            }
        }
    }

    #[test]
    fn test_find_ellipses_patterns_error_mentions_hex_ranges() {
        let err = find_ellipses_patterns("{1..64}").unwrap_err();
        assert!(err.to_string().contains("decimal or hexadecimal"), "unexpected error message: {err}");
    }

    #[test]
    fn test_find_ellipses_patterns_leftover_brace_error_does_not_echo_input() {
        let err = find_ellipses_patterns("http://:brace-secret@server/{1...2}}").unwrap_err();
        assert!(
            !err.to_string().contains("brace-secret"),
            "ellipsis error leaked endpoint credentials: {err}"
        );
    }

    #[test]
    fn test_parse_ellipses_range_rejects_oversized_ranges() {
        let err = parse_ellipses_range("{0...10000}").unwrap_err();
        assert!(err.to_string().contains("range is too large"), "unexpected error message: {err}");
    }

    #[test]
    fn test_match_as_pattern_prefix_single_wildcard_and_edges() {
        // BUG-4 regressions: '?' must advance exactly once, never skipping the next character
        assert!(!match_as_pattern_prefix("?a", "ab"));
        assert!(!match_as_pattern_prefix("a?c", "aXd"));
        assert!(!match_as_pattern_prefix("?b?", "axc"));
        assert!(match_as_pattern_prefix("a?*", "aXcd"));
        assert!(!match_as_pattern_prefix("a??d", "aXYz"));
        assert!(match_as_pattern_prefix("a??*", "aXYz"));
        assert!(match_as_pattern_prefix("?", "a"));
        assert!(!match_as_pattern_prefix("?", "ab"));

        // Baseline wildcard prefix cases matching policy::utils::wildcard::is_match_as_pattern_prefix
        let cases = [
            ("", "", true),
            ("a", "", true),
            ("a", "b", false),
            ("abc", "ab", true),
            ("ab*", "ab", true),
            ("abc*", "ab", true),
            ("abc?", "ab", true),
            ("abc*", "abd", false),
            ("abc*c", "abcd", true),
            ("ab*??d", "abxxc", true),
            ("ab*??", "abxc", true),
            ("ab??", "abxc", true),
            ("ab??", "abx", true),
            ("ab??d", "abcxd", true),
            ("ab??d", "abcxdd", false),
            ("", "b", false),
            ("界*", "界abc", true),
            ("界a", "中a", false),
        ];
        for (pat, txt, want) in cases {
            assert_eq!(match_as_pattern_prefix(pat, txt), want, "match_as_pattern_prefix({pat:?}, {txt:?})");
        }
    }

    #[test]
    #[cfg(target_os = "windows")]
    fn test_strings_has_prefix_fold_handles_unicode_without_panicking() {
        assert!(!strings_has_prefix_fold(
            "s3-test-bucket/中文/日本語/한글-9cd5599a-f8eb-4e24-9df7-32ecd8d8ad1f",
            "D:\\Github\\rustfs\\target\\volumes\\test1",
        ));
    }
}
