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

use std::borrow::Cow;
#[cfg(any(test, not(unix)))]
use std::path::Component;
use std::path::Path;
use std::path::PathBuf;

pub const GLOBAL_DIR_SUFFIX: &str = "__XLDIR__";

pub const SLASH_SEPARATOR: &str = "/";

pub const GLOBAL_DIR_SUFFIX_WITH_SLASH: &str = "__XLDIR__/";

#[inline]
pub fn is_separator(c: u8) -> bool {
    c == b'/' || (cfg!(target_os = "windows") && c == b'\\')
}

/// Checks if the string `s` ends with `suffix`.
///
/// On Windows, this comparison is case-insensitive.
/// On other platforms, it is case-sensitive.
pub fn has_suffix(s: &str, suffix: &str) -> bool {
    if cfg!(target_os = "windows") {
        if s.ends_with(suffix) {
            return true;
        }
        if s.is_ascii() && suffix.is_ascii() {
            return s.len() >= suffix.len()
                && s.get(s.len() - suffix.len()..)
                    .is_some_and(|tail| tail.eq_ignore_ascii_case(suffix));
        }
        s.to_lowercase().ends_with(&suffix.to_lowercase())
    } else {
        s.ends_with(suffix)
    }
}

/// Whether `object` contains the reserved storage directory marker.
///
/// On Windows storage decodes the marker case-insensitively, so every case
/// variant of the marker is reserved there; elsewhere only the uppercase
/// spelling is.
pub fn contains_dir_marker(object: &str) -> bool {
    #[cfg(target_os = "windows")]
    {
        object.contains(GLOBAL_DIR_SUFFIX) || object.to_ascii_lowercase().contains("__xldir__")
    }
    #[cfg(not(target_os = "windows"))]
    {
        object.contains(GLOBAL_DIR_SUFFIX)
    }
}

/// Encodes a directory object name by replacing the trailing slash with `GLOBAL_DIR_SUFFIX`.
///
/// If the object name ends with a slash, it is considered a directory object.
/// The trailing slash is removed and `GLOBAL_DIR_SUFFIX` is appended.
/// If it does not end with a slash, the name is returned as is.
pub fn encode_dir_object_ref(object: &str) -> Cow<'_, str> {
    if has_suffix(object, SLASH_SEPARATOR) {
        let trimmed = object.trim_end_matches(SLASH_SEPARATOR);
        let mut encoded = String::with_capacity(trimmed.len() + GLOBAL_DIR_SUFFIX.len());
        encoded.push_str(trimmed);
        encoded.push_str(GLOBAL_DIR_SUFFIX);
        Cow::Owned(encoded)
    } else {
        Cow::Borrowed(object)
    }
}

/// Owned compatibility wrapper for callers that retain or mutate the encoded name.
pub fn encode_dir_object(object: &str) -> String {
    encode_dir_object_ref(object).into_owned()
}

/// Checks if the given object name represents a directory object.
///
/// Returns true if the object name ends with `GLOBAL_DIR_SUFFIX`.
pub fn is_dir_object(object: &str) -> bool {
    has_suffix(object, SLASH_SEPARATOR) || has_suffix(object, GLOBAL_DIR_SUFFIX)
}

/// Decodes a directory object name by replacing `GLOBAL_DIR_SUFFIX` with a trailing slash.
///
/// If the object name ends with `GLOBAL_DIR_SUFFIX`, it is replaced with a slash.
/// Otherwise, the name is returned as is.
pub fn decode_dir_object(object: &str) -> String {
    if has_suffix(object, GLOBAL_DIR_SUFFIX) {
        let trimmed = object.trim_end_matches(GLOBAL_DIR_SUFFIX);
        let mut decoded = String::with_capacity(trimmed.len() + SLASH_SEPARATOR.len());
        decoded.push_str(trimmed);
        decoded.push_str(SLASH_SEPARATOR);
        decoded
    } else {
        object.to_string()
    }
}

/// Ensures that the string ends with a trailing slash if it is not empty.
///
/// If the string is empty, it is returned as is.
/// If it already ends with a slash, it is returned as is.
/// Otherwise, a slash is appended.
pub fn retain_slash(s: &str) -> String {
    if s.is_empty() || s.ends_with(SLASH_SEPARATOR) {
        return s.to_string();
    }
    let mut out = String::with_capacity(s.len() + SLASH_SEPARATOR.len());
    out.push_str(s);
    out.push_str(SLASH_SEPARATOR);
    out
}

/// Checks if string `s` starts with `prefix` using case-insensitive comparison.
pub fn strings_has_prefix_fold(s: &str, prefix: &str) -> bool {
    if s.starts_with(prefix) {
        return true;
    }

    s.get(..prefix.len())
        .is_some_and(|s_prefix| s_prefix.eq_ignore_ascii_case(prefix))
}

/// Checks if string `s` starts with `prefix`.
///
/// On Windows, this comparison is case-insensitive.
/// On other platforms, it is case-sensitive.
pub fn has_prefix(s: &str, prefix: &str) -> bool {
    if cfg!(target_os = "windows") {
        return strings_has_prefix_fold(s, prefix);
    }

    s.starts_with(prefix)
}

/// Joins multiple path components into a single `PathBuf`.
///
/// This function normalizes the path separators to forward slashes (`/`) internally
/// and cleans the path (resolving `.` and `..`).
///
/// On Windows, backslashes in input components are treated as separators and normalized.
pub fn path_join<P: AsRef<Path>>(elem: &[P]) -> PathBuf {
    let trailing_slash = !elem.is_empty()
        && elem.last().is_some_and(|last| {
            let s = last.as_ref().to_string_lossy();
            s.ends_with(SLASH_SEPARATOR) || (cfg!(target_os = "windows") && s.ends_with('\\'))
        });

    let len = elem.iter().map(|s| s.as_ref().to_string_lossy().len()).sum::<usize>() + elem.len();
    let mut dst = String::with_capacity(len);
    let mut added = 0;

    for e in elem {
        let s = e.as_ref().to_string_lossy();
        if s.is_empty() {
            continue;
        }
        if added > 0 && (cfg!(target_os = "windows") || !(dst.ends_with(SLASH_SEPARATOR) ^ s.starts_with(SLASH_SEPARATOR))) {
            dst.push_str(SLASH_SEPARATOR);
        }
        dst.push_str(&s);
        added += s.len();
    }

    let check_str = match dst.strip_suffix(SLASH_SEPARATOR) {
        Some(trimmed) if !cfg!(target_os = "windows") && trailing_slash && !trimmed.is_empty() => trimmed,
        _ => dst.as_str(),
    };

    if path_needs_clean(check_str.as_bytes()) {
        let mut clean_path = clean(&dst);
        if trailing_slash {
            clean_path.push_str(SLASH_SEPARATOR);
        }
        return clean_path.into();
    }

    if trailing_slash && (dst.len() <= 1 || !dst.ends_with(SLASH_SEPARATOR)) {
        dst.push_str(SLASH_SEPARATOR);
    }

    dst.into()
}

/// Joins multiple string path components into a single `String`.
///
/// This function normalizes the path separators to forward slashes (`/`) internally
/// and cleans the path (resolving `.` and `..`).
///
/// On Windows, backslashes in input components are treated as separators and normalized.
pub fn path_join_buf(elements: &[&str]) -> String {
    let trailing_slash = !elements.is_empty()
        && elements
            .last()
            .is_some_and(|last| last.ends_with(SLASH_SEPARATOR) || (cfg!(target_os = "windows") && last.ends_with('\\')));

    let len = elements.iter().map(|s| s.len()).sum::<usize>() + elements.len();
    let mut dst = String::with_capacity(len);
    let mut added = 0;

    for &e in elements {
        if e.is_empty() {
            continue;
        }
        if added > 0 && (cfg!(target_os = "windows") || !(dst.ends_with(SLASH_SEPARATOR) ^ e.starts_with(SLASH_SEPARATOR))) {
            dst.push_str(SLASH_SEPARATOR);
        }
        dst.push_str(e);
        added += e.len();
    }

    let check_str = match dst.strip_suffix(SLASH_SEPARATOR) {
        Some(trimmed) if !cfg!(target_os = "windows") && trailing_slash && !trimmed.is_empty() => trimmed,
        _ => dst.as_str(),
    };

    if path_needs_clean(check_str.as_bytes()) {
        let mut clean_path = clean(&dst);
        if trailing_slash {
            clean_path.push_str(SLASH_SEPARATOR);
        }
        return clean_path;
    }

    if trailing_slash && (dst.len() <= 1 || !dst.ends_with(SLASH_SEPARATOR)) {
        dst.push_str(SLASH_SEPARATOR);
    }

    dst
}

/// Object name in the segment form the local disk resolves it to.
///
/// Windows disks treat `\` as a path separator and `path_join_buf` drops the
/// empty segments that leaves behind, so `a\b`, `a\\b`, `\a\b` and `a\b\`
/// all address the xl.meta of `a/b`. In-memory identities that must agree
/// with that file (namespace locks, metadata caches) fold through this.
/// Elsewhere `\` is an ordinary key byte and the name is returned verbatim.
pub fn object_name_disk_identity(object: &str) -> Cow<'_, str> {
    fold_object_name_path_separators(object, cfg!(target_os = "windows"))
}

/// Splits on `/` and, when `backslash_is_separator`, `\`, dropping empty
/// segments. `.` and `..` segments stay as they are: that can only leave two
/// spellings of one file apart, never merge two different files.
pub fn fold_object_name_path_separators(object: &str, backslash_is_separator: bool) -> Cow<'_, str> {
    // Names without `\` already passed the `//` and leading-`/` checks.
    if !backslash_is_separator || !object.contains('\\') {
        return Cow::Borrowed(object);
    }
    let segments: Vec<&str> = object.split(['/', '\\']).filter(|segment| !segment.is_empty()).collect();
    Cow::Owned(segments.join(SLASH_SEPARATOR))
}

#[inline(always)]
const fn swar_dot_or_slash_mask(w: u64) -> u64 {
    let y = (w | 0x0101_0101_0101_0101) ^ 0x5050_5050_5050_5050;
    y.wrapping_add(0x0101_0101_0101_0101) & 0x8080_8080_8080_8080
}

/// SWAR fast-path detector for already-clean ASCII paths (length >= 8).
///
/// Precondition: caller (`path_needs_clean`) has already rejected Windows backslashes (`\\`),
/// leading `.`, and trailing `/`.
///
/// Checks 8 bytes at a time via `slice::as_chunks::<8>()` in little-endian byte order that no
/// byte has the high bit set (`> 127`) and no two adjacent bytes are both in `{'.', '/'}`
/// (which covers `"//"`, `"/."`, `"./"`, and `".."`).
/// Both `'.'` (`0x2e`) and `'/'` (`0x2f`) satisfy `(b | 0x01) == 0x2f`, and `0x2f ^ 0x50 == 0x7f`;
/// adding `0x01` sets bit 7 (`0x80`) iff an ASCII byte is `'.'` or `'/'`, with zero cross-byte carry.
#[inline(always)]
const fn swar_is_clean_ascii_path(path: &[u8]) -> bool {
    let (chunks, rem) = path.as_chunks::<8>();
    if chunks.is_empty() {
        return false;
    }
    let mut i = 0;
    let mut prev_hi = 0u64;
    while i < chunks.len() {
        let w = u64::from_le_bytes(chunks[i]);
        let m = swar_dot_or_slash_mask(w);
        if ((w & 0x8080_8080_8080_8080) | (m & ((m << 8) | prev_hi))) != 0 {
            return false;
        }
        prev_hi = m >> 56;
        i += 1;
    }
    if rem.is_empty() {
        return true;
    }
    let Some(&tail) = path.last_chunk::<8>() else {
        return false;
    };
    let w = u64::from_le_bytes(tail);
    let m = swar_dot_or_slash_mask(w);
    ((w & 0x8080_8080_8080_8080) | (m & (m << 8))) == 0
}

/// path_needs_clean returns whether path cleaning may change the path.
/// Will detect all cases that will be cleaned,
/// but may produce false positives on non-trivial paths.
fn path_needs_clean(path: &[u8]) -> bool {
    if path.is_empty() {
        return true;
    }

    // Check for backslashes on Windows
    if cfg!(target_os = "windows") && path.contains(&b'\\') {
        return true;
    }

    if let [first, .., last] = path
        && *first != b'.'
        && *first <= 127
        && *last != b'/'
        && swar_is_clean_ascii_path(path)
    {
        return false;
    }

    let n = path.len();
    let rooted = path[0] == b'/';
    let mut r = if rooted { 1 } else { 0 };

    while r < n {
        match path[r] {
            b if b > 127 => {
                // Non ascii.
                return true;
            }
            b'/' => {
                // multiple / elements
                return true;
            }
            b'.' => {
                if r + 1 == n || path[r + 1] == b'/' {
                    // . element - assume it has to be cleaned.
                    return true;
                }
                if r + 1 < n && path[r + 1] == b'.' && (r + 2 == n || path[r + 2] == b'/') {
                    // .. element: remove to last / - assume it has to be cleaned.
                    return true;
                }
                // Copy the dot
                r += 1;
            }
            _ => {
                // Advance to next slash (backslashes on Windows were already rejected above).
                if let Some(pos) = path[r..].iter().position(|&b| b == b'/') {
                    r += pos;
                    // allow one slash, not at end
                    if r < n - 1 {
                        r += 1;
                    }
                } else {
                    break;
                }
            }
        }
    }

    false
}

/// Splits a path into bucket and object names, removing a specified base path.
///
/// The path is first trimmed of the `base_path` prefix and any leading slashes.
/// Then it is split at the first slash into bucket and object.
/// If no slash is found, the whole path is returned as the bucket name, and object name is empty.
///
/// On Windows, this function handles backslashes as separators and performs case-insensitive prefix matching for `base_path`.
/// The returned bucket and object names are normalized to use forward slashes.
pub fn path_to_bucket_object_with_base_path(base_path: &str, path: &str) -> (String, String) {
    let mut p = path;

    // 1. Trim base_path
    if cfg!(target_os = "windows") {
        if strings_has_prefix_fold(p, base_path) {
            p = &p[base_path.len()..];
        }
    } else if p.starts_with(base_path) {
        p = &p[base_path.len()..];
    }

    // 2. Trim leading separators
    while let Some(c) = p.chars().next() {
        if is_separator(c as u8) {
            p = &p[c.len_utf8()..];
        } else {
            break;
        }
    }

    // 3. Find split point
    let idx = if cfg!(target_os = "windows") {
        p.find(['/', '\\'])
    } else {
        p.find('/')
    };

    match idx {
        Some(i) => {
            let bucket = &p[..i];
            let object = &p[i + 1..]; // Skip the separator

            // Normalize separators on Windows
            let bucket = if cfg!(target_os = "windows") {
                bucket.replace('\\', "/")
            } else {
                bucket.to_string()
            };
            let object = if cfg!(target_os = "windows") {
                object.replace('\\', "/")
            } else {
                object.to_string()
            };

            (bucket, object)
        }
        None => {
            let bucket = if cfg!(target_os = "windows") {
                p.replace('\\', "/")
            } else {
                p.to_string()
            };
            (bucket, "".to_string())
        }
    }
}

/// Splits a path into bucket and object names.
///
/// The path is trimmed of any leading slashes.
/// Then it is split at the first slash into bucket and object.
/// If no slash is found, the whole path is returned as the bucket name, and object name is empty.
pub fn path_to_bucket_object(s: &str) -> (String, String) {
    path_to_bucket_object_with_base_path("", s)
}

/// Extracts the base directory from a prefix string.
///
/// It returns the directory part of the prefix.
/// If the prefix does not contain a separator, or resolves to root/current dir, an empty string is returned.
/// The result ensures a trailing slash if not empty.
pub fn base_dir_from_prefix(prefix: &str) -> String {
    let has_separator = if cfg!(target_os = "windows") {
        prefix.contains(['/', '\\'])
    } else {
        prefix.contains('/')
    };
    if !has_separator {
        return String::new();
    }

    let mut base_dir = dir(prefix);
    if base_dir == "." || base_dir == "./" || base_dir == "/" {
        return String::new();
    }
    if !base_dir.is_empty() && !base_dir.ends_with(SLASH_SEPARATOR) {
        base_dir.push_str(SLASH_SEPARATOR);
    }
    base_dir
}

/// A helper struct for lazy buffer allocation during string processing.
pub struct LazyBuf {
    s: String,
    buf: Option<Vec<u8>>,
    w: usize,
}

impl LazyBuf {
    /// Creates a new `LazyBuf` with the given source string.
    pub fn new(s: String) -> Self {
        LazyBuf { s, buf: None, w: 0 }
    }

    /// Returns the byte at index `i`, either from the buffer or the source string.
    pub fn index(&self, i: usize) -> u8 {
        if let Some(ref buf) = self.buf {
            buf[i]
        } else {
            self.s.as_bytes()[i]
        }
    }

    /// Appends a byte to the buffer.
    ///
    /// If the buffer hasn't been allocated yet, it checks if the byte matches the source string
    /// at the current write position. If it matches, it just advances the write position.
    /// If it doesn't match, it allocates the buffer and copies the prefix.
    pub fn append(&mut self, c: u8) {
        if self.buf.is_none() {
            if self.w < self.s.len() && self.s.as_bytes()[self.w] == c {
                self.w += 1;
                return;
            }
            let mut new_buf = vec![0; self.s.len()];
            new_buf[..self.w].copy_from_slice(&self.s.as_bytes()[..self.w]);
            self.buf = Some(new_buf);
        }

        if let Some(ref mut buf) = self.buf {
            buf[self.w] = c;
            self.w += 1;
        }
    }

    /// Returns the resulting string.
    pub fn string(&self) -> String {
        if let Some(ref buf) = self.buf {
            String::from_utf8(buf[..self.w].to_vec()).unwrap()
        } else {
            self.s[..self.w].to_string()
        }
    }
}

struct SliceLazyBuf<'a> {
    s: &'a str,
    buf: Option<Vec<u8>>,
    w: usize,
}

impl<'a> SliceLazyBuf<'a> {
    #[inline]
    fn new(s: &'a str) -> Self {
        Self { s, buf: None, w: 0 }
    }

    #[inline]
    fn index(&self, i: usize) -> u8 {
        if let Some(ref buf) = self.buf {
            buf[i]
        } else {
            self.s.as_bytes()[i]
        }
    }

    #[inline]
    fn ensure_buf(&mut self) -> &mut Vec<u8> {
        let s_bytes = self.s.as_bytes();
        let w = self.w;
        self.buf.get_or_insert_with(|| {
            let mut new_buf = vec![0; s_bytes.len()];
            new_buf[..w].copy_from_slice(&s_bytes[..w]);
            new_buf
        })
    }

    #[inline]
    fn append(&mut self, c: u8) {
        if self.buf.is_none() && self.w < self.s.len() && self.s.as_bytes()[self.w] == c {
            self.w += 1;
            return;
        }
        let w = self.w;
        let buf = self.ensure_buf();
        buf[w] = c;
        self.w = w + 1;
    }

    #[inline]
    fn append_range(&mut self, start: usize, end: usize) {
        let len = end - start;
        if self.buf.is_none() && self.w == start {
            self.w += len;
            return;
        }
        let s_bytes = self.s.as_bytes();
        let w = self.w;
        let buf = self.ensure_buf();
        buf[w..w + len].copy_from_slice(&s_bytes[start..end]);
        self.w = w + len;
    }

    #[inline]
    fn into_string(self) -> String {
        if let Some(mut buf) = self.buf {
            buf.truncate(self.w);
            // Input `self.s` is valid UTF-8 and separator/dot replacements are ASCII boundaries.
            String::from_utf8(buf).unwrap_or_else(|e| String::from_utf8_lossy(e.as_bytes()).into_owned())
        } else {
            self.s[..self.w].to_string()
        }
    }
}

/// Returns the shortest path name equivalent to the given path.
///
/// It applies the following rules iteratively until no further processing can be done:
/// 1. Replace multiple separators with a single one.
/// 2. Eliminate each `.` path name element (the current directory).
/// 3. Eliminate each inner `..` path name element (the parent directory) along with the non-`..` element that precedes it.
/// 4. Eliminate `..` elements that begin a rooted path: that is, replace `/..` by `/` at the beginning of a path.
///
/// On Windows, backslashes are converted to forward slashes.
/// The returned path ends in a slash only if it represents a root directory, such as `/` on Unix or `C:/` on Windows.
///
/// If the result of this process is an empty string, `clean` returns the string `.`.
///
/// Note: `crates/policy/src/policy/utils/path.rs` deliberately keeps its own
/// slash-only Go `path.Clean` port instead of using this function — S3
/// ARN/resource matching must not treat backslashes as separators, and this
/// Windows-aware version would change policy evaluation semantics on Windows.
/// Do not consolidate the two (backlog#1833).
pub fn clean(path: &str) -> String {
    if path.is_empty() {
        return ".".to_string();
    }

    let bytes = path.as_bytes();
    let rooted = is_separator(bytes[0]);
    let n = bytes.len();
    let mut out = SliceLazyBuf::new(path);
    let mut r = 0;
    let mut dotdot = 0;

    if rooted {
        out.append(b'/');
        r = 1;
        dotdot = 1;
    }

    while r < n {
        let c = bytes[r];

        if is_separator(c) {
            // Empty path element
            r += 1;
        } else if c == b'.' && (r + 1 == n || is_separator(bytes[r + 1])) {
            // . element
            r += 1;
        } else if c == b'.' && (r + 1 < n && bytes[r + 1] == b'.') && (r + 2 == n || is_separator(bytes[r + 2])) {
            // .. element: remove to last /
            r += 2;

            if out.w > dotdot {
                // Can backtrack
                out.w -= 1;
                while out.w > dotdot && out.index(out.w) != b'/' {
                    out.w -= 1;
                }
            } else if !rooted {
                // Cannot backtrack but not rooted, so append .. element.
                if out.w > 0 {
                    out.append(b'/');
                }
                out.append(b'.');
                out.append(b'.');
                dotdot = out.w;
            }
        } else {
            // Real path element.
            // Add slash if needed
            if (rooted && out.w != 1) || (!rooted && out.w != 0) {
                out.append(b'/');
            }

            // Copy element slice in bulk
            let seg_len = bytes[r..].iter().position(|&b| is_separator(b)).unwrap_or(n - r);
            out.append_range(r, r + seg_len);
            r += seg_len;
        }
    }

    // Turn empty string into "."
    if out.w == 0 {
        return ".".to_string();
    }

    out.into_string()
}

/// Splits path immediately following the final separator, separating it into a directory and file name component.
///
/// If there is no separator in path, `split` returns an empty dir and file set to path.
/// The returned values have the property that path = dir + file.
///
/// On Windows, both `/` and `\` are treated as separators.
pub fn split(path: &str) -> (&str, &str) {
    // Find the last occurrence of the separator
    let idx = if cfg!(target_os = "windows") {
        path.rfind(['/', '\\'])
    } else {
        path.rfind('/')
    };

    if let Some(i) = idx {
        // Return the directory (up to and including the last separator) and the file name
        return (&path[..i + 1], &path[i + 1..]);
    }
    // If no separator is found, return an empty string for the directory and the whole path as the file name
    (path, "")
}

/// Returns all but the last element of path, typically the path's directory.
///
/// After dropping the final element, `dir` calls `clean` on the path and trails the result.
/// If the path is empty, `dir` returns ".".
/// If the path consists entirely of separators, `dir` returns a single separator.
/// The returned path does not end in a separator unless it is the root directory.
pub fn dir(path: &str) -> String {
    let (a, _) = split(path);
    clean(a)
}

/// Trims double quotes from an ETag string.
pub fn trim_etag(etag: &str) -> String {
    etag.trim_matches('"').to_string()
}

/// Exact 64-bit SWAR byte equality mask for `b'.'` (`0x2e`) with zero cross-byte carry.
/// Bit `7 + 8 * k` is set in the returned mask iff byte `k` of `w` equals `b'.'`.
#[inline(always)]
const fn swar_exact_dot_mask(w: u64) -> u64 {
    let x = w ^ 0x2e2e_2e2e_2e2e_2e2e;
    let low = (x & 0x7f7f_7f7f_7f7f_7f7f).wrapping_add(0x7f7f_7f7f_7f7f_7f7f);
    !(low | x) & 0x8080_8080_8080_8080
}

/// Exact 64-bit SWAR mask for `b'.'` (`0x2e`) or `b'/'` (`0x2f`) across all byte values `0x00..=0xFF`.
/// Since `0x2e` and `0x2f` differ only in bit 0, `(b & 0xfe) == 0x2e` holds iff `b` is `.` or `/`.
#[inline(always)]
const fn swar_exact_dot_or_slash_mask(w: u64) -> u64 {
    swar_exact_dot_mask(w & 0xfefe_fefe_fefe_fefe)
}

#[inline(always)]
const fn is_unix_dot_or_dotdot_at(path: &[u8], dot_idx: usize) -> bool {
    if dot_idx > 0 && path[dot_idx - 1] != b'/' {
        return false;
    }
    let next = dot_idx + 1;
    if next == path.len() || path[next] == b'/' {
        return true;
    }
    path[next] == b'.' && (next + 1 == path.len() || path[next + 1] == b'/')
}

#[inline(always)]
const fn is_unix_dotdot_at(path: &[u8], dot_idx: usize) -> bool {
    if dot_idx > 0 && path[dot_idx - 1] != b'/' {
        return false;
    }
    let next = dot_idx + 1;
    next < path.len() && path[next] == b'.' && (next + 1 == path.len() || path[next + 1] == b'/')
}

/// Returns `true` iff `path` (interpreted with Unix `/` separators) contains a `..` segment.
/// Scans 8 bytes at a time using carry-free 64-bit SWAR so ordinary filenames containing dots
/// (such as `xl.meta`, `part.1`, or `.rustfs.sys`) do not trigger component parsing.
#[inline]
pub const fn unix_path_has_dotdot_segment(path: &[u8]) -> bool {
    let (chunks, rem) = path.as_chunks::<8>();
    let mut c_idx = 0;
    while c_idx < chunks.len() {
        let mut mask = swar_exact_dot_mask(u64::from_le_bytes(chunks[c_idx]));
        while mask != 0 {
            let lane = (mask.trailing_zeros() >> 3) as usize;
            if is_unix_dotdot_at(path, c_idx * 8 + lane) {
                return true;
            }
            mask &= mask - 1;
        }
        c_idx += 1;
    }
    let base = chunks.len() * 8;
    let mut r_idx = 0;
    while r_idx < rem.len() {
        if rem[r_idx] == b'.' && is_unix_dotdot_at(path, base + r_idx) {
            return true;
        }
        r_idx += 1;
    }
    false
}

#[inline(always)]
const fn is_invalid_adjacent_dot_slash_pair(path: &[u8], idx: usize) -> bool {
    let prev = path[idx - 1];
    let curr = path[idx];
    if prev == b'/' && curr == b'/' {
        return true;
    }
    if prev == b'/' && curr == b'.' {
        return is_unix_dot_or_dotdot_at(path, idx);
    }
    if prev == b'.' && curr == b'/' {
        return is_unix_dot_or_dotdot_at(path, idx - 1);
    }
    if prev == b'.' && curr == b'.' {
        return is_unix_dotdot_at(path, idx - 1);
    }
    false
}

/// Returns `true` when `path` is a non-empty Unix path with no repeated slashes (`//`),
/// no trailing slash (except `"/"`), and no `.` or `..` segments.
#[inline]
pub const fn unix_is_canonical_ascii_path(path: &[u8]) -> bool {
    if path.is_empty() {
        return false;
    }
    if path.len() == 1 {
        return path[0] != b'.';
    }
    let first = path[0];
    let last = path[path.len() - 1];
    if last == b'/' || (first == b'.' && is_unix_dot_or_dotdot_at(path, 0)) {
        return false;
    }
    let (chunks, rem) = path.as_chunks::<8>();
    let mut c_idx = 0;
    let mut prev_hi = 0u64;
    while c_idx < chunks.len() {
        let w = u64::from_le_bytes(chunks[c_idx]);
        let m = swar_exact_dot_or_slash_mask(w);
        let mut pair_mask = m & ((m << 8) | prev_hi);
        while pair_mask != 0 {
            let lane = (pair_mask.trailing_zeros() >> 3) as usize;
            let idx = c_idx * 8 + lane;
            if idx > 0 && is_invalid_adjacent_dot_slash_pair(path, idx) {
                return false;
            }
            pair_mask &= pair_mask - 1;
        }
        prev_hi = m >> 56;
        c_idx += 1;
    }
    let base = chunks.len() * 8;
    let mut r_idx = 0;
    while r_idx < rem.len() {
        let b = rem[r_idx];
        let idx = base + r_idx;
        if (b == b'/' || b == b'.') && idx > 0 {
            let prev = path[idx - 1];
            if (prev == b'/' || prev == b'.') && is_invalid_adjacent_dot_slash_pair(path, idx) {
                return false;
            }
        }
        r_idx += 1;
    }
    true
}

#[inline(always)]
const fn trim_trailing_slashes_and_curdir(mut bytes: &[u8]) -> &[u8] {
    while bytes.len() > 1 {
        if bytes[bytes.len() - 1] == b'/' {
            bytes = bytes.split_at(bytes.len() - 1).0;
        } else if bytes.len() >= 2 && bytes[bytes.len() - 2] == b'/' && bytes[bytes.len() - 1] == b'.' {
            if bytes.len() == 2 {
                bytes = b"/";
                break;
            }
            bytes = bytes.split_at(bytes.len() - 2).0;
        } else {
            break;
        }
    }
    bytes
}

#[inline(always)]
const fn strip_leading_slashes_and_curdir(mut rem: &[u8]) -> &[u8] {
    while !rem.is_empty() {
        if rem[0] == b'/' {
            rem = rem.split_at(1).1;
        } else if rem.len() == 1 && rem[0] == b'.' {
            rem = b"";
        } else if rem.len() >= 2 && rem[0] == b'.' && rem[1] == b'/' {
            rem = rem.split_at(2).1;
        } else {
            break;
        }
    }
    rem
}

#[inline(always)]
fn unix_bytes_to_os_str(bytes: &[u8]) -> Option<&std::ffi::OsStr> {
    #[cfg(unix)]
    {
        use std::os::unix::ffi::OsStrExt;
        Some(std::ffi::OsStr::from_bytes(bytes))
    }
    #[cfg(not(unix))]
    {
        std::str::from_utf8(bytes).ok().map(std::ffi::OsStr::new)
    }
}

#[inline(always)]
fn unix_bytes_to_path(bytes: &[u8]) -> Option<&Path> {
    unix_bytes_to_os_str(bytes).map(Path::new)
}

/// Fast Unix `Path::starts_with` when both `path` and `base` have already been normalized
/// (i.e. contain no `..` segments or leading `.`). Performs a single slice prefix comparison.
#[inline]
pub fn unix_normalized_path_starts_with(path: &Path, base: &Path) -> bool {
    let p = path.as_os_str().as_encoded_bytes();
    let b = trim_trailing_slashes_and_curdir(base.as_os_str().as_encoded_bytes());
    if b.is_empty() {
        return true;
    }
    if b == b"/" {
        return p.starts_with(b"/");
    }
    if p.starts_with(b) {
        return p.len() == b.len() || p[b.len()] == b'/';
    }
    if b.contains(&b'.') || b.windows(2).any(|w| w == b"//") {
        return path.starts_with(base);
    }
    false
}

/// Fast Unix `Path::strip_prefix` when both `path` and `base` have already been normalized
/// (i.e. contain no `..` segments or leading `.`). Performs a single slice prefix comparison.
#[inline]
pub fn unix_normalized_path_strip_prefix<'a>(path: &'a Path, base: &Path) -> Option<&'a Path> {
    let p = path.as_os_str().as_encoded_bytes();
    let b = trim_trailing_slashes_and_curdir(base.as_os_str().as_encoded_bytes());
    if b.is_empty() {
        return Some(path);
    }
    if b == b"/" {
        if !p.starts_with(b"/") {
            return None;
        }
        let mut rem = strip_leading_slashes_and_curdir(&p[1..]);
        if rem.ends_with(b"/") || rem.ends_with(b"/.") {
            rem = trim_trailing_slashes_and_curdir(rem);
            if rem == b"/" {
                rem = b"";
            }
        }
        if let Some(res) = unix_bytes_to_path(rem) {
            return Some(res);
        }
    } else if p.starts_with(b) {
        if p.len() == b.len() {
            return Some(Path::new(""));
        }
        if p[b.len()] == b'/' {
            let mut rem = strip_leading_slashes_and_curdir(&p[b.len() + 1..]);
            if rem.ends_with(b"/") || rem.ends_with(b"/.") {
                rem = trim_trailing_slashes_and_curdir(rem);
                if rem == b"/" {
                    rem = b"";
                }
            }
            if let Some(res) = unix_bytes_to_path(rem) {
                return Some(res);
            }
        }
        return None;
    }
    if b.contains(&b'.') || b.windows(2).any(|w| w == b"//") {
        return path.strip_prefix(base).ok();
    }
    None
}

/// Fast Unix `Path::parent` that slices at the last `/` via SIMD `memrchr` without scanning
/// earlier path components.
#[inline]
pub fn unix_path_parent(path: &Path) -> Option<&Path> {
    let p = path.as_os_str().as_encoded_bytes();
    if p.is_empty() || p == b"/" {
        return None;
    }
    if let Some(idx) = p.iter().rposition(|&b| b == b'/') {
        if idx + 1 < p.len() {
            let tail = &p[idx + 1..];
            if tail != b"." && tail != b".." {
                if idx == 0 {
                    return Some(Path::new("/"));
                }
                if !(idx == 1 && p[0] == b'.') {
                    let parent_bytes = trim_trailing_slashes_and_curdir(&p[..idx]);
                    if let Some(res) = unix_bytes_to_path(parent_bytes) {
                        return Some(res);
                    }
                }
            }
        }
    } else if p != b"." && p != b".." {
        return Some(Path::new(""));
    }
    path.parent()
}

/// Splits a Unix `Path` into `(parent, file_name)` in a single reverse scan.
#[inline]
pub fn unix_split_parent_and_file_name(path: &Path) -> Option<(&Path, &std::ffi::OsStr)> {
    let p = path.as_os_str().as_encoded_bytes();
    if p.is_empty() || p == b"/" {
        return None;
    }
    if let Some(idx) = p.iter().rposition(|&b| b == b'/') {
        if idx + 1 < p.len() {
            let tail = &p[idx + 1..];
            if tail != b"." && tail != b".." {
                if idx == 0 {
                    if let Some(tail_os) = unix_bytes_to_os_str(tail) {
                        return Some((Path::new("/"), tail_os));
                    }
                } else if !(idx == 1 && p[0] == b'.') {
                    let parent_bytes = trim_trailing_slashes_and_curdir(&p[..idx]);
                    if let (Some(parent_p), Some(tail_os)) = (unix_bytes_to_path(parent_bytes), unix_bytes_to_os_str(tail)) {
                        return Some((parent_p, tail_os));
                    }
                }
            }
        }
    } else if p != b"."
        && p != b".."
        && let Some(tail_os) = unix_bytes_to_os_str(p)
    {
        return Some((Path::new(""), tail_os));
    }
    Some((path.parent()?, path.file_name()?))
}

/// Verifies that `path.parent() == Some(expected_parent)` and returns `path.file_name()` in one
/// slice prefix check.
#[inline]
pub fn unix_direct_child_file_name<'a>(path: &'a Path, expected_parent: &Path) -> Option<&'a std::ffi::OsStr> {
    let p = path.as_os_str().as_encoded_bytes();
    let b = trim_trailing_slashes_and_curdir(expected_parent.as_os_str().as_encoded_bytes());
    if !b.is_empty() && b != b"." && !b.starts_with(b"./") && !unix_path_has_dotdot_segment(b) {
        if b == b"/" {
            if p.starts_with(b"/") {
                let rem = strip_leading_slashes_and_curdir(&p[1..]);
                if !rem.is_empty()
                    && rem != b"."
                    && rem != b".."
                    && !rem.contains(&b'/')
                    && let Some(res) = unix_bytes_to_os_str(rem)
                {
                    return Some(res);
                }
            }
        } else if p.starts_with(b) && p.len() > b.len() + 1 && p[b.len()] == b'/' {
            let rem = strip_leading_slashes_and_curdir(&p[b.len() + 1..]);
            if !rem.is_empty()
                && rem != b"."
                && rem != b".."
                && !rem.contains(&b'/')
                && let Some(res) = unix_bytes_to_os_str(rem)
            {
                return Some(res);
            }
        }
    }
    if path.parent() != Some(expected_parent) {
        return None;
    }
    path.file_name()
}

/// Returns `true` if `path` contains a `..` component (parent directory traversal).
fn contains_parent_dir_component(path: &str) -> bool {
    path.as_bytes().split(|b| matches!(b, b'/' | b'\\')).any(|part| part == b"..")
}

/// Validates that an archive entry path does not escape the target bucket.
///
/// Rejects paths containing `..` components, root prefixes, or device/prefix
/// components that would allow path traversal outside the extraction root.
///
/// Returns `Ok(())` if the path is safe, or `Err(message)` describing the violation.
pub fn validate_extract_relative_path(path: &str) -> Result<(), String> {
    // On Unix the separator scan below already covers every parent component.
    #[cfg(unix)]
    let invalid = path.starts_with('/');
    #[cfg(not(unix))]
    let invalid = Path::new(path)
        .components()
        .any(|c| matches!(c, Component::Prefix(_) | Component::RootDir | Component::ParentDir));
    if invalid || contains_parent_dir_component(path) {
        return Err("archive entry path must stay within the target bucket".to_string());
    }
    Ok(())
}

/// Normalizes an archive entry key by applying a prefix, trimming slashes,
/// and ensuring directory entries end with `/`.
///
/// Validates both the raw path and the final key against path traversal.
///
/// Returns `Ok(normalized_key)` or `Err(message)` if the path is unsafe.
pub fn normalize_extract_entry_key(path: &str, prefix: Option<&str>, is_dir: bool) -> Result<String, String> {
    validate_extract_relative_path(path)?;
    let path = path.trim_matches('/');
    let mut key = match prefix {
        Some(prefix) if !path.is_empty() => format!("{prefix}/{path}"),
        Some(prefix) => prefix.to_string(),
        None => path.to_string(),
    };

    if is_dir && !key.ends_with('/') {
        key.push('/');
    }

    validate_extract_relative_path(&key)?;

    Ok(key)
}

#[cfg(test)]
mod tests {
    use super::*;
    use proptest::prelude::*;

    #[test]
    fn encode_dir_object_ref_borrows_objects_and_encodes_directories() {
        let object = "prefix/object";
        let encoded = encode_dir_object_ref(object);
        assert!(matches!(encoded, Cow::Borrowed(value) if value == object));

        let encoded = encode_dir_object_ref("prefix/directory/");
        assert!(matches!(encoded, Cow::Owned(ref value) if value == "prefix/directory__XLDIR__"));
        assert_eq!(encode_dir_object("prefix/directory/"), encoded);
    }

    #[test]
    fn contains_dir_marker_matches_storage_decoding_rules() {
        for object in ["__XLDIR__", "__XLDIR__/", "prefix__XLDIR__", "dir/__XLDIR__/child"] {
            assert!(contains_dir_marker(object), "{object}");
        }
        for object in ["__XLDIR__", "prefix__XLDIR__"] {
            assert!(is_dir_object(object), "{object}");
        }
        assert!(!contains_dir_marker("ordinary/key"));
        assert!(!contains_dir_marker("xldir"));
        if cfg!(target_os = "windows") {
            assert!(contains_dir_marker("__xldir__"));
            assert!(contains_dir_marker("prefix__Xldir__/object"));
        } else {
            assert!(!contains_dir_marker("__xldir__"));
        }
    }

    #[test]
    fn fold_object_name_path_separators_folds_backslash_only_as_separator() {
        assert_eq!(fold_object_name_path_separators("a\\b\\c", true), "a/b/c");
        assert_eq!(fold_object_name_path_separators("a/b\\c", true), "a/b/c");
        // Empty segments collapse on disk, so these address `a/b` as well.
        assert_eq!(fold_object_name_path_separators("a\\\\b", true), "a/b");
        assert_eq!(fold_object_name_path_separators("a/\\b", true), "a/b");
        assert_eq!(fold_object_name_path_separators("\\a\\b", true), "a/b");
        assert_eq!(fold_object_name_path_separators("a\\b\\", true), "a/b");
        assert_eq!(fold_object_name_path_separators("a\\b__XLDIR__", true), "a/b__XLDIR__");
        assert!(matches!(fold_object_name_path_separators("a/b", true), Cow::Borrowed("a/b")));
        assert!(matches!(fold_object_name_path_separators("a\\b", false), Cow::Borrowed("a\\b")));
    }

    #[test]
    fn object_name_disk_identity_follows_platform_separator() {
        let expected = if cfg!(target_os = "windows") { "a/b" } else { "a\\b" };
        assert_eq!(object_name_disk_identity("a\\b"), expected);
        assert!(matches!(object_name_disk_identity("a/b"), Cow::Borrowed("a/b")));
    }

    #[test]
    fn test_trim_etag() {
        // Test with quoted ETag
        assert_eq!(trim_etag("\"abc123\""), "abc123");

        // Test with unquoted ETag
        assert_eq!(trim_etag("abc123"), "abc123");

        // Test with empty string
        assert_eq!(trim_etag(""), "");

        // Test with only quotes
        assert_eq!(trim_etag("\"\""), "");

        // Test with MD5 hash
        assert_eq!(trim_etag("\"2c7ab85a893283e98c931e9511add182\""), "2c7ab85a893283e98c931e9511add182");

        // Test with multipart ETag format
        assert_eq!(trim_etag("\"098f6bcd4621d373cade4e832627b4f6-2\""), "098f6bcd4621d373cade4e832627b4f6-2");
    }

    #[test]
    fn test_swar_path_needs_clean_and_join_boundaries() {
        for len in 8..=34 {
            let clean_bytes: Vec<u8> = (0..len)
                .map(|i| if i % 4 == 1 && i + 1 < len { b'/' } else { b'a' })
                .collect();
            assert!(!path_needs_clean(&clean_bytes), "clean path failed for len={len}");

            for pos in 0..(len - 1) {
                let mut doubled = vec![b'a'; len];
                doubled[pos] = b'/';
                doubled[pos + 1] = b'/';
                assert!(path_needs_clean(&doubled), "missed '//' at len={len}, pos={pos}");

                let mut dot_seg = vec![b'a'; len];
                dot_seg[pos] = b'/';
                dot_seg[pos + 1] = b'.';
                if pos + 2 < len {
                    dot_seg[pos + 2] = b'/';
                }
                assert!(path_needs_clean(&dot_seg), "missed '/.' at len={len}, pos={pos}");
            }
        }

        assert!(!path_needs_clean(b"/data/rustfs0/bucket/.hidden/xl.meta"));
        assert!(!path_needs_clean(b"/data/rustfs0/bucket/..hidden/xl.meta"));
        assert!(path_needs_clean(b"/data/rustfs0/bucket/./xl.meta"));
        assert!(path_needs_clean(b"/data/rustfs0/bucket/../xl.meta"));

        assert_eq!(
            path_join_buf(&["/data/rustfs0/", "bucket", "prefix/", "subdir/"]),
            "/data/rustfs0/bucket/prefix/subdir/"
        );
        assert_eq!(
            path_join_buf(&["/data/rustfs0/", "/bucket", "prefix/", "xl.meta"]),
            "/data/rustfs0/bucket/prefix/xl.meta"
        );
    }

    #[test]
    fn test_base_dir_from_prefix() {
        let a = "da/";
        // Test base_dir_from_prefix function
        let result = base_dir_from_prefix(a);
        assert!(!result.is_empty());
    }

    #[test]
    fn test_clean() {
        assert_eq!(clean(""), ".");
        assert_eq!(clean("abc"), "abc");
        assert_eq!(clean("abc/def"), "abc/def");
        assert_eq!(clean("a/b/c"), "a/b/c");
        assert_eq!(clean("."), ".");
        assert_eq!(clean(".."), "..");
        assert_eq!(clean("../.."), "../..");
        assert_eq!(clean("../../abc"), "../../abc");
        assert_eq!(clean("/abc"), "/abc");
        assert_eq!(clean("/"), "/");
        assert_eq!(clean("abc/"), "abc");
        assert_eq!(clean("abc/def/"), "abc/def");
        assert_eq!(clean("a/b/c/"), "a/b/c");
        assert_eq!(clean("./"), ".");
        assert_eq!(clean("../"), "..");
        assert_eq!(clean("../../"), "../..");
        assert_eq!(clean("/abc/"), "/abc");
        assert_eq!(clean("abc//def//ghi"), "abc/def/ghi");
        assert_eq!(clean("//abc"), "/abc");
        assert_eq!(clean("///abc"), "/abc");
        assert_eq!(clean("//abc//"), "/abc");
        assert_eq!(clean("abc//"), "abc");
        assert_eq!(clean("abc/./def"), "abc/def");
        assert_eq!(clean("/./abc/def"), "/abc/def");
        assert_eq!(clean("abc/."), "abc");
        assert_eq!(clean("abc/./../def"), "def");
        assert_eq!(clean("abc//./../def"), "def");
        assert_eq!(clean("abc/../../././../def"), "../../def");

        assert_eq!(clean("abc/def/ghi/../jkl"), "abc/def/jkl");
        assert_eq!(clean("abc/def/../ghi/../jkl"), "abc/jkl");
        assert_eq!(clean("abc/def/.."), "abc");
        assert_eq!(clean("abc/def/../.."), ".");
        assert_eq!(clean("/abc/def/../.."), "/");
        assert_eq!(clean("abc/def/../../.."), "..");
        assert_eq!(clean("/abc/def/../../.."), "/");
        assert_eq!(clean("abc/def/../../../ghi/jkl/../../../mno"), "../../mno");
    }

    #[test]
    fn test_path_needs_clean() {
        struct PathTest {
            path: &'static str,
            result: &'static str,
        }

        let cleantests = vec![
            // Already clean
            PathTest { path: "", result: "." },
            PathTest {
                path: "abc",
                result: "abc",
            },
            PathTest {
                path: "abc/def",
                result: "abc/def",
            },
            PathTest {
                path: "a/b/c",
                result: "a/b/c",
            },
            PathTest { path: ".", result: "." },
            PathTest {
                path: "..",
                result: "..",
            },
            PathTest {
                path: "../..",
                result: "../..",
            },
            PathTest {
                path: "../../abc",
                result: "../../abc",
            },
            PathTest {
                path: "/abc",
                result: "/abc",
            },
            PathTest {
                path: "/abc/def",
                result: "/abc/def",
            },
            PathTest { path: "/", result: "/" },
            // Remove trailing slash
            PathTest {
                path: "abc/",
                result: "abc",
            },
            PathTest {
                path: "abc/def/",
                result: "abc/def",
            },
            PathTest {
                path: "a/b/c/",
                result: "a/b/c",
            },
            PathTest { path: "./", result: "." },
            PathTest {
                path: "../",
                result: "..",
            },
            PathTest {
                path: "../../",
                result: "../..",
            },
            PathTest {
                path: "/abc/",
                result: "/abc",
            },
            // Remove doubled slash
            PathTest {
                path: "abc//def//ghi",
                result: "abc/def/ghi",
            },
            PathTest {
                path: "//abc",
                result: "/abc",
            },
            PathTest {
                path: "///abc",
                result: "/abc",
            },
            PathTest {
                path: "//abc//",
                result: "/abc",
            },
            PathTest {
                path: "abc//",
                result: "abc",
            },
            // Remove . elements
            PathTest {
                path: "abc/./def",
                result: "abc/def",
            },
            PathTest {
                path: "/./abc/def",
                result: "/abc/def",
            },
            PathTest {
                path: "abc/.",
                result: "abc",
            },
            // Remove .. elements
            PathTest {
                path: "abc/def/ghi/../jkl",
                result: "abc/def/jkl",
            },
            PathTest {
                path: "abc/def/../ghi/../jkl",
                result: "abc/jkl",
            },
            PathTest {
                path: "abc/def/..",
                result: "abc",
            },
            PathTest {
                path: "abc/def/../..",
                result: ".",
            },
            PathTest {
                path: "/abc/def/../..",
                result: "/",
            },
            PathTest {
                path: "abc/def/../../..",
                result: "..",
            },
            PathTest {
                path: "/abc/def/../../..",
                result: "/",
            },
            PathTest {
                path: "abc/def/../../../ghi/jkl/../../../mno",
                result: "../../mno",
            },
            // Combinations
            PathTest {
                path: "abc/./../def",
                result: "def",
            },
            PathTest {
                path: "abc//./../def",
                result: "def",
            },
            PathTest {
                path: "abc/../../././../def",
                result: "../../def",
            },
        ];

        for test in cleantests {
            let want = test.path != test.result;
            let got = path_needs_clean(test.path.as_bytes());
            if want && !got {
                panic!("input: {:?}, want {}, got {}", test.path, want, got);
            }

            assert_eq!(clean(test.path), test.result);
        }
    }

    #[test]
    fn test_path_join() {
        // Test empty input
        let result = path_join::<&str>(&[]);
        assert_eq!(result, PathBuf::from("."));

        // Test single path
        let result = path_join(&[PathBuf::from("abc")]);
        assert_eq!(result, PathBuf::from("abc"));

        // Test single absolute path
        let result = path_join(&[PathBuf::from("/abc")]);
        assert_eq!(result, PathBuf::from("/abc"));

        // Test multiple relative paths
        let result = path_join(&[PathBuf::from("a"), PathBuf::from("b"), PathBuf::from("c")]);
        assert_eq!(result, PathBuf::from("a/b/c"));

        // Test absolute path with relative paths
        let result = path_join(&[PathBuf::from("/a"), PathBuf::from("b"), PathBuf::from("c")]);
        assert_eq!(result, PathBuf::from("/a/b/c"));

        // Test paths with dots
        let result = path_join(&[PathBuf::from("a"), PathBuf::from("."), PathBuf::from("b")]);
        assert_eq!(result, PathBuf::from("a/b"));

        // Test paths with double dots
        let result = path_join(&[
            PathBuf::from("a"),
            PathBuf::from("b"),
            PathBuf::from(".."),
            PathBuf::from("c"),
        ]);
        assert_eq!(result, PathBuf::from("a/c"));

        // Test paths that need cleaning
        let result = path_join(&[PathBuf::from("a//b"), PathBuf::from("c")]);
        assert_eq!(result, PathBuf::from("a/b/c"));

        // Test trailing slash preservation
        let result = path_join(&[PathBuf::from("a"), PathBuf::from("b/")]);
        assert_eq!(result, PathBuf::from("a/b/"));

        // Test empty path in middle
        let result = path_join(&[PathBuf::from("a"), PathBuf::from(""), PathBuf::from("b")]);
        assert_eq!(result, PathBuf::from("a/b"));

        // Test multiple absolute paths (should concatenate)
        let result = path_join(&[PathBuf::from("/a"), PathBuf::from("/b"), PathBuf::from("c")]);
        assert_eq!(result, PathBuf::from("/a/b/c"));

        // Test complex case with various path elements
        let result = path_join(&[
            PathBuf::from("a"),
            PathBuf::from(".."),
            PathBuf::from("b"),
            PathBuf::from("."),
            PathBuf::from("c"),
        ]);
        assert_eq!(result, PathBuf::from("b/c"));
    }

    #[test]
    #[cfg(target_os = "windows")]
    fn test_windows_paths() {
        // Test clean with backslashes
        assert_eq!(clean("a\\b\\c"), "a/b/c");
        assert_eq!(clean("a\\b/c"), "a/b/c");
        assert_eq!(clean("a\\.\\b"), "a/b");
        assert_eq!(clean("a\\b\\..\\c"), "a/c");
        assert_eq!(clean("\\a\\b"), "/a/b");
        assert_eq!(clean("a\\\\b"), "a/b");

        // Test path_join with backslashes
        let result = path_join(&[PathBuf::from("a"), PathBuf::from("b\\c")]);
        assert_eq!(result, PathBuf::from("a/b/c"));

        // Test trailing backslash
        let result = path_join(&[PathBuf::from("a"), PathBuf::from("b\\")]);
        assert_eq!(result, PathBuf::from("a/b/"));

        // Test path_needs_clean
        assert!(path_needs_clean(b"a\\b"));

        // Test path_to_bucket_object_with_base_path
        let (bucket, object) = path_to_bucket_object_with_base_path("C:\\tmp", "C:\\tmp\\bucket\\object");
        assert_eq!(bucket, "bucket");
        assert_eq!(object, "object");

        let (bucket, object) = path_to_bucket_object_with_base_path("c:\\tmp", "C:\\tmp\\bucket\\object");
        assert_eq!(bucket, "bucket");
        assert_eq!(object, "object");
    }

    #[test]
    #[cfg(target_os = "windows")]
    fn test_path_to_bucket_object_with_base_path_handles_unicode_without_panicking() {
        let (bucket, object) = path_to_bucket_object_with_base_path(
            "D:\\Github\\rustfs\\target\\volumes\\test1",
            "s3-test-bucket/中文/日本語/한글-9cd5599a-f8eb-4e24-9df7-32ecd8d8ad1f",
        );

        assert_eq!(bucket, "s3-test-bucket");
        assert_eq!(object, "中文/日本語/한글-9cd5599a-f8eb-4e24-9df7-32ecd8d8ad1f");
    }

    proptest! {
        #[test]
        fn clean_is_idempotent(input in any::<String>()) {
            let once = clean(&input);
            let twice = clean(&once);
            prop_assert_eq!(twice, once);
        }

        #[test]
        fn clean_output_has_no_redundant_current_dir_or_empty_segments(input in any::<String>()) {
            let cleaned = clean(&input);

            prop_assert!(!cleaned.contains("//"), "clean output should not contain doubled separators");
            prop_assert!(!cleaned.contains("/./"), "clean output should not contain embedded current-dir segments");
            prop_assert!(!cleaned.ends_with("/."), "clean output should not end with a current-dir segment");

            if cleaned != "/" {
                prop_assert!(
                    !cleaned.ends_with('/') || cleaned.is_empty(),
                    "clean output should not preserve a trailing slash"
                );
            }
        }
    }

    #[test]
    fn test_validate_extract_relative_path_accepts_safe_paths() {
        assert!(validate_extract_relative_path("file.txt").is_ok());
        assert!(validate_extract_relative_path("dir/file.txt").is_ok());
        assert!(validate_extract_relative_path("a/b/c").is_ok());
        assert!(validate_extract_relative_path("").is_ok());
    }

    #[test]
    fn test_validate_extract_relative_path_rejects_traversal() {
        assert!(validate_extract_relative_path("../escape.txt").is_err());
        assert!(validate_extract_relative_path("dir/../../../escape.txt").is_err());
        assert!(validate_extract_relative_path("/absolute/path").is_err());
        assert!(validate_extract_relative_path("dir/..").is_err());
        assert!(validate_extract_relative_path("..").is_err());
    }

    #[test]
    fn test_normalize_extract_entry_key_basic() {
        assert_eq!(normalize_extract_entry_key("file.txt", None, false).unwrap(), "file.txt");
        assert_eq!(normalize_extract_entry_key("file.txt", Some("prefix"), false).unwrap(), "prefix/file.txt");
        assert_eq!(normalize_extract_entry_key("dir", None, true).unwrap(), "dir/");
        assert_eq!(normalize_extract_entry_key("", Some("prefix"), false).unwrap(), "prefix");
    }

    #[test]
    fn test_normalize_extract_entry_key_rejects_traversal() {
        assert!(normalize_extract_entry_key("../escape.txt", None, false).is_err());
        assert!(normalize_extract_entry_key("file.txt", Some("../bad"), false).is_err());
        assert!(normalize_extract_entry_key("/absolute", None, false).is_err());
    }

    #[test]
    fn unix_swar_path_helpers_match_std_path_across_boundaries() {
        for pad in 1..=20 {
            let prefix = "a".repeat(pad);
            let clean_cases = [
                format!("/{prefix}/bucket/object/xl.meta"),
                format!("/{prefix}/.rustfs.sys/tmp/uuid/part.1"),
                format!("/{prefix}/dir..name/..hidden/file...ext"),
                format!("{prefix}/relative/object.tar.gz"),
            ];
            for case in &clean_cases {
                let bytes = case.as_bytes();
                assert!(!unix_path_has_dotdot_segment(bytes), "clean case flagged dotdot: {case}");
                assert!(unix_is_canonical_ascii_path(bytes), "canonical case rejected: {case}");
            }

            let non_canonical_slash_cases = [
                format!("//{prefix}/bucket/object/xl.meta"),
                format!("/{prefix}//bucket/object/xl.meta"),
                format!("/{prefix}/bucket/object/"),
            ];
            for case in &non_canonical_slash_cases {
                assert!(
                    !unix_is_canonical_ascii_path(case.as_bytes()),
                    "non-canonical slash case accepted: {case}"
                );
            }

            let dot_cases = [
                format!("/{prefix}/./xl.meta"),
                format!("/{prefix}/bucket/."),
                format!("./{prefix}/bucket"),
                ".".to_string(),
            ];
            for case in &dot_cases {
                let bytes = case.as_bytes();
                assert!(!unix_path_has_dotdot_segment(bytes), "dot-only case flagged as dotdot: {case}");
                assert!(!unix_is_canonical_ascii_path(bytes), "dot case accepted as canonical: {case}");
            }

            let dotdot_cases = [
                format!("/{prefix}/../xl.meta"),
                format!("/{prefix}/bucket/.."),
                format!("../{prefix}/bucket"),
                "..".to_string(),
            ];
            for case in &dotdot_cases {
                let bytes = case.as_bytes();
                assert!(unix_path_has_dotdot_segment(bytes), "dotdot case missed by dotdot: {case}");
                assert!(!unix_is_canonical_ascii_path(bytes), "dotdot case accepted as canonical: {case}");
            }
        }

        let base = Path::new("/tmp/rustfs-disk1");
        let child = Path::new("/tmp/rustfs-disk1/bucket/prefix/xl.meta");
        let sibling = Path::new("/tmp/rustfs-disk10/bucket/prefix/xl.meta");
        assert!(unix_normalized_path_starts_with(child, base));
        assert!(!unix_normalized_path_starts_with(sibling, base));
        assert_eq!(unix_normalized_path_strip_prefix(child, base), Some(Path::new("bucket/prefix/xl.meta")));
        assert_eq!(unix_normalized_path_strip_prefix(base, base), Some(Path::new("")));
        assert_eq!(unix_normalized_path_strip_prefix(sibling, base), None);
        assert_eq!(unix_path_parent(child), Some(Path::new("/tmp/rustfs-disk1/bucket/prefix")));
        assert_eq!(unix_path_parent(Path::new("/")), None);
        assert_eq!(unix_path_parent(Path::new("/rootchild")), Some(Path::new("/")));
        assert_eq!(unix_path_parent(Path::new("relative")), Some(Path::new("")));
        assert_eq!(
            unix_split_parent_and_file_name(child),
            Some((Path::new("/tmp/rustfs-disk1/bucket/prefix"), std::ffi::OsStr::new("xl.meta")))
        );
        assert_eq!(
            unix_direct_child_file_name(child, Path::new("/tmp/rustfs-disk1/bucket/prefix")),
            Some(std::ffi::OsStr::new("xl.meta"))
        );
        assert_eq!(unix_direct_child_file_name(child, base), None);

        let proc_root = Path::new("/proc/self/fd/12/.");
        let proc_bucket = Path::new("/proc/self/fd/12/./bucket");
        let proc_obj = Path::new("/proc/self/fd/12/./bucket/prefix/xl.meta");
        assert!(unix_normalized_path_starts_with(proc_bucket, proc_root));
        assert!(unix_normalized_path_starts_with(proc_obj, proc_bucket));
        assert!(unix_normalized_path_starts_with(proc_obj, proc_root));
        assert_eq!(
            unix_normalized_path_strip_prefix(proc_obj, proc_root),
            Some(Path::new("bucket/prefix/xl.meta"))
        );
        assert_eq!(
            unix_normalized_path_strip_prefix(proc_obj, proc_bucket),
            Some(Path::new("prefix/xl.meta"))
        );
        assert_eq!(unix_path_parent(proc_obj), Some(Path::new("/proc/self/fd/12/./bucket/prefix")));
        assert_eq!(
            unix_direct_child_file_name(proc_obj, Path::new("/proc/self/fd/12/./bucket/prefix")),
            Some(std::ffi::OsStr::new("xl.meta"))
        );

        assert!(unix_is_canonical_ascii_path("bucket/对象-ключ-é/xl.meta".as_bytes()));
        assert!(unix_normalized_path_starts_with(
            Path::new("/data/rustfs/bucket/dir/xl.meta"),
            Path::new("/data/rustfs/bucket//dir")
        ));
        assert_eq!(
            unix_normalized_path_strip_prefix(Path::new("/a/b/"), Path::new("/a")),
            Some(Path::new("b"))
        );
    }

    #[test]
    fn path_containment_invariants_hold_on_boundary_and_traversal_inputs() {
        let dotdot_samples: &[&[u8]] = &[
            b"",
            b"/",
            b".",
            b"..",
            b"../a",
            b"a/..",
            b"a/../b",
            b"aaaaaaa/..",
            b"aaaaaaaa/..",
            b"aaaaaaa/../b",
            b"a..b/c..d/..hidden",
            b"/proc/self/fd/12/bucket/xl.meta",
        ];
        for sample in dotdot_samples {
            super::path_verification::assert_unix_dotdot_matches_reference(sample);
            super::path_verification::assert_canonical_ascii_path_invariants(sample);
        }

        let extract_samples = [
            "",
            "bucket/object.txt",
            "a..b/file.bin",
            "..",
            "../escape",
            "dir/../../escape",
            "dir\\..\\escape",
            "/etc/passwd",
            "a/b/..",
        ];
        for sample in extract_samples {
            super::path_verification::assert_validate_extract_relative_path_safety(sample);
        }

        let bases = ["/", "/a", "/a.b", "/data/bucket"];
        let paths = [
            "/",
            "/a",
            "/a/b",
            "/ab",
            "/a.b",
            "/a.b/c",
            "/a.bc",
            "/data/bucket/key",
            "/data/bucket2/key",
        ];
        for base in bases {
            for path in paths {
                super::path_verification::assert_normalized_path_starts_with_containment(Path::new(path), Path::new(base));
            }
        }
    }

    proptest! {
        #[test]
        fn prop_unix_swar_and_extract_path_containment_invariants(
            raw in prop::collection::vec(prop_oneof![Just(b'a'), Just(b'b'), Just(b'.'), Just(b'/'), Just(b'\\'), Just(b':'), any::<u8>()], 0..=24),
            ascii_path in "[a./\\\\:]{0,16}",
        ) {
            super::path_verification::assert_unix_dotdot_matches_reference(&raw);
            super::path_verification::assert_canonical_ascii_path_invariants(&raw);
            super::path_verification::assert_validate_extract_relative_path_safety(&ascii_path);

            let path = String::from_utf8_lossy(&raw);
            let invalid = Path::new(path.as_ref())
                .components()
                .any(|c| matches!(c, Component::Prefix(_) | Component::RootDir | Component::ParentDir))
                || path.split(['/', '\\']).any(|part| part == "..");
            prop_assert_eq!(validate_extract_relative_path(&path).is_err(), invalid);
        }
    }
}

#[cfg(any(test, kani))]
mod path_verification {
    use super::*;

    // Keep the reference scan linear so the verifier never unrolls nested iterator loops.
    fn has_component(path: &[u8], backslash_is_separator: bool, matches: impl Fn(&[u8]) -> bool) -> bool {
        let mut start = 0;
        for i in 0..=path.len() {
            if i == path.len() || path[i] == b'/' || (backslash_is_separator && path[i] == b'\\') {
                if matches(&path[start..i]) {
                    return true;
                }
                start = i + 1;
            }
        }
        false
    }

    pub(super) fn assert_unix_dotdot_matches_reference(path: &[u8]) {
        let swar = unix_path_has_dotdot_segment(path);
        let reference = has_component(path, false, |segment| segment == b"..");
        assert_eq!(swar, reference);
    }

    fn canonical_reference(path: &[u8]) -> bool {
        !path.is_empty()
            && (path.len() == 1 || !path.ends_with(b"/"))
            && !has_component(path, false, |segment| segment == b"." || segment == b"..")
            && !path.windows(2).any(|window| window == b"//")
    }

    pub(super) fn assert_canonical_ascii_path_invariants(path: &[u8]) {
        let canonical = unix_is_canonical_ascii_path(path);
        assert_eq!(canonical, canonical_reference(path));
        if canonical {
            assert!(!unix_path_has_dotdot_segment(path));
        }
    }

    pub(super) fn assert_validate_extract_relative_path_safety(path: &str) {
        if validate_extract_relative_path(path).is_ok() {
            assert!(!path.starts_with('/'));
            assert!(!has_component(path.as_bytes(), true, |segment| segment == b".."));
            assert!(!unix_path_has_dotdot_segment(path.as_bytes()));
        }
    }

    pub(super) fn assert_normalized_path_starts_with_containment(path: &Path, base: &Path) {
        let p = path.as_os_str().as_encoded_bytes();
        let b = base.as_os_str().as_encoded_bytes();
        if !p.starts_with(b"/") || !b.starts_with(b"/") {
            return;
        }
        if !canonical_reference(p) || !canonical_reference(b) {
            return;
        }
        if unix_normalized_path_starts_with(path, base) {
            assert!(b == b"/" || p == b || (p.len() > b.len() && &p[..b.len()] == b && p[b.len()] == b'/'));
        }
    }
}

#[cfg(kani)]
mod kani_proofs {
    use super::path_verification;

    #[kani::proof]
    #[kani::unwind(18)]
    fn verify_unix_path_has_dotdot_segment_matches_reference() {
        let buf: [u8; 10] = kani::any();
        let mut len = 0;
        while len <= buf.len() {
            path_verification::assert_unix_dotdot_matches_reference(&buf[..len]);
            len += 1;
        }
    }

    #[kani::proof]
    #[kani::unwind(18)]
    fn verify_unix_is_canonical_ascii_path_forbids_traversal_and_empty_segments() {
        let buf: [u8; 10] = kani::any();
        let mut len = 0;
        while len <= buf.len() {
            path_verification::assert_canonical_ascii_path_invariants(&buf[..len]);
            len += 1;
        }
    }

    #[kani::proof]
    #[kani::unwind(12)]
    fn verify_validate_extract_relative_path_blocks_traversal_and_root() {
        let raw: [u8; 6] = kani::any();
        let len: usize = kani::any();
        kani::assume(len <= raw.len());
        let mut ascii = [b'a'; 6];
        let mut i = 0;
        while i < len {
            ascii[i] = match raw[i] % 5 {
                0 => b'a',
                1 => b'.',
                2 => b'/',
                3 => b'\\',
                _ => b':',
            };
            i += 1;
        }
        let Ok(path) = std::str::from_utf8(&ascii[..len]) else {
            panic!("ASCII alphabet must be valid UTF-8");
        };
        path_verification::assert_validate_extract_relative_path_safety(path);
    }

    #[kani::proof]
    #[kani::unwind(12)]
    fn verify_unix_normalized_path_starts_with_enforces_segment_boundary() {
        let raw_base: [u8; 6] = kani::any();
        let base_len: usize = kani::any();
        kani::assume(base_len >= 1 && base_len <= raw_base.len());
        let raw_path: [u8; 8] = kani::any();
        let path_len: usize = kani::any();
        kani::assume(path_len >= 1 && path_len <= raw_path.len());

        let mut base = [b'/'; 6];
        let mut i = 1;
        while i < base_len {
            base[i] = match raw_base[i] % 4 {
                0 => b'a',
                1 => b'b',
                2 => b'/',
                _ => b'.',
            };
            i += 1;
        }

        let mut path = [b'/'; 8];
        let mut j = 1;
        while j < path_len {
            path[j] = match raw_path[j] % 4 {
                0 => b'a',
                1 => b'b',
                2 => b'/',
                _ => b'.',
            };
            j += 1;
        }

        let path = super::unix_bytes_to_path(&path[..path_len]).expect("valid ASCII");
        let base = super::unix_bytes_to_path(&base[..base_len]).expect("valid ASCII");
        path_verification::assert_normalized_path_starts_with_containment(path, base);
    }
}
