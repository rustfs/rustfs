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

//! The RPC secret file: its format, its value rules, and how it is read.
//!
//! ```json
//! {"version": 1, "signing": "<value>", "accept_only": "<value>", "phase": 1}
//! ```
//!
//! `accept_only` and `phase` are optional. `phase` is reserved for whoever
//! writes the file, to record which step of a replacement the file is in; it is
//! checked for its type and otherwise ignored. It is part of version 1 because
//! unknown fields are rejected: a field added later would make servers of an
//! earlier release refuse the file.

use crate::credentials::{RpcSecretSource, RpcSecrets};
use crate::{DEFAULT_ACCESS_KEY, DEFAULT_SECRET_KEY};
use serde::Deserialize;
use serde_json::error::Category;
use std::fmt;
use std::io::{ErrorKind, Read};
use std::path::{Path, PathBuf};

/// The only supported value of the `version` field.
const RPC_SECRET_FILE_VERSION: u64 = 1;
/// Upper bound on the size of the file, so a wrong path cannot make a server read without limit.
const RPC_SECRET_FILE_MAX_BYTES: usize = 4096;
/// Upper bound on the length of a secret value. Values are ASCII, so bytes and characters agree.
const RPC_SECRET_VALUE_MAX_LEN: usize = 128;

const FIELD_VERSION: &str = "version";
const FIELD_SIGNING: &str = "signing";
const FIELD_ACCEPT_ONLY: &str = "accept_only";

/// The reason given when the JSON document is not an object with exactly the
/// fields of the format, each of the right type.
const SCHEMA_MISMATCH: &str = "not an object with the expected fields";

/// Why an RPC secret file was rejected.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RpcSecretFileErrorKind {
    /// The path does not exist.
    Missing,
    /// The path cannot be opened/read, is not a regular file, or exceeds the size limit.
    Unreadable,
    /// The file is empty, not UTF-8, truncated, or malformed JSON.
    InvalidJson,
    /// The JSON root is not an object, or a field is unknown, duplicate, missing, or wrong-typed.
    InvalidSchema,
    /// The `version` field names a version this server does not support.
    UnsupportedVersion,
    /// A secret value fails the length, character, whitespace or distinctness rules, or is a
    /// built-in default credential.
    InvalidValue,
}

impl RpcSecretFileErrorKind {
    /// A stable, low-cardinality name for logs and metrics.
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Missing => "missing",
            Self::Unreadable => "unreadable",
            Self::InvalidJson => "invalid_json",
            Self::InvalidSchema => "invalid_schema",
            Self::UnsupportedVersion => "unsupported_version",
            Self::InvalidValue => "invalid_value",
        }
    }
}

/// A rejected RPC secret file.
///
/// It names a category, a compile-time constant reason, the known field it
/// concerns, and a position. It never carries anything read from the file, so
/// it is safe to log and to return.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct RpcSecretFileError {
    /// The category of the rejection.
    pub kind: RpcSecretFileErrorKind,
    /// Compile-time constant reason; never holds bytes read from the file.
    pub detail: &'static str,
    /// The field of the file format the rejection concerns, when it concerns one.
    pub field: Option<&'static str>,
    /// Line and column of a JSON syntax error, both starting at 1.
    pub position: Option<(usize, usize)>,
    /// The kind of the I/O error when the file could not be read.
    pub io_kind: Option<ErrorKind>,
}

impl RpcSecretFileError {
    fn new(kind: RpcSecretFileErrorKind, detail: &'static str) -> Self {
        Self {
            kind,
            detail,
            field: None,
            position: None,
            io_kind: None,
        }
    }

    fn field(kind: RpcSecretFileErrorKind, detail: &'static str, field: &'static str) -> Self {
        Self {
            field: Some(field),
            ..Self::new(kind, detail)
        }
    }

    fn io(error: &std::io::Error) -> Self {
        let kind = match error.kind() {
            ErrorKind::NotFound => RpcSecretFileErrorKind::Missing,
            _ => RpcSecretFileErrorKind::Unreadable,
        };
        Self {
            io_kind: Some(error.kind()),
            ..Self::new(kind, "")
        }
    }

    // The text of a `serde_json` error can quote the document, so only its
    // category and position are kept.
    fn json(error: &serde_json::Error) -> Self {
        let (kind, detail) = match error.classify() {
            Category::Eof => (RpcSecretFileErrorKind::InvalidJson, "truncated JSON"),
            Category::Data => (RpcSecretFileErrorKind::InvalidSchema, SCHEMA_MISMATCH),
            Category::Syntax | Category::Io => (RpcSecretFileErrorKind::InvalidJson, "malformed JSON"),
        };
        Self {
            position: Some((error.line(), error.column())),
            ..Self::new(kind, detail)
        }
    }
}

impl fmt::Display for RpcSecretFileError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.kind.as_str())?;
        if let Some(field) = self.field {
            write!(f, " in field {field}")?;
        }
        if !self.detail.is_empty() {
            write!(f, ": {}", self.detail)?;
        }
        if let Some((line, column)) = self.position {
            write!(f, " at line {line} column {column}")?;
        }
        if let Some(io_kind) = self.io_kind {
            write!(f, " ({io_kind})")?;
        }
        Ok(())
    }
}

impl std::error::Error for RpcSecretFileError {}

/// A configured RPC secret file that could not be used.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RpcSecretFileLoadError {
    /// The configured path.
    pub path: PathBuf,
    /// Why the file was rejected.
    pub error: RpcSecretFileError,
}

impl fmt::Display for RpcSecretFileLoadError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "RPC secret file {} rejected: {}", self.path.display(), self.error)
    }
}

impl std::error::Error for RpcSecretFileLoadError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        Some(&self.error)
    }
}

/// Wire format of the JSON RPC secret file.
///
/// `#[derive(Deserialize)]` with `deny_unknown_fields` rejects unknown fields,
/// repeated fields, missing required fields and wrong field types. It would
/// also accept an array of the values in field order, so
/// [`parse_rpc_secret_file`] rejects an array before it deserializes.
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct RawRpcSecretFile {
    version: u64,
    signing: String,
    #[serde(default)]
    accept_only: Option<String>,
    #[serde(default)]
    phase: Option<u64>,
}

/// Parse and validate the content of an RPC secret file.
///
/// This is the single definition of what a valid file is. It does no I/O and
/// reads no process state, so the same bytes always give the same answer.
pub(crate) fn parse_rpc_secret_file(bytes: &[u8]) -> Result<RpcSecrets, RpcSecretFileError> {
    use RpcSecretFileErrorKind as Kind;

    if bytes.len() > RPC_SECRET_FILE_MAX_BYTES {
        return Err(RpcSecretFileError::new(Kind::Unreadable, "file exceeds 4096 bytes"));
    }
    if bytes.iter().all(u8::is_ascii_whitespace) {
        return Err(RpcSecretFileError::new(Kind::InvalidJson, "file is empty"));
    }
    let text = std::str::from_utf8(bytes).map_err(|_| RpcSecretFileError::new(Kind::InvalidJson, "file is not UTF-8"))?;
    if text.trim_start().starts_with('[') {
        return Err(RpcSecretFileError::new(Kind::InvalidSchema, SCHEMA_MISMATCH));
    }
    let raw: RawRpcSecretFile = serde_json::from_str(text).map_err(|err| RpcSecretFileError::json(&err))?;

    if raw.version != RPC_SECRET_FILE_VERSION {
        return Err(RpcSecretFileError::field(
            Kind::UnsupportedVersion,
            "only version 1 is supported",
            FIELD_VERSION,
        ));
    }
    // `phase` belongs to whoever writes the file; only its type is checked by Deserialize.
    let _ = raw.phase;

    validate_rpc_secret_file_value(FIELD_SIGNING, &raw.signing)?;
    if let Some(accept_only) = &raw.accept_only {
        validate_rpc_secret_file_value(FIELD_ACCEPT_ONLY, accept_only)?;
        if *accept_only == raw.signing {
            return Err(RpcSecretFileError::field(
                Kind::InvalidValue,
                "must differ from signing",
                FIELD_ACCEPT_ONLY,
            ));
        }
    }

    Ok(RpcSecrets {
        signing: raw.signing,
        accept_only: raw.accept_only,
        source: RpcSecretSource::File,
    })
}

/// The rules for a secret value in the file. A value is used exactly as
/// written: it is rejected, never trimmed, so that whoever wrote the file and
/// the server always agree on its bytes.
///
/// There is no minimum length, so that the value a cluster already uses
/// through `RUSTFS_RPC_SECRET` can be written to the file. As there, the
/// built-in default credentials are refused.
fn validate_rpc_secret_file_value(field: &'static str, value: &str) -> Result<(), RpcSecretFileError> {
    let detail = if value.trim().is_empty() {
        "value is blank"
    } else if value.trim() != value {
        "value has surrounding whitespace"
    } else if !value.bytes().all(|byte| byte.is_ascii_graphic()) {
        "value must be printable non-space ASCII"
    } else if value == DEFAULT_ACCESS_KEY || value == DEFAULT_SECRET_KEY {
        "value is a built-in default credential"
    } else if value.len() > RPC_SECRET_VALUE_MAX_LEN {
        "value is longer than 128 bytes"
    } else {
        return Ok(());
    };
    Err(RpcSecretFileError::field(RpcSecretFileErrorKind::InvalidValue, detail, field))
}

/// Open the file at `path` for reading, following symlinks.
fn open_rpc_secret_file(path: &Path) -> std::io::Result<std::fs::File> {
    let mut options = std::fs::OpenOptions::new();
    options.read(true);
    // Opening a FIFO for reading waits for a writer. A non-blocking open returns at once, so
    // the caller can reject what is not a regular file instead of stalling the start. The
    // flag does not change how a regular file is read.
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        options.custom_flags(libc::O_NONBLOCK);
    }
    options.open(path)
}

/// Read the file at `path`, at most the supported size.
///
/// The file is opened by path, so a symlink is followed. A Kubernetes Secret
/// volume presents each file as a symlink into the current `..data` directory.
///
/// The file is opened once, and the regular-file check and the read both use
/// that handle. What is validated is therefore what is read, even when the
/// path is pointed at something else in between.
fn read_rpc_secret_file(path: &Path) -> Result<Vec<u8>, RpcSecretFileError> {
    let not_a_regular_file = || RpcSecretFileError::new(RpcSecretFileErrorKind::Unreadable, "not a regular file");
    // This first check only supplies the reason: some things that are not regular files cannot
    // be opened at all (a Unix socket, a directory on Windows), and none needs opening to be
    // refused. The check that the read relies on is the one on the opened file.
    if !std::fs::metadata(path).map_err(|err| RpcSecretFileError::io(&err))?.is_file() {
        return Err(not_a_regular_file());
    }
    let file = open_rpc_secret_file(path).map_err(|err| RpcSecretFileError::io(&err))?;
    if !file.metadata().map_err(|err| RpcSecretFileError::io(&err))?.is_file() {
        return Err(not_a_regular_file());
    }
    let mut bytes = Vec::new();
    // One byte more than the limit is enough to tell that the file is too large.
    let limit = u64::try_from(RPC_SECRET_FILE_MAX_BYTES).unwrap_or(u64::MAX).saturating_add(1);
    file.take(limit)
        .read_to_end(&mut bytes)
        .map_err(|err| RpcSecretFileError::io(&err))?;
    if bytes.len() > RPC_SECRET_FILE_MAX_BYTES {
        return Err(RpcSecretFileError::new(RpcSecretFileErrorKind::Unreadable, "file exceeds 4096 bytes"));
    }
    Ok(bytes)
}

/// Read, parse and validate the RPC secret file at `path`.
pub(crate) fn load_rpc_secret_file(path: &Path) -> Result<RpcSecrets, RpcSecretFileLoadError> {
    read_rpc_secret_file(path)
        .and_then(|bytes| parse_rpc_secret_file(&bytes))
        .map_err(|error| RpcSecretFileLoadError {
            path: path.to_path_buf(),
            error,
        })
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;
    use std::sync::atomic::{AtomicU64, Ordering};

    pub(crate) const SIGNING: &str = "file-signing-secret-0123456789abcdef";
    pub(crate) const ACCEPT_ONLY: &str = "file-accept-only-secret-0123456789ab";

    /// A directory under the system temporary directory, removed on drop.
    pub(crate) struct TestDir(PathBuf);

    impl TestDir {
        pub(crate) fn new() -> Self {
            static NEXT: AtomicU64 = AtomicU64::new(0);
            let path = std::env::temp_dir().join(format!(
                "rustfs-rpc-secret-file-test-{}-{}",
                std::process::id(),
                NEXT.fetch_add(1, Ordering::Relaxed)
            ));
            std::fs::create_dir_all(&path).expect("create test directory");
            Self(path)
        }

        pub(crate) fn path(&self) -> &Path {
            &self.0
        }

        pub(crate) fn write(&self, name: &str, content: &str) -> PathBuf {
            let path = self.0.join(name);
            std::fs::write(&path, content).expect("write test file");
            path
        }
    }

    impl Drop for TestDir {
        fn drop(&mut self) {
            let _ = std::fs::remove_dir_all(&self.0);
        }
    }

    pub(crate) fn file_content(signing: &str, accept_only: Option<&str>) -> String {
        match accept_only {
            Some(accept_only) => format!(r#"{{"version":1,"signing":"{signing}","accept_only":"{accept_only}"}}"#),
            None => format!(r#"{{"version":1,"signing":"{signing}"}}"#),
        }
    }

    fn parse(content: &str) -> Result<RpcSecrets, RpcSecretFileError> {
        parse_rpc_secret_file(content.as_bytes())
    }

    fn rejection(content: &str) -> (RpcSecretFileErrorKind, &'static str, Option<&'static str>) {
        let error = parse(content).expect_err("content must be rejected");
        (error.kind, error.detail, error.field)
    }

    #[test]
    fn valid_file_without_accept_only_value_has_one_verification_secret() {
        for content in [
            file_content(SIGNING, None),
            format!(r#"{{"version":1,"signing":"{SIGNING}","accept_only":null}}"#),
            format!("\n  {{ \"signing\" : \"{SIGNING}\",\n  \"version\" : 1 }}\n"),
        ] {
            let secrets = parse(&content).expect("valid file");
            assert_eq!(secrets.signing, SIGNING);
            assert_eq!(secrets.accept_only, None);
            assert_eq!(secrets.source, RpcSecretSource::File);
            assert_eq!(secrets.verification(), [SIGNING]);
        }
    }

    #[test]
    fn valid_file_with_accept_only_value_signs_with_the_signing_value_only() {
        let secrets = parse(&file_content(SIGNING, Some(ACCEPT_ONLY))).expect("valid file");
        assert_eq!(secrets.signing, SIGNING);
        assert_eq!(secrets.accept_only.as_deref(), Some(ACCEPT_ONLY));
        assert_eq!(secrets.verification(), [SIGNING, ACCEPT_ONLY]);

        // The roles follow the field names, not the order in the file.
        let swapped = parse(&file_content(ACCEPT_ONLY, Some(SIGNING))).expect("valid file");
        assert_eq!(swapped.signing, ACCEPT_ONLY);
        assert_eq!(swapped.verification(), [ACCEPT_ONLY, SIGNING]);
    }

    #[test]
    fn values_are_used_exactly_as_written_from_one_byte_to_the_length_limit() {
        // No minimum length: the value a cluster already uses through
        // `RUSTFS_RPC_SECRET` must be usable in the file, in either role.
        for len in [1, 17, RPC_SECRET_VALUE_MAX_LEN] {
            let value: String = "!~".chars().cycle().take(len).collect();
            assert_eq!(parse(&file_content(&value, None)).expect("valid length").signing, value);
            let secrets = parse(&file_content(SIGNING, Some(&value))).expect("valid length");
            assert_eq!(secrets.accept_only.as_deref(), Some(value.as_str()));
        }
    }

    #[test]
    fn phase_is_checked_for_its_type_and_otherwise_ignored() {
        let without_phase = parse(&file_content(SIGNING, Some(ACCEPT_ONLY))).expect("valid file");
        for phase in ["0", "1", "3", "18446744073709551615", "null"] {
            let content = format!(r#"{{"version":1,"signing":"{SIGNING}","accept_only":"{ACCEPT_ONLY}","phase":{phase}}}"#);
            let secrets = parse(&content).expect("phase must be accepted");
            assert_eq!(secrets.signing, without_phase.signing);
            assert_eq!(secrets.accept_only, without_phase.accept_only);
        }
        for phase in ["-1", "1.5", "1.0", "\"1\"", "true", "[1]", "{}"] {
            let content = format!(r#"{{"version":1,"signing":"{SIGNING}","phase":{phase}}}"#);
            assert_eq!(rejection(&content), (RpcSecretFileErrorKind::InvalidSchema, SCHEMA_MISMATCH, None));
        }
    }

    #[test]
    fn empty_truncated_and_non_json_files_are_rejected() {
        use RpcSecretFileErrorKind as Kind;

        for content in ["", " ", "\n\t \n"] {
            assert_eq!(rejection(content), (Kind::InvalidJson, "file is empty", None));
        }
        let valid = file_content(SIGNING, Some(ACCEPT_ONLY));
        for cut in [1, 12, valid.len() / 2, valid.len() - 1] {
            assert_eq!(rejection(&valid[..cut]), (Kind::InvalidJson, "truncated JSON", None), "cut at {cut}");
        }
        for content in [
            "not json",
            "version: 1\nsigning: value\n",
            SIGNING,
            &format!("{valid} trailing"),
            &format!("{valid}{valid}"),
            &format!("\u{feff}{valid}"),
            "{'version': 1}",
        ] {
            assert_eq!(rejection(content), (Kind::InvalidJson, "malformed JSON", None));
        }
        // An array of the values in field order is not the format either.
        let arrays = [
            format!("[1,\"{SIGNING}\"]"),
            format!("[1,\"{SIGNING}\",\"{ACCEPT_ONLY}\"]"),
            format!("\n [1,\"{SIGNING}\",\"{ACCEPT_ONLY}\",1]"),
        ];
        for content in arrays.iter().map(String::as_str) {
            assert_eq!(rejection(content), (Kind::InvalidSchema, SCHEMA_MISMATCH, None), "{content:?}");
        }
        for content in ["[]", "1", "null", "true", &format!("\"{SIGNING}\""), &format!("[{valid}]")] {
            assert_eq!(rejection(content), (Kind::InvalidSchema, SCHEMA_MISMATCH, None));
        }
        let err = parse_rpc_secret_file(&[b'{', 0xff, b'}']).expect_err("not UTF-8");
        assert_eq!((err.kind, err.detail), (Kind::InvalidJson, "file is not UTF-8"));
    }

    #[test]
    fn syntax_errors_report_a_position() {
        let error = parse("{\n  \"version\": 1,\n  \"signing\": oops\n}").expect_err("syntax error");
        assert_eq!(error.kind, RpcSecretFileErrorKind::InvalidJson);
        assert_eq!(error.position, Some((3, 14)));
        assert_eq!(error.to_string(), "invalid_json: malformed JSON at line 3 column 14");
    }

    #[test]
    fn version_must_be_present_and_supported() {
        use RpcSecretFileErrorKind as Kind;

        let with_version = |version: &str| format!(r#"{{"version":{version},"signing":"{SIGNING}"}}"#);
        assert_eq!(
            rejection(&format!(r#"{{"signing":"{SIGNING}"}}"#)),
            (Kind::InvalidSchema, SCHEMA_MISMATCH, None)
        );
        for version in ["0", "2", "18446744073709551615"] {
            assert_eq!(
                rejection(&with_version(version)),
                (Kind::UnsupportedVersion, "only version 1 is supported", Some(FIELD_VERSION))
            );
        }
        for version in ["\"1\"", "1.0", "-1", "null", "true", "[1]"] {
            assert_eq!(rejection(&with_version(version)), (Kind::InvalidSchema, SCHEMA_MISMATCH, None));
        }
    }

    #[test]
    fn unknown_duplicate_and_missing_fields_are_rejected() {
        use RpcSecretFileErrorKind as Kind;

        for content in [
            format!(r#"{{"version":1,"signing":"{SIGNING}","acceptonly":"{ACCEPT_ONLY}"}}"#),
            format!(r#"{{"version":1,"signing":"{SIGNING}","Signing":"{ACCEPT_ONLY}"}}"#),
            format!(r#"{{"version":1,"signing":"{SIGNING}","comment":"rotation"}}"#),
            format!(r#"{{"version":1,"signing":"{SIGNING}","":1}}"#),
            format!(r#"{{"version":1,"signing":"{SIGNING}","signing":"{ACCEPT_ONLY}"}}"#),
            format!(r#"{{"version":1,"version":1,"signing":"{SIGNING}"}}"#),
            // A repeated optional field is rejected even when its first value is null.
            format!(r#"{{"version":1,"signing":"{SIGNING}","accept_only":null,"accept_only":"{ACCEPT_ONLY}"}}"#),
            r#"{"version":1}"#.to_string(),
            format!(r#"{{"version":1,"accept_only":"{ACCEPT_ONLY}"}}"#),
            "{}".to_string(),
        ] {
            assert_eq!(rejection(&content), (Kind::InvalidSchema, SCHEMA_MISMATCH, None));
        }
    }

    #[test]
    fn values_of_the_wrong_type_are_rejected() {
        use RpcSecretFileErrorKind as Kind;

        for value in ["null", "1", "true", "[]", "{}", &format!("[\"{SIGNING}\"]")] {
            assert_eq!(
                rejection(&format!(r#"{{"version":1,"signing":{value}}}"#)),
                (Kind::InvalidSchema, SCHEMA_MISMATCH, None)
            );
        }
        for value in ["1", "false", "[]", "{}", &format!("{{\"value\":\"{ACCEPT_ONLY}\"}}")] {
            assert_eq!(
                rejection(&format!(r#"{{"version":1,"signing":"{SIGNING}","accept_only":{value}}}"#)),
                (Kind::InvalidSchema, SCHEMA_MISMATCH, None)
            );
        }
    }

    #[test]
    fn malformed_and_default_values_are_rejected_in_either_role() {
        use RpcSecretFileErrorKind as Kind;

        let too_long = "a".repeat(RPC_SECRET_VALUE_MAX_LEN + 1);
        let cases = [
            ("", "value is blank"),
            ("   ", "value is blank"),
            ("\\t\\n", "value is blank"),
            (too_long.as_str(), "value is longer than 128 bytes"),
            (" file-signing-secret-0123456789abcdef", "value has surrounding whitespace"),
            ("file-signing-secret-0123456789abcdef ", "value has surrounding whitespace"),
            ("file-signing-secret-0123456789abcdef\\n", "value has surrounding whitespace"),
            ("\\tfile-signing-secret-0123456789abcdef", "value has surrounding whitespace"),
            ("file-signing secret-0123456789abcdef", "value must be printable non-space ASCII"),
            ("file-signing-secret-0123456789abcde\\u0000f", "value must be printable non-space ASCII"),
            ("file-signing-secret-0123456789abcde\\u007ff", "value must be printable non-space ASCII"),
            ("file-signing-secret-0123456789abcd\u{e9}f", "value must be printable non-space ASCII"),
            ("file-signing-secret-0123456789abc\u{1f511}", "value must be printable non-space ASCII"),
            // The built-in default credentials are refused, as `RUSTFS_RPC_SECRET` refuses them.
            (crate::DEFAULT_SECRET_KEY, "value is a built-in default credential"),
            (crate::DEFAULT_ACCESS_KEY, "value is a built-in default credential"),
        ];
        for (value, detail) in cases {
            assert_eq!(
                rejection(&format!(r#"{{"version":1,"signing":"{value}"}}"#)),
                (Kind::InvalidValue, detail, Some(FIELD_SIGNING)),
                "signing value {value:?}"
            );
            assert_eq!(
                rejection(&format!(r#"{{"version":1,"signing":"{SIGNING}","accept_only":"{value}"}}"#)),
                (Kind::InvalidValue, detail, Some(FIELD_ACCEPT_ONLY)),
                "accept-only value {value:?}"
            );
        }
    }

    #[test]
    fn accept_only_value_equal_to_the_signing_value_is_rejected() {
        assert_eq!(
            rejection(&file_content(SIGNING, Some(SIGNING))),
            (RpcSecretFileErrorKind::InvalidValue, "must differ from signing", Some(FIELD_ACCEPT_ONLY))
        );
    }

    #[test]
    fn oversized_content_is_rejected_before_it_is_parsed() {
        let valid = file_content(SIGNING, None);
        let at_limit = format!("{valid}{}", " ".repeat(RPC_SECRET_FILE_MAX_BYTES - valid.len()));
        assert_eq!(at_limit.len(), RPC_SECRET_FILE_MAX_BYTES);
        parse(&at_limit).expect("content at the limit is accepted");
        assert_eq!(
            rejection(&format!("{at_limit} ")),
            (RpcSecretFileErrorKind::Unreadable, "file exceeds 4096 bytes", None)
        );
    }

    #[test]
    fn no_rejection_repeats_anything_from_the_file() {
        const MARKER: &str = "LEAK-CANARY";
        let value = format!("{MARKER}-0123456789abcdef0123456789abcdef");
        let long_value = format!("{MARKER}{}", "a".repeat(RPC_SECRET_VALUE_MAX_LEN));
        let contents = [
            // A value where a field name belongs, and the reverse.
            format!(r#"{{"version":1,"{value}":"signing"}}"#),
            format!(r#"{{"version":"{value}","signing":"{value}"}}"#),
            format!(r#"{{"version":1,"signing":["{value}"]}}"#),
            format!(r#"{{"version":1,"signing":"{value}","accept_only":{{"{MARKER}":"{value}"}}}}"#),
            format!(r#"{{"version":1,"signing":"{value}","phase":"{MARKER}"}}"#),
            format!(r#"{{"version":2,"signing":"{value}"}}"#),
            format!(r#"{{"version":1,"signing":"{value}","signing":"{value}"}}"#),
            format!(r#"{{"version":1,"signing":"{value}","accept_only":"{value}"}}"#),
            format!(r#"{{"version":1,"signing":" {value}"}}"#),
            format!(r#"{{"version":1,"signing":"{value} {MARKER}"}}"#),
            format!(r#"{{"version":1,"signing":"{long_value}"}}"#),
            format!(r#"{{"version":1,"signing":"{value}""#),
            format!(r#"{{"version":1,"signing":"{value}"}} {MARKER}"#),
            format!(r#"{{"version":1,"signing":{MARKER}}}"#),
            format!(r#"["{value}"]"#),
            format!(r#""{value}""#),
            value.clone(),
            format!("{value}{}", "a".repeat(RPC_SECRET_FILE_MAX_BYTES)),
        ];
        for content in contents {
            let error = parse(&content).expect_err("content must be rejected");
            let load_error = RpcSecretFileLoadError {
                path: PathBuf::from("/etc/rustfs/rpc-secret.json"),
                error,
            };
            for text in [
                error.to_string(),
                format!("{error:?}"),
                load_error.to_string(),
                format!("{load_error:?}"),
            ] {
                assert!(!text.contains(MARKER), "rejection text must not repeat file content: {text}");
                assert!(!text.contains("0123456789abcdef"), "rejection text must not repeat file content: {text}");
            }
        }
    }

    #[test]
    fn rejection_text_names_the_category_the_field_and_the_path() {
        let error = parse(r#"{"version":1,"signing":" padded"}"#).expect_err("padded value");
        assert_eq!(error.to_string(), "invalid_value in field signing: value has surrounding whitespace");
        let load_error = RpcSecretFileLoadError {
            path: PathBuf::from("/etc/rustfs/rpc-secret.json"),
            error,
        };
        assert_eq!(
            load_error.to_string(),
            "RPC secret file /etc/rustfs/rpc-secret.json rejected: invalid_value in field signing: value has surrounding whitespace"
        );
    }

    #[test]
    fn file_is_loaded_from_a_regular_path() {
        let dir = TestDir::new();
        let path = dir.write("rpc-secret.json", &file_content(SIGNING, Some(ACCEPT_ONLY)));
        let secrets = load_rpc_secret_file(&path).expect("valid file");
        assert_eq!(secrets.verification(), [SIGNING, ACCEPT_ONLY]);
    }

    #[test]
    fn missing_and_unreadable_files_are_rejected_with_the_path() {
        use RpcSecretFileErrorKind as Kind;

        let dir = TestDir::new();
        let missing = dir.path().join("absent.json");
        let error = load_rpc_secret_file(&missing).expect_err("missing file");
        assert_eq!(error.path, missing);
        assert_eq!(error.error.kind, Kind::Missing);
        assert_eq!(error.error.io_kind, Some(ErrorKind::NotFound));

        // A directory where the file is expected.
        let dir_err = load_rpc_secret_file(dir.path()).expect_err("directory").error;
        assert_eq!((dir_err.kind, dir_err.detail), (Kind::Unreadable, "not a regular file"));

        // A path below a regular file cannot be opened.
        #[cfg(unix)]
        {
            let file = dir.write("rpc-secret.json", &file_content(SIGNING, None));
            let below_file = file.join("rpc-secret.json");
            assert_eq!(load_rpc_secret_file(&below_file).expect_err("below a file").error.kind, Kind::Unreadable);
        }
    }

    #[cfg(unix)]
    #[test]
    fn file_without_read_permission_is_rejected() {
        use std::os::unix::fs::PermissionsExt;

        let dir = TestDir::new();
        let path = dir.write("rpc-secret.json", &file_content(SIGNING, None));
        std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o000)).expect("drop permissions");
        if std::fs::File::open(&path).is_ok() {
            // A privileged user reads the file regardless of its mode.
            return;
        }
        let error = load_rpc_secret_file(&path).expect_err("unreadable file");
        assert_eq!(error.error.kind, RpcSecretFileErrorKind::Unreadable);
        assert_eq!(error.error.io_kind, Some(ErrorKind::PermissionDenied));
    }

    /// The path is a symlink that is switched between a regular file and a FIFO
    /// while the loader runs. Whatever the path names when it is opened is what
    /// is checked and read, so every load returns the secrets or the rejection
    /// and none waits on the FIFO.
    #[cfg(unix)]
    #[test]
    fn symlink_switched_to_a_fifo_while_loading_never_blocks_the_loader() {
        use std::os::unix::fs::symlink;
        use std::sync::Arc;
        use std::sync::atomic::AtomicBool;

        let dir = TestDir::new();
        let file = dir.write("rpc-secret.json", &file_content(SIGNING, None));
        let fifo = dir.path().join("rpc-secret.fifo");
        let status = std::process::Command::new("mkfifo").arg(&fifo).status().expect("run mkfifo");
        assert!(status.success(), "mkfifo must succeed");
        let link = dir.path().join("link.json");
        symlink(&file, &link).expect("link to the file");

        let stop = Arc::new(AtomicBool::new(false));
        let switcher = {
            let (stop, link, staged) = (Arc::clone(&stop), link.clone(), dir.path().join("staged"));
            std::thread::spawn(move || {
                while !stop.load(Ordering::Relaxed) {
                    for target in [&fifo, &file] {
                        symlink(target, &staged).expect("stage the link");
                        std::fs::rename(&staged, &link).expect("switch the link");
                    }
                }
            })
        };
        let (sender, receiver) = std::sync::mpsc::channel();
        std::thread::spawn(move || {
            let outcomes: Vec<_> = (0..10_000).map(|_| load_rpc_secret_file(&link)).collect();
            let _ = sender.send(outcomes);
        });
        let outcomes = receiver.recv_timeout(std::time::Duration::from_secs(30));
        stop.store(true, Ordering::Relaxed);
        switcher.join().expect("switcher thread");

        for outcome in outcomes.expect("no load may wait on the FIFO") {
            match outcome {
                Ok(secrets) => assert_eq!(secrets.verification(), [SIGNING]),
                Err(error) => assert_eq!(
                    (error.error.kind, error.error.detail),
                    (RpcSecretFileErrorKind::Unreadable, "not a regular file")
                ),
            }
        }
    }

    #[test]
    fn oversized_file_is_rejected_without_reading_all_of_it() {
        let dir = TestDir::new();
        let content = format!("{}{}", file_content(SIGNING, None), " ".repeat(RPC_SECRET_FILE_MAX_BYTES * 4));
        let path = dir.write("rpc-secret.json", &content);
        let oversized_err = read_rpc_secret_file(&path).expect_err("oversized file");
        assert_eq!(
            (oversized_err.kind, oversized_err.detail),
            (RpcSecretFileErrorKind::Unreadable, "file exceeds 4096 bytes")
        );
    }

    /// A Kubernetes Secret volume: the file is a symlink into `..data`, which
    /// is itself a symlink to the directory of the current generation.
    #[cfg(unix)]
    #[test]
    fn file_is_read_through_a_kubernetes_secret_volume_symlink_chain() {
        use std::os::unix::fs::symlink;

        let dir = TestDir::new();
        let generation = dir.path().join("..2026_01_01_00_00_00.0000000001");
        std::fs::create_dir(&generation).expect("create generation");
        std::fs::write(generation.join("rpc-secret.json"), file_content(SIGNING, Some(ACCEPT_ONLY))).expect("write secret");
        symlink("..2026_01_01_00_00_00.0000000001", dir.path().join("..data")).expect("link ..data");
        symlink("..data/rpc-secret.json", dir.path().join("rpc-secret.json")).expect("link projected file");

        let secrets = load_rpc_secret_file(&dir.path().join("rpc-secret.json")).expect("projected file");
        assert_eq!(secrets.verification(), [SIGNING, ACCEPT_ONLY]);

        // A dangling projection is a missing file, not a different one.
        std::fs::remove_file(generation.join("rpc-secret.json")).expect("remove secret");
        let error = load_rpc_secret_file(&dir.path().join("rpc-secret.json")).expect_err("dangling link");
        assert_eq!(error.error.kind, RpcSecretFileErrorKind::Missing);
    }
}
