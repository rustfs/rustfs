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

//! What one stack answered, and how two answers are compared.
//!
//! An [`Observation`] keeps only what a client acts on: the HTTP status, the S3 error code, the
//! allowlisted response headers and a few typed fields decoded from the response. The error
//! message is kept for diagnostics and never compared: message wording is judged by the wire
//! corpus, not here. The comparator is pure so it can be tested without a server.

use serde::Serialize;
use sha2::{Digest, Sha256};
use std::collections::{BTreeMap, BTreeSet};
use std::path::{Path, PathBuf};

/// Response headers compared exactly (after [`normalized_header_value`]).
const HEADER_ALLOWLIST: [&str; 7] = [
    "content-type",
    "x-amz-version-id",
    "etag",
    "x-amz-delete-marker",
    "content-range",
    "accept-ranges",
    "x-amz-request-charged",
];

/// Every response header with this prefix is compared as well.
const HEADER_ALLOWLIST_PREFIX: &str = "x-amz-server-side-encryption";

/// Placeholder for a field one side did not send.
const ABSENT: &str = "<absent>";

/// The lowercase header name if the comparator looks at this header.
pub(crate) fn compared_header(name: &str) -> Option<String> {
    let name = name.to_ascii_lowercase();
    (HEADER_ALLOWLIST.contains(&name.as_str()) || name.starts_with(HEADER_ALLOWLIST_PREFIX)).then_some(name)
}

/// A version ID is minted per process, so its value never matches across two servers; only
/// whether it is the literal `null` (an unversioned write) carries meaning.
fn normalized_header_value(name: &str, value: &str) -> String {
    if name == "x-amz-version-id" && !value.is_empty() && value != "null" {
        "<version-id>".to_owned()
    } else {
        value.to_owned()
    }
}

/// One request's outcome as a client sees it.
#[derive(Clone, Debug, Serialize)]
pub(crate) struct Observation {
    /// The S3 operation, named as in the `s3s::S3` trait (`GetObject`).
    pub op: &'static str,
    /// Which request of the script this was (`normal`, `negative`, or a setup label).
    pub case: &'static str,
    /// HTTP status; 0 when no response arrived.
    pub status: u16,
    /// The S3 error code, or the SDK's error kind when there was no service error.
    pub error_code: Option<String>,
    /// Allowlisted headers only, lowercase names, normalized values.
    pub headers: BTreeMap<String, String>,
    /// Captured before SDK response interceptors can rewrite the response.
    #[serde(skip)]
    pub(super) wire_head: Option<WireHead>,
    /// Typed values decoded from the response body, never free text.
    pub fields: BTreeMap<String, String>,
    /// Diagnostic only; never compared.
    #[serde(skip)]
    pub message: Option<String>,
}

impl Observation {
    /// Builds an observation, keeping only the allowlisted headers.
    pub(crate) fn new<'h>(
        op: &'static str,
        case: &'static str,
        status: u16,
        error_code: Option<String>,
        headers: impl IntoIterator<Item = (&'h str, &'h str)>,
    ) -> Self {
        let headers = headers
            .into_iter()
            .filter_map(|(name, value)| {
                let name = compared_header(name)?;
                let value = normalized_header_value(&name, value);
                Some((name, value))
            })
            .collect();
        Self {
            op,
            case,
            status,
            error_code,
            headers,
            wire_head: None,
            fields: BTreeMap::new(),
            message: None,
        }
    }

    pub(crate) fn with_field(mut self, name: &str, value: impl Into<String>) -> Self {
        self.fields.insert(name.to_owned(), value.into());
        self
    }

    pub(crate) fn is_success(&self) -> bool {
        (200..300).contains(&self.status)
    }
}

/// One field on which the two stacks answered differently.
#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub(crate) struct Difference {
    pub op: String,
    pub case: String,
    pub field: String,
    pub a: String,
    pub b: String,
}

/// Whether side A is the same binary under test or a pinned released reference binary.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum ComparisonMode {
    SameBinary,
    Reference,
}

/// A maintainer-signed behavior change between a released reference binary (side A) and the
/// current candidate binary (side B).
///
/// Exemptions apply only in [`ComparisonMode::Reference`] and must match the exact
/// `(op, case, field, a, b)` tuple with no other unruled difference on the same `(op, case)`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct AcceptedChange {
    pub op: &'static str,
    pub case: &'static str,
    pub field: &'static str,
    pub reference_value: &'static str,
    pub candidate_value: &'static str,
    pub ruling: &'static str,
}

impl AcceptedChange {
    pub(crate) fn matches(&self, diff: &Difference) -> bool {
        diff.op == self.op
            && diff.case == self.case
            && diff.field == self.field
            && diff.a == self.reference_value
            && diff.b == self.candidate_value
    }
}

/// Maintainer-signed accepted differences for external reference-binary parity runs.
pub(crate) const ACCEPTED_REFERENCE_CHANGES: &[AcceptedChange] = &[
    // Signed off in rustfs/backlog#2684#issuecomment-7163283798:
    // Commit 8f81762a6 aligned PutBucketPolicy on malformed JSON with AWS S3 (`400 MalformedPolicy`)
    // instead of official 1.0.5's `400 InvalidArgument`.
    AcceptedChange {
        op: "PutBucketPolicy",
        case: "negative",
        field: "error_code",
        reference_value: "InvalidArgument",
        candidate_value: "MalformedPolicy",
        ruling: "rustfs/backlog#2684#issuecomment-7163283798 (commit 8f81762a6)",
    },
    // 1.0.5 reference drift: behavior intentionally changed on main after 1.0.5 was released.
    // Each ruling cites the merged change that introduced the candidate behavior.
    AcceptedChange {
        op: "CreateMultipartUpload",
        case: "copy-target",
        field: "header.x-amz-version-id",
        reference_value: "<absent>",
        candidate_value: "<version-id>",
        ruling: "1.0.5 drift: CreateMultipartUpload reports version id (#10604, a6bdaa1ae)",
    },
    AcceptedChange {
        op: "CreateMultipartUpload",
        case: "normal",
        field: "header.x-amz-version-id",
        reference_value: "<absent>",
        candidate_value: "<version-id>",
        ruling: "1.0.5 drift: CreateMultipartUpload reports version id (#10604, a6bdaa1ae)",
    },
    AcceptedChange {
        op: "GetBucketPolicy",
        case: "normal",
        field: "header.content-type",
        reference_value: "<absent>",
        candidate_value: "application/json",
        ruling: "1.0.5 drift: gateway policy reads return JSON content type (d57e78137)",
    },
    AcceptedChange {
        op: "GetBucketPolicyStatus",
        case: "normal",
        field: "body.is_public",
        reference_value: "Some(false)",
        candidate_value: "Some(true)",
        ruling: "1.0.5 drift: policy status accounts for public GetObject grants (#9921, 001c2e816)",
    },
    AcceptedChange {
        op: "GetObject",
        case: "negative",
        field: "header.content-range",
        reference_value: "<absent>",
        candidate_value: "bytes */23",
        ruling: "1.0.5 drift: unsatisfied range reports the known object size (#10823, 5b71e3f5f)",
    },
    AcceptedChange {
        op: "GetObjectLegalHold",
        case: "absent-key",
        field: "status",
        reference_value: "500",
        candidate_value: "404",
        ruling: "1.0.5 drift: missing object legal hold returns NoSuchKey (#9654, 0ef63577e)",
    },
    AcceptedChange {
        op: "GetObjectLegalHold",
        case: "absent-key",
        field: "error_code",
        reference_value: "InternalError",
        candidate_value: "NoSuchKey",
        ruling: "1.0.5 drift: missing object legal hold returns NoSuchKey (#9654, 0ef63577e)",
    },
    AcceptedChange {
        op: "GetPublicAccessBlock",
        case: "unconfigured",
        field: "status",
        reference_value: "500",
        candidate_value: "404",
        ruling: "1.0.5 drift: unconfigured public access block returns 404 (#9844, 6270fe561)",
    },
    AcceptedChange {
        op: "ListMultipartUploads",
        case: "zero-max-uploads",
        field: "status",
        reference_value: "400",
        candidate_value: "200",
        ruling: "1.0.5 drift: zero max-uploads is accepted (#10414, 3643e3067)",
    },
    AcceptedChange {
        op: "ListMultipartUploads",
        case: "zero-max-uploads",
        field: "error_code",
        reference_value: "InvalidArgument",
        candidate_value: "<absent>",
        ruling: "1.0.5 drift: zero max-uploads is accepted (#10414, 3643e3067)",
    },
    AcceptedChange {
        op: "ListObjectVersions",
        case: "normal",
        field: "body.versions",
        reference_value: "[(Some(\"data.csv\"), Some(true), Some(25)), (Some(\"docs/a.txt\"), Some(false), Some(1)), (Some(\"docs/copy.txt\"), Some(false), Some(23)), (Some(\"docs/readme.txt\"), Some(true), Some(23)), (Some(\"logs/b.txt\"), Some(true), Some(1)), (Some(\"mpu/one.bin\"), Some(true), Some(13)), (Some(\"sse-c.txt\"), Some(true), Some(45))]",
        candidate_value: "[(Some(\"data.csv\"), Some(true), Some(25)), (Some(\"docs/a.txt\"), Some(false), Some(1)), (Some(\"docs/copy.txt\"), Some(false), Some(23)), (Some(\"docs/readme.txt\"), Some(true), Some(23)), (Some(\"logs/b.txt\"), Some(true), Some(1)), (Some(\"mpu/one.bin\"), Some(true), Some(13)), (Some(\"sse-c.txt\"), Some(true), Some(12))]",
        ruling: "1.0.5 drift: version listings report logical size for SSE-C objects (#9684, fc3a21672)",
    },
    AcceptedChange {
        op: "ListObjects",
        case: "raw-marker",
        field: "body.next_marker",
        reference_value: "Some(\"dir a/file+b%.txt\")",
        candidate_value: "None",
        ruling: "1.0.5 drift: V1 listings omit NextMarker without a delimiter (#10248, 3eeb8c9e5)",
    },
    AcceptedChange {
        op: "ListObjects",
        case: "request-marker",
        field: "body.next_marker",
        reference_value: "Some(\"markup &<>\\\"'\")",
        candidate_value: "None",
        ruling: "1.0.5 drift: V1 listings omit NextMarker without a delimiter (#10248, 3eeb8c9e5)",
    },
    AcceptedChange {
        op: "ListObjects",
        case: "url-encoded-marker",
        field: "body.next_marker",
        reference_value: "Some(\"dir%20a/file%2Bb%25.txt\")",
        candidate_value: "None",
        ruling: "1.0.5 drift: V1 listings omit NextMarker without a delimiter (#10248, 3eeb8c9e5)",
    },
    AcceptedChange {
        op: "PutBucketNotificationConfiguration",
        case: "normal",
        field: "status",
        reference_value: "500",
        candidate_value: "200",
        ruling: "1.0.5 drift: gateway serves PutBucketNotificationConfiguration successfully (cfdd4b268)",
    },
    AcceptedChange {
        op: "PutBucketNotificationConfiguration",
        case: "normal",
        field: "error_code",
        reference_value: "InternalError",
        candidate_value: "<absent>",
        ruling: "1.0.5 drift: gateway serves PutBucketNotificationConfiguration successfully (cfdd4b268)",
    },
    AcceptedChange {
        op: "PutBucketNotificationConfiguration",
        case: "normal",
        field: "header.content-type",
        reference_value: "application/xml",
        candidate_value: "<absent>",
        ruling: "1.0.5 drift: gateway serves PutBucketNotificationConfiguration successfully (cfdd4b268)",
    },
    AcceptedChange {
        op: "SelectObjectContent",
        case: "normal",
        field: "header.content-type",
        reference_value: "<absent>",
        candidate_value: "application/vnd.amazon.event-stream",
        ruling: "1.0.5 drift: SelectObjectContent returns event-stream content type (#10583, f7526997f)",
    },
];

/// One difference explicitly exempted by an [`AcceptedChange`] ruling in reference mode.
#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub(crate) struct AcceptedDifference {
    #[serde(flatten)]
    pub difference: Difference,
    pub ruling: String,
}

/// The released 1.0.5 binary omitted the version on successful tagging mutations.
/// Keep this ruling tied to both observed responses, even when both sides return the same error.
pub(super) fn compare_stacks(
    a: &[Observation],
    b: &[Observation],
    mode: ComparisonMode,
    version_a: &str,
) -> (Vec<Difference>, Vec<AcceptedDifference>) {
    let raw = compare(a, b);
    if mode != ComparisonMode::Reference || version_a.lines().next() != Some("rustfs 1.0.5") {
        return partition_differences(raw, mode, ACCEPTED_REFERENCE_CHANGES);
    }

    let mut rules = ACCEPTED_REFERENCE_CHANGES.to_vec();
    for (op, status) in [("PutObjectTagging", 200), ("DeleteObjectTagging", 204)] {
        if [a, b].iter().all(|side| {
            side.iter().any(|response| {
                response.op == op && response.case == "normal" && response.status == status && response.error_code.is_none()
            })
        }) {
            rules.push(AcceptedChange {
                op,
                case: "normal",
                field: "header.x-amz-version-id",
                reference_value: ABSENT,
                candidate_value: "<version-id>",
                ruling: "1.0.5 drift: object tagging returns the modified version (#11001, 754e1e452)",
            });
        }
    }
    partition_differences(raw, mode, &rules)
}

/// Separates raw differences into unruled failures and maintainer-signed accepted changes.
///
/// Accepted changes are evaluated only in [`ComparisonMode::Reference`]. In
/// [`ComparisonMode::SameBinary`], every difference stays unruled even when rules are supplied.
/// Evaluation is also atomic per `(op, case)`: if any field of a case has an unruled difference
/// (for example, `status` also differs), no field on that case is accepted.
pub(crate) fn partition_differences(
    raw: Vec<Difference>,
    mode: ComparisonMode,
    accepted_changes: &[AcceptedChange],
) -> (Vec<Difference>, Vec<AcceptedDifference>) {
    if mode != ComparisonMode::Reference || accepted_changes.is_empty() {
        return (raw, Vec::new());
    }
    let matched: Vec<Option<&AcceptedChange>> = raw
        .iter()
        .map(|diff| accepted_changes.iter().find(|rule| rule.matches(diff)))
        .collect();
    let mut unruled_cases: BTreeSet<(&str, &str)> = raw
        .iter()
        .zip(&matched)
        .filter_map(|(diff, rule)| rule.is_none().then_some((diff.op.as_str(), diff.case.as_str())))
        .collect();
    let mut ruled_fields: BTreeMap<(&str, &str), BTreeSet<&str>> = BTreeMap::new();
    for rule in accepted_changes {
        ruled_fields.entry((rule.op, rule.case)).or_default().insert(rule.field);
    }
    let mut matched_fields: BTreeMap<(&str, &str), BTreeSet<&str>> = BTreeMap::new();
    for (diff, rule) in raw.iter().zip(&matched) {
        if rule.is_some() {
            matched_fields
                .entry((diff.op.as_str(), diff.case.as_str()))
                .or_default()
                .insert(diff.field.as_str());
        }
    }
    for ((op, case), fields) in &ruled_fields {
        if fields.len() <= 1 {
            continue;
        }
        let complete = matched_fields
            .get(&(*op, *case))
            .is_some_and(|matched| fields.is_subset(matched));
        if !complete {
            unruled_cases.insert((*op, *case));
        }
    }
    let rulings: Vec<Option<&'static str>> = raw
        .iter()
        .zip(&matched)
        .map(|(diff, rule)| {
            rule.filter(|_| !unruled_cases.contains(&(diff.op.as_str(), diff.case.as_str())))
                .map(|rule| rule.ruling)
        })
        .collect();
    let mut unruled = Vec::new();
    let mut accepted = Vec::new();
    for (diff, ruling) in raw.into_iter().zip(rulings) {
        match ruling {
            Some(ruling) => accepted.push(AcceptedDifference {
                difference: diff,
                ruling: ruling.to_owned(),
            }),
            None => unruled.push(diff),
        }
    }
    (unruled, accepted)
}

/// Every difference between two transcripts of the same script, matched by `(op, case)`.
pub(crate) fn compare(a: &[Observation], b: &[Observation]) -> Vec<Difference> {
    let mut differences = Vec::new();
    let (index_a, duplicates_a) = index(a);
    let (index_b, duplicates_b) = index(b);
    for (op, case) in duplicates_a.union(&duplicates_b) {
        let count = |side: &[Observation]| {
            side.iter()
                .filter(|observation| (observation.op, observation.case) == (*op, *case))
                .count()
                .to_string()
        };
        differences.push(difference(op, case, "duplicate_case", count(a), count(b)));
    }
    let keys: BTreeSet<_> = index_a.keys().chain(index_b.keys()).copied().collect();
    for key @ (op, case) in keys {
        match (index_a.get(&key), index_b.get(&key)) {
            (Some(a), Some(b)) => compare_one(a, b, &mut differences),
            (a, b) => {
                let presence = |side: Option<&&Observation>| if side.is_some() { "present" } else { ABSENT }.to_owned();
                differences.push(difference(op, case, "observation", presence(a), presence(b)));
            }
        }
    }
    differences
}

type Key = (&'static str, &'static str);

fn index(side: &[Observation]) -> (BTreeMap<Key, &Observation>, BTreeSet<Key>) {
    let mut index = BTreeMap::new();
    let mut duplicates = BTreeSet::new();
    for observation in side {
        let key = (observation.op, observation.case);
        if index.insert(key, observation).is_some() {
            duplicates.insert(key);
        }
    }
    (index, duplicates)
}

fn difference(op: &str, case: &str, field: &str, a: String, b: String) -> Difference {
    Difference {
        op: op.to_owned(),
        case: case.to_owned(),
        field: field.to_owned(),
        a,
        b,
    }
}

fn compare_one(a: &Observation, b: &Observation, differences: &mut Vec<Difference>) {
    let mut field = |name: String, value_a: Option<&str>, value_b: Option<&str>| {
        if value_a != value_b {
            let show = |value: Option<&str>| value.unwrap_or(ABSENT).to_owned();
            differences.push(difference(a.op, a.case, &name, show(value_a), show(value_b)));
        }
    };
    field(
        "status".to_owned(),
        Some(a.status.to_string().as_str()),
        Some(b.status.to_string().as_str()),
    );
    field("error_code".to_owned(), a.error_code.as_deref(), b.error_code.as_deref());
    let headers: BTreeSet<_> = a.headers.keys().chain(b.headers.keys()).collect();
    for name in headers {
        field(
            format!("header.{name}"),
            a.headers.get(name).map(String::as_str),
            b.headers.get(name).map(String::as_str),
        );
    }
    let fields: BTreeSet<_> = a.fields.keys().chain(b.fields.keys()).collect();
    for name in fields {
        field(
            format!("body.{name}"),
            a.fields.get(name).map(String::as_str),
            b.fields.get(name).map(String::as_str),
        );
    }
}

/// Operations observed on both sides.
pub(crate) fn compared_ops(a: &[Observation], b: &[Observation]) -> BTreeSet<&'static str> {
    let ops_b: BTreeSet<_> = b.iter().map(|observation| observation.op).collect();
    a.iter()
        .map(|observation| observation.op)
        .filter(|op| ops_b.contains(op))
        .collect()
}

/// `(op, case)` pairs observed on both sides.
pub(crate) fn compared_cases(a: &[Observation], b: &[Observation]) -> usize {
    let cases_b: BTreeSet<_> = b.iter().map(|observation| (observation.op, observation.case)).collect();
    a.iter()
        .map(|observation| (observation.op, observation.case))
        .collect::<BTreeSet<_>>()
        .intersection(&cases_b)
        .count()
}

/// Status and the digest of unique header names at the transport boundary. Header values are never retained.
#[derive(Clone, Debug, Serialize)]
pub(super) struct WireHead {
    status: u16,
    header_names_sha256: String,
}

impl WireHead {
    pub(super) fn new<'h>(status: u16, names: impl Iterator<Item = &'h str>) -> Self {
        let names: BTreeSet<_> = names.map(str::to_ascii_lowercase).collect();
        let mut digest = Sha256::new();
        for name in names {
            digest.update(name.as_bytes());
            digest.update(b"\n");
        }
        Self {
            status,
            header_names_sha256: hex_simd::encode_to_string(digest.finalize(), hex_simd::AsciiCase::Lower),
        }
    }
}

/// Evidence for one transmitted response, including cases where the two sides agreed.
#[derive(Debug, Serialize)]
pub(super) struct ResponseReceipt {
    op: &'static str,
    case: &'static str,
    #[serde(flatten)]
    head: WireHead,
}

pub(super) fn response_receipts(observations: &[Observation]) -> Vec<ResponseReceipt> {
    observations
        .iter()
        .filter_map(|o| {
            Some(ResponseReceipt {
                op: o.op,
                case: o.case,
                head: o.wire_head.clone()?,
            })
        })
        .collect()
}

#[derive(Debug, Serialize)]
pub(super) struct PairedReceipts {
    responses_a: Vec<ResponseReceipt>,
    responses_b: Vec<ResponseReceipt>,
}

impl PairedReceipts {
    pub(super) fn new(a: &[Observation], b: &[Observation]) -> Self {
        Self {
            responses_a: response_receipts(a),
            responses_b: response_receipts(b),
        }
    }
}

/// The JSON report written for every run.
#[derive(Debug, Serialize)]
pub(crate) struct Report {
    pub schema: u32,
    pub run: String,
    pub stack_a: String,
    pub stack_b: String,
    /// Which side is the pinned release binary: `"a"`, or `None` when both sides are the binary
    /// under test.
    pub reference_side: Option<&'static str>,
    /// `--version` output of the binary each side actually ran.
    pub version_a: String,
    pub version_b: String,
    pub region_a: Option<String>,
    pub region_b: Option<String>,
    pub compared_ops: usize,
    pub compared_cases: usize,
    pub differences: Vec<Difference>,
    pub accepted_differences: Vec<AcceptedDifference>,
    #[serde(flatten)]
    pub(super) responses: PairedReceipts,
}

impl Report {
    /// Writes the report as `<directory>/<run>.json` and returns its path.
    pub(crate) fn write_to(&self, directory: &Path) -> std::io::Result<PathBuf> {
        std::fs::create_dir_all(directory)?;
        let path = directory.join(format!("{}.json", self.run));
        let json = serde_json::to_vec_pretty(self).map_err(std::io::Error::other)?;
        std::fs::write(&path, json)?;
        Ok(path)
    }
}

/// One line per difference, for a failing assertion.
pub(crate) fn render(differences: &[Difference]) -> String {
    differences
        .iter()
        .map(|d| format!("({}, {}, {}, a={:?}, b={:?})", d.op, d.case, d.field, d.a, d.b))
        .collect::<Vec<_>>()
        .join("\n")
}

/// One line per accepted difference, for run diagnostics.
pub(crate) fn render_accepted(differences: &[AcceptedDifference]) -> String {
    differences
        .iter()
        .map(|entry| {
            let d = &entry.difference;
            format!("({}, {}, {}, a={:?}, b={:?}, ruling={:?})", d.op, d.case, d.field, d.a, d.b, entry.ruling)
        })
        .collect::<Vec<_>>()
        .join("\n")
}

#[cfg(test)]
mod tests {
    use super::*;

    fn ok(op: &'static str) -> Observation {
        Observation::new(op, "normal", 200, None, [("content-type", "application/xml")])
    }

    fn fields(differences: &[Difference]) -> Vec<&str> {
        differences.iter().map(|d| d.field.as_str()).collect()
    }

    #[test]
    fn identical_transcripts_have_no_difference() {
        let a = vec![
            ok("HeadBucket"),
            ok("GetBucketLocation").with_field("location_constraint", "us-east-1"),
        ];
        let b = a.clone();
        assert_eq!(compare(&a, &b), Vec::new());
        assert_eq!(compared_ops(&a, &b).len(), 2);
    }

    #[test]
    fn a_status_difference_is_reported() {
        let a = vec![ok("PutBucketAcl")];
        let b = vec![Observation::new(
            "PutBucketAcl",
            "normal",
            403,
            None,
            [("content-type", "application/xml")],
        )];
        assert_eq!(
            compare(&a, &b),
            vec![Difference {
                op: "PutBucketAcl".into(),
                case: "normal".into(),
                field: "status".into(),
                a: "200".into(),
                b: "403".into(),
            }]
        );
    }

    #[test]
    fn an_error_code_difference_is_reported() {
        let a = vec![Observation::new("GetObject", "negative", 404, Some("NoSuchKey".into()), [])];
        let b = vec![Observation::new(
            "GetObject",
            "negative",
            404,
            Some("NoSuchBucket".into()),
            [],
        )];
        let differences = compare(&a, &b);
        assert_eq!(fields(&differences), ["error_code"]);
        assert_eq!((differences[0].a.as_str(), differences[0].b.as_str()), ("NoSuchKey", "NoSuchBucket"));
    }

    #[test]
    fn an_error_code_on_one_side_only_is_reported() {
        let a = vec![Observation::new("HeadBucket", "negative", 404, Some("NotFound".into()), [])];
        let b = vec![Observation::new("HeadBucket", "negative", 404, None, [])];
        let differences = compare(&a, &b);
        assert_eq!(fields(&differences), ["error_code"]);
        assert_eq!(differences[0].b, ABSENT);
    }

    #[test]
    fn an_allowlisted_header_difference_is_reported() {
        let a = vec![Observation::new("HeadObject", "normal", 200, None, [("ETag", "\"aa\"")])];
        let b = vec![Observation::new("HeadObject", "normal", 200, None, [("etag", "\"bb\"")])];
        assert_eq!(fields(&compare(&a, &b)), ["header.etag"]);
    }

    #[test]
    fn a_header_sent_by_one_side_only_is_reported() {
        let a = vec![Observation::new(
            "DeleteObject",
            "normal",
            204,
            None,
            [("x-amz-delete-marker", "true")],
        )];
        let b = vec![Observation::new("DeleteObject", "normal", 204, None, [])];
        let differences = compare(&a, &b);
        assert_eq!(fields(&differences), ["header.x-amz-delete-marker"]);
        assert_eq!((differences[0].a.as_str(), differences[0].b.as_str()), ("true", ABSENT));
    }

    #[test]
    fn every_server_side_encryption_header_is_compared() {
        let header = "x-amz-server-side-encryption-customer-key-md5";
        let a = vec![Observation::new("PutObject", "sse-c", 200, None, [(header, "one")])];
        let b = vec![Observation::new("PutObject", "sse-c", 200, None, [(header, "two")])];
        assert_eq!(fields(&compare(&a, &b)), [format!("header.{header}")]);
    }

    #[test]
    fn headers_outside_the_allowlist_are_not_compared() {
        let a = vec![Observation::new(
            "ListBuckets",
            "normal",
            200,
            None,
            [
                ("date", "Mon"),
                ("x-amz-request-id", "1"),
                ("server", "a"),
                ("content-length", "10"),
            ],
        )];
        let b = vec![Observation::new(
            "ListBuckets",
            "normal",
            200,
            None,
            [
                ("date", "Tue"),
                ("x-amz-request-id", "2"),
                ("server", "b"),
                ("content-length", "11"),
            ],
        )];
        assert_eq!(compare(&a, &b), Vec::new());
        assert!(a[0].headers.is_empty(), "non-allowlisted headers were kept: {:?}", a[0].headers);
    }

    #[test]
    fn distinct_version_ids_are_not_a_difference() {
        let a = vec![Observation::new(
            "PutObject",
            "normal",
            200,
            None,
            [("x-amz-version-id", "0b1c")],
        )];
        let b = vec![Observation::new(
            "PutObject",
            "normal",
            200,
            None,
            [("x-amz-version-id", "9f8e")],
        )];
        assert_eq!(compare(&a, &b), Vec::new());
    }

    #[test]
    fn a_null_version_id_against_a_real_one_is_reported() {
        let a = vec![Observation::new(
            "PutObject",
            "normal",
            200,
            None,
            [("x-amz-version-id", "null")],
        )];
        let b = vec![Observation::new(
            "PutObject",
            "normal",
            200,
            None,
            [("x-amz-version-id", "9f8e")],
        )];
        assert_eq!(fields(&compare(&a, &b)), ["header.x-amz-version-id"]);
    }

    #[test]
    fn a_body_field_difference_is_reported() {
        let a = vec![ok("GetBucketLocation").with_field("location_constraint", "us-east-1")];
        let b = vec![ok("GetBucketLocation").with_field("location_constraint", "eu-west-1")];
        let differences = compare(&a, &b);
        assert_eq!(fields(&differences), ["body.location_constraint"]);
        assert_eq!((differences[0].a.as_str(), differences[0].b.as_str()), ("us-east-1", "eu-west-1"));
    }

    #[test]
    fn a_body_field_on_one_side_only_is_reported() {
        let a = vec![ok("ListObjectsV2").with_field("keys", "[]")];
        let b = vec![ok("ListObjectsV2")];
        assert_eq!(fields(&compare(&a, &b)), ["body.keys"]);
    }

    #[test]
    fn error_messages_are_never_compared() {
        let mut a = Observation::new("GetObject", "negative", 404, Some("NoSuchKey".into()), []);
        let mut b = a.clone();
        a.message = Some("The specified key does not exist.".into());
        b.message = Some("Object not found".into());
        assert_eq!(compare(&[a], &[b]), Vec::new());
    }

    #[test]
    fn a_case_observed_on_one_side_only_is_reported() {
        let a = vec![ok("HeadBucket"), ok("ListBuckets")];
        let b = vec![ok("HeadBucket")];
        let differences = compare(&a, &b);
        assert_eq!(fields(&differences), ["observation"]);
        assert_eq!(differences[0].op, "ListBuckets");
        assert_eq!(compared_ops(&a, &b).into_iter().collect::<Vec<_>>(), ["HeadBucket"]);
    }

    #[test]
    fn a_case_recorded_twice_is_reported() {
        let a = vec![ok("HeadBucket"), ok("HeadBucket")];
        let b = vec![ok("HeadBucket")];
        assert_eq!(fields(&compare(&a, &b)), ["duplicate_case"]);
    }

    #[test]
    fn compared_ops_counts_operations_not_cases() {
        let negative = Observation::new("HeadBucket", "negative", 404, Some("NotFound".into()), []);
        let a = vec![ok("HeadBucket"), negative, ok("ListBuckets")];
        let b = a.clone();
        assert_eq!(compared_ops(&a, &b).len(), 2);
    }

    #[test]
    fn the_report_lists_each_difference_as_op_field_a_b() {
        let directory = std::env::temp_dir().join(format!("dual-stack-report-{}", uuid::Uuid::new_v4()));
        let mut a = [Observation::new(
            "GetBucketLocation",
            "normal",
            200,
            None,
            [("x-test-only", "private value"), ("Date", "clock a"), ("date", "duplicate")],
        )
        .with_field("location_constraint", "us-east-1")];
        let mut b = [
            Observation::new("GetBucketLocation", "normal", 200, None, [("DATE", "clock b"), ("X-TEST-ONLY", "other")])
                .with_field("location_constraint", "eu-west-1"),
        ];
        a[0].wire_head = Some(WireHead::new(200, ["x-test-only", "Date", "date"].into_iter()));
        b[0].wire_head = Some(WireHead::new(201, ["Date"].into_iter()));
        let report = Report {
            schema: 2,
            run: "unit".into(),
            stack_a: "legacy".into(),
            stack_b: "legacy".into(),
            reference_side: Some("a"),
            version_a: "rustfs 1.0.4".into(),
            version_b: "rustfs 1.1.0".into(),
            region_a: None,
            region_b: Some("eu-west-1".into()),
            compared_ops: 1,
            compared_cases: 1,
            differences: compare(&a, &b),
            accepted_differences: Vec::new(),
            responses: PairedReceipts::new(&a, &b),
        };
        let path = report.write_to(&directory).expect("write the report");
        let json: serde_json::Value = serde_json::from_slice(&std::fs::read(&path).expect("read the report")).expect("parse");
        let _ = std::fs::remove_dir_all(&directory);
        assert_eq!(path.file_name().and_then(|name| name.to_str()), Some("unit.json"));
        let expected_receipt = serde_json::json!([{
            "op": "GetBucketLocation", "case": "normal", "status": 200,
            "header_names_sha256": "fc98ca59b6a14566b52845df9838e7fb48e1e162149d2b6967085ff0a6a20da3",
        }]);
        assert_eq!(json["responses_a"], expected_receipt);
        assert_eq!(
            json["responses_b"],
            serde_json::json!([{
                "op": "GetBucketLocation", "case": "normal", "status": 201,
                "header_names_sha256": "426e0b848d77d7b3d778187d006056ee406221ca567ce2844ca403dc834ff8f1"
            }])
        );
        assert!(response_receipts(&[ok("HeadBucket")]).is_empty());
        assert_eq!(json["compared_ops"], 1);
        assert_eq!(json["reference_side"], "a");
        assert_eq!(json["version_a"], "rustfs 1.0.4");
        assert_eq!(json["version_b"], "rustfs 1.1.0");
        assert_eq!(
            json["differences"],
            serde_json::json!([{
                "op": "GetBucketLocation",
                "case": "normal",
                "field": "body.location_constraint",
                "a": "us-east-1",
                "b": "eu-west-1",
            }])
        );
        assert_eq!(json["accepted_differences"], serde_json::json!([]));
    }

    #[test]
    fn accepted_reference_change_exempts_only_exact_put_bucket_policy_tuple() {
        let a = vec![Observation::new(
            "PutBucketPolicy",
            "negative",
            400,
            Some("InvalidArgument".into()),
            [("content-type", "application/xml")],
        )];
        let b = vec![Observation::new(
            "PutBucketPolicy",
            "negative",
            400,
            Some("MalformedPolicy".into()),
            [("content-type", "application/xml")],
        )];

        let (unruled, accepted) = partition_differences(compare(&a, &b), ComparisonMode::Reference, ACCEPTED_REFERENCE_CHANGES);
        assert!(unruled.is_empty(), "expected 0 unruled differences, got: {unruled:?}");
        assert_eq!(
            accepted,
            vec![AcceptedDifference {
                difference: Difference {
                    op: "PutBucketPolicy".into(),
                    case: "negative".into(),
                    field: "error_code".into(),
                    a: "InvalidArgument".into(),
                    b: "MalformedPolicy".into(),
                },
                ruling: "rustfs/backlog#2684#issuecomment-7163283798 (commit 8f81762a6)".into(),
            }]
        );

        let directory = std::env::temp_dir().join(format!("dual-stack-accepted-report-{}", uuid::Uuid::new_v4()));
        let report = Report {
            schema: 2,
            run: "accepted".into(),
            stack_a: "reference".into(),
            stack_b: "under-test".into(),
            reference_side: Some("a"),
            version_a: "rustfs 1.0.5".into(),
            version_b: "rustfs 1.0.6".into(),
            region_a: None,
            region_b: None,
            compared_ops: 1,
            compared_cases: 1,
            differences: unruled,
            accepted_differences: accepted,
            responses: PairedReceipts::new(&a, &b),
        };
        let path = report.write_to(&directory).expect("write accepted report");
        let json: serde_json::Value =
            serde_json::from_slice(&std::fs::read(&path).expect("read accepted report")).expect("parse");
        let _ = std::fs::remove_dir_all(&directory);
        assert_eq!(json["differences"], serde_json::json!([]));
        assert_eq!(
            json["accepted_differences"],
            serde_json::json!([{
                "op": "PutBucketPolicy",
                "case": "negative",
                "field": "error_code",
                "a": "InvalidArgument",
                "b": "MalformedPolicy",
                "ruling": "rustfs/backlog#2684#issuecomment-7163283798 (commit 8f81762a6)",
            }])
        );

        // The reviewed 1.0.5 reference drift from the scheduled Dual-stack differential run.
        let drift = [
            (
                "CreateMultipartUpload",
                "copy-target",
                "header.x-amz-version-id",
                "<absent>",
                "<version-id>",
            ),
            ("CreateMultipartUpload", "normal", "header.x-amz-version-id", "<absent>", "<version-id>"),
            ("GetBucketPolicy", "normal", "header.content-type", "<absent>", "application/json"),
            ("GetBucketPolicyStatus", "normal", "body.is_public", "Some(false)", "Some(true)"),
            ("GetObject", "negative", "header.content-range", "<absent>", "bytes */23"),
            ("GetObjectLegalHold", "absent-key", "status", "500", "404"),
            ("GetObjectLegalHold", "absent-key", "error_code", "InternalError", "NoSuchKey"),
            ("GetPublicAccessBlock", "unconfigured", "status", "500", "404"),
            ("ListMultipartUploads", "zero-max-uploads", "status", "400", "200"),
            ("ListMultipartUploads", "zero-max-uploads", "error_code", "InvalidArgument", "<absent>"),
            (
                "ListObjectVersions",
                "normal",
                "body.versions",
                "[(Some(\"data.csv\"), Some(true), Some(25)), (Some(\"docs/a.txt\"), Some(false), Some(1)), (Some(\"docs/copy.txt\"), Some(false), Some(23)), (Some(\"docs/readme.txt\"), Some(true), Some(23)), (Some(\"logs/b.txt\"), Some(true), Some(1)), (Some(\"mpu/one.bin\"), Some(true), Some(13)), (Some(\"sse-c.txt\"), Some(true), Some(45))]",
                "[(Some(\"data.csv\"), Some(true), Some(25)), (Some(\"docs/a.txt\"), Some(false), Some(1)), (Some(\"docs/copy.txt\"), Some(false), Some(23)), (Some(\"docs/readme.txt\"), Some(true), Some(23)), (Some(\"logs/b.txt\"), Some(true), Some(1)), (Some(\"mpu/one.bin\"), Some(true), Some(13)), (Some(\"sse-c.txt\"), Some(true), Some(12))]",
            ),
            ("ListObjects", "raw-marker", "body.next_marker", "Some(\"dir a/file+b%.txt\")", "None"),
            ("ListObjects", "request-marker", "body.next_marker", "Some(\"markup &<>\\\"'\")", "None"),
            (
                "ListObjects",
                "url-encoded-marker",
                "body.next_marker",
                "Some(\"dir%20a/file%2Bb%25.txt\")",
                "None",
            ),
            ("PutBucketNotificationConfiguration", "normal", "status", "500", "200"),
            ("PutBucketNotificationConfiguration", "normal", "error_code", "InternalError", "<absent>"),
            (
                "PutBucketNotificationConfiguration",
                "normal",
                "header.content-type",
                "application/xml",
                "<absent>",
            ),
            (
                "SelectObjectContent",
                "normal",
                "header.content-type",
                "<absent>",
                "application/vnd.amazon.event-stream",
            ),
        ];
        let drifted: Vec<_> = drift
            .iter()
            .map(|&(op, case, field, a, b)| Difference {
                op: op.into(),
                case: case.into(),
                field: field.into(),
                a: a.into(),
                b: b.into(),
            })
            .collect();
        let (drift_unruled, drift_accepted) =
            partition_differences(drifted, ComparisonMode::Reference, ACCEPTED_REFERENCE_CHANGES);
        assert!(drift_unruled.is_empty(), "expected 0 unruled drifts, got: {drift_unruled:?}");
        assert_eq!(drift_accepted.len(), drift.len());
        assert!(drift_accepted.iter().all(|change| !change.ruling.is_empty()));
    }

    #[test]
    fn tagging_version_headers_require_success_on_both_sides_and_the_exact_1_0_5_reference() {
        let version = "rustfs 1.0.5\nbuild profile: release";
        for (op, status) in [("PutObjectTagging", 200), ("DeleteObjectTagging", 204)] {
            let old = [Observation::new(op, "normal", status, None, [])];
            let new = [Observation::new(op, "normal", status, None, [("x-amz-version-id", "v1")])];
            let (unruled, accepted) = compare_stacks(&old, &new, ComparisonMode::Reference, version);
            assert!(unruled.is_empty());
            assert_eq!(accepted.len(), 1);
            assert_eq!(accepted[0].difference, compare(&old, &new)[0]);

            for (mode, other_version) in [
                (ComparisonMode::SameBinary, version),
                (ComparisonMode::Reference, "rustfs 1.0.6"),
                (ComparisonMode::Reference, "rustfs 1.0.50"),
                (ComparisonMode::Reference, "rustfs 1.0.5-rc.1"),
            ] {
                assert_eq!(compare_stacks(&old, &new, mode, other_version), (compare(&old, &new), vec![]));
            }
            let reject = |a: &[Observation], b: &[Observation]| {
                let raw = compare(a, b);
                assert!(!raw.is_empty());
                assert_eq!(compare_stacks(a, b, ComparisonMode::Reference, version), (raw, vec![]));
            };
            reject(&new, &old);
            for value in ["null", ""] {
                reject(&old, &[Observation::new(op, "normal", status, None, [("x-amz-version-id", value)])]);
            }
            let mut extra = new;
            extra[0].status = 500;
            reject(&old, &extra);
            for (case, code, error) in [
                ("negative", status, None),
                ("normal", 404, Some("NoSuchKey")),
                ("normal", status, Some("SdkError")),
                ("normal", 201, None),
            ] {
                reject(
                    &[Observation::new(op, case, code, error.map(str::to_owned), [])],
                    &[Observation::new(
                        op,
                        case,
                        code,
                        error.map(str::to_owned),
                        [("x-amz-version-id", "v1")],
                    )],
                );
            }
        }
    }

    #[test]
    fn accepted_reference_changes_never_apply_in_same_binary_mode() {
        let a = vec![Observation::new(
            "PutBucketPolicy",
            "negative",
            400,
            Some("InvalidArgument".into()),
            [("content-type", "application/xml")],
        )];
        let b = vec![Observation::new(
            "PutBucketPolicy",
            "negative",
            400,
            Some("MalformedPolicy".into()),
            [("content-type", "application/xml")],
        )];

        let (unruled, accepted) = partition_differences(compare(&a, &b), ComparisonMode::SameBinary, ACCEPTED_REFERENCE_CHANGES);
        assert!(accepted.is_empty(), "same-binary mode must never accept differences: {accepted:?}");
        assert_eq!(
            unruled,
            vec![Difference {
                op: "PutBucketPolicy".into(),
                case: "negative".into(),
                field: "error_code".into(),
                a: "InvalidArgument".into(),
                b: "MalformedPolicy".into(),
            }]
        );
    }

    #[test]
    fn accepted_reference_change_requires_every_ruled_field_for_a_multi_field_case() {
        let reference = Observation::new("GetObjectLegalHold", "absent-key", 500, Some("InternalError".into()), []);
        let complete = Observation::new("GetObjectLegalHold", "absent-key", 404, Some("NoSuchKey".into()), []);
        let (unruled, accepted) = partition_differences(
            compare(std::slice::from_ref(&reference), std::slice::from_ref(&complete)),
            ComparisonMode::Reference,
            ACCEPTED_REFERENCE_CHANGES,
        );
        assert!(unruled.is_empty(), "the complete ruled change is accepted: {unruled:?}");
        assert_eq!(accepted.len(), 2, "both ruled fields are reported as accepted");

        for (label, candidate, expected_unruled) in [
            (
                "status rolled back to 404 while error_code stayed at the reference value",
                Observation::new("GetObjectLegalHold", "absent-key", 404, Some("InternalError".into()), []),
                "status",
            ),
            (
                "error_code rolled back to NoSuchKey while status stayed at the reference value",
                Observation::new("GetObjectLegalHold", "absent-key", 500, Some("NoSuchKey".into()), []),
                "error_code",
            ),
        ] {
            let (unruled, accepted) = partition_differences(
                compare(std::slice::from_ref(&reference), std::slice::from_ref(&candidate)),
                ComparisonMode::Reference,
                ACCEPTED_REFERENCE_CHANGES,
            );
            assert!(accepted.is_empty(), "`{label}` must not be accepted: {accepted:?}");
            assert_eq!(fields(&unruled), [expected_unruled], "`{label}` must preserve the unruled difference");
        }
    }

    #[test]
    fn accepted_reference_change_fails_closed_on_any_mutation_or_extra_field_diff() {
        let cases: &[(&str, Observation, Observation, &[&str])] = &[
            (
                "wrong candidate error code",
                Observation::new("PutBucketPolicy", "negative", 400, Some("InvalidArgument".into()), []),
                Observation::new("PutBucketPolicy", "negative", 400, Some("AccessDenied".into()), []),
                &["error_code"],
            ),
            (
                "missing candidate error code",
                Observation::new("PutBucketPolicy", "negative", 400, Some("InvalidArgument".into()), []),
                Observation::new("PutBucketPolicy", "negative", 400, None, []),
                &["error_code"],
            ),
            (
                "wrong reference error code",
                Observation::new("PutBucketPolicy", "negative", 400, Some("MalformedXML".into()), []),
                Observation::new("PutBucketPolicy", "negative", 400, Some("MalformedPolicy".into()), []),
                &["error_code"],
            ),
            (
                "swapped reference and candidate error codes",
                Observation::new("PutBucketPolicy", "negative", 400, Some("MalformedPolicy".into()), []),
                Observation::new("PutBucketPolicy", "negative", 400, Some("InvalidArgument".into()), []),
                &["error_code"],
            ),
            (
                "different operation",
                Observation::new("GetBucketPolicy", "negative", 400, Some("InvalidArgument".into()), []),
                Observation::new("GetBucketPolicy", "negative", 400, Some("MalformedPolicy".into()), []),
                &["error_code"],
            ),
            (
                "different case",
                Observation::new("PutBucketPolicy", "normal", 400, Some("InvalidArgument".into()), []),
                Observation::new("PutBucketPolicy", "normal", 400, Some("MalformedPolicy".into()), []),
                &["error_code"],
            ),
            (
                "status differs alone",
                Observation::new("PutBucketPolicy", "negative", 400, Some("InvalidArgument".into()), []),
                Observation::new("PutBucketPolicy", "negative", 500, Some("InvalidArgument".into()), []),
                &["status"],
            ),
            (
                "status also differs alongside matching error_code",
                Observation::new("PutBucketPolicy", "negative", 400, Some("InvalidArgument".into()), []),
                Observation::new("PutBucketPolicy", "negative", 500, Some("MalformedPolicy".into()), []),
                &["status", "error_code"],
            ),
            (
                "header also differs alongside matching error_code",
                Observation::new(
                    "PutBucketPolicy",
                    "negative",
                    400,
                    Some("InvalidArgument".into()),
                    [("content-type", "application/xml")],
                ),
                Observation::new(
                    "PutBucketPolicy",
                    "negative",
                    400,
                    Some("MalformedPolicy".into()),
                    [("content-type", "text/plain")],
                ),
                &["error_code", "header.content-type"],
            ),
        ];

        for (label, obs_a, obs_b, expected_fields) in cases {
            let (unruled, accepted) = partition_differences(
                compare(std::slice::from_ref(obs_a), std::slice::from_ref(obs_b)),
                ComparisonMode::Reference,
                ACCEPTED_REFERENCE_CHANGES,
            );
            assert!(accepted.is_empty(), "case `{label}` must not be accepted, got accepted={accepted:?}");
            assert_eq!(fields(&unruled), *expected_fields, "case `{label}` must preserve all unruled differences");
        }

        // An accepted difference on PutBucketPolicy must never mask an unrelated regression.
        let a = vec![
            Observation::new("PutBucketPolicy", "negative", 400, Some("InvalidArgument".into()), []),
            Observation::new("GetObject", "negative", 404, Some("NoSuchKey".into()), []),
        ];
        let b = vec![
            Observation::new("PutBucketPolicy", "negative", 400, Some("MalformedPolicy".into()), []),
            Observation::new("GetObject", "negative", 404, Some("NoSuchBucket".into()), []),
        ];
        let (unruled, accepted) = partition_differences(compare(&a, &b), ComparisonMode::Reference, ACCEPTED_REFERENCE_CHANGES);
        assert_eq!(accepted.len(), 1);
        assert_eq!(accepted[0].difference.op, "PutBucketPolicy");
        assert_eq!(unruled.len(), 1);
        assert_eq!(unruled[0].op, "GetObject");
        assert_eq!(unruled[0].field, "error_code");
    }
}
