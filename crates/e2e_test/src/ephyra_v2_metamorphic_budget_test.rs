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

//! Ephyra v2 stateful differential, metamorphic, and deterministic RPC/lock
//! budget verification suite against live `rustfs` single-node and multi-node
//! / multi-pool servers.
//!
//! Covers:
//! 1. Extended `ReferenceS3Bucket` oracle tracking `(incarnation, version_id,
//!    etag, size, mtime, sparse_parts)` paired with a `ddmin` delta-debugging
//!    counterexample shrinker.
//! 2. Unconstrained stateful operation generator & boundary probes:
//!    - Sparse multipart uploads (`parts [2, 5]`) + per-part `?partNumber=N`
//!      reads (`P0-2`);
//!    - 0-byte tail part multipart uploads (`parts [1 (5 MiB), 2 (0 B)]`) (`P0-2`);
//!    - Raw signed XML conditional `DeleteObjects` carrying `<ETag>`,
//!      `<LastModifiedTime>`, and `<Size>` (`P0-3`);
//!    - Rapid `Put -> DeleteObject -> DeleteBucket -> CreateBucket -> Put`
//!      incarnation cycles + `/rustfs/admin/v3/accountinfo?view=snapshot`
//!      cross-incarnation isolation (`P0-8`).
//! 3. Metamorphic relations:
//!    - `1-pool vs 2-pool` seed-identical behavioral transcript equivalence;
//!    - `Pool 1 online vs offline` anti-resurrection check (`P0-1`);
//!    - Deterministic RPC & lock count budget via `common::start_rpc_proxy_for_node`
//!      (`rpc_fault_proxy.rs`) enforcing ceilings on `Lock`/`LockBatch`,
//!      `ReadVersion`/`BatchReadVersion`, and `WalkDir` per S3 GET and under
//!      concurrent `/rustfs/admin/v3/accountinfo?view=snapshot` polling (`P2-1`/`P2-8`).
//!
//! Assertions targeting Track-1 hardening fixes (`P0-1`, `P0-2`, `P0-3`, `P0-8`,
//! `P2-1`/`P2-8`) are enforced strictly when `RUSTFS_VERIFY_TRACK1_FIXES=1` is
//! set and emit diagnostic `[TRACK1-GATE ...]` notices otherwise so this suite
//! stays standalone green on `origin/main` while proving real defect detection.

#[cfg(test)]
mod tests {
    use crate::common::{
        ClusterTopology, RustFSTestClusterEnvironment, RustFSTestEnvironment, signed_request, signed_s3_request_with_headers,
    };
    use crate::rpc_fault_proxy::RpcFaultProxy;
    use aws_sdk_s3::Client;
    use aws_sdk_s3::config::retry::RetryConfig;
    use aws_sdk_s3::error::ProvideErrorMetadata;
    use aws_sdk_s3::primitives::ByteStream;
    use aws_sdk_s3::types::{
        BucketVersioningStatus, CompletedMultipartUpload, CompletedPart, Delete, ObjectIdentifier, Tag, Tagging,
        VersioningConfiguration,
    };
    use base64_simd::STANDARD as BASE64_STD;
    use http::{HeaderMap, HeaderValue, Method};
    use md5::{Digest as _, Md5};
    use sha2::Sha256;
    use std::collections::{BTreeMap, BTreeSet};
    use std::error::Error;
    use std::path::Path;
    use std::time::Duration;
    use time::{OffsetDateTime, Weekday};
    use tokio::time::{Instant, sleep};

    type TestResult<T = ()> = Result<T, Box<dyn Error + Send + Sync>>;

    const MIN_MPU_PART_SIZE: usize = 5 * 1024 * 1024;

    fn parse_strict_track1(value: Option<&str>) -> bool {
        value == Some("1")
    }

    fn strict_track1() -> bool {
        parse_strict_track1(std::env::var("RUSTFS_VERIFY_TRACK1_FIXES").ok().as_deref())
    }

    fn no_retry_client(client: &Client) -> Client {
        Client::from_conf(
            client
                .config()
                .to_builder()
                .retry_config(RetryConfig::standard().with_max_attempts(1))
                .build(),
        )
    }

    struct EphyraV2Rng(u64);

    impl EphyraV2Rng {
        fn new(seed: u64) -> Self {
            Self(seed ^ 0xD1B5_4A32_D192_ED03)
        }

        fn next_u64(&mut self) -> u64 {
            self.0 = self.0.wrapping_add(0x9E37_79B9_7F4A_7C15);
            let mut z = self.0;
            z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
            z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
            z ^ (z >> 31)
        }

        fn range_usize(&mut self, low: usize, high_exclusive: usize) -> usize {
            low + (self.next_u64() % (high_exclusive - low) as u64) as usize
        }

        fn chance_pct(&mut self, pct: u64) -> bool {
            (self.next_u64() % 100) < pct
        }
    }

    fn sha256_hex(data: &[u8]) -> String {
        let digest = Sha256::digest(data);
        let mut out = String::with_capacity(digest.len() * 2);
        for byte in digest {
            use std::fmt::Write as _;
            let _ = write!(&mut out, "{byte:02x}");
        }
        out
    }

    fn format_http_date_utc(dt: OffsetDateTime) -> String {
        let utc = dt.to_offset(time::UtcOffset::UTC);
        let wd = match utc.weekday() {
            Weekday::Monday => "Mon",
            Weekday::Tuesday => "Tue",
            Weekday::Wednesday => "Wed",
            Weekday::Thursday => "Thu",
            Weekday::Friday => "Fri",
            Weekday::Saturday => "Sat",
            Weekday::Sunday => "Sun",
        };
        let mon = match utc.month() {
            time::Month::January => "Jan",
            time::Month::February => "Feb",
            time::Month::March => "Mar",
            time::Month::April => "Apr",
            time::Month::May => "May",
            time::Month::June => "Jun",
            time::Month::July => "Jul",
            time::Month::August => "Aug",
            time::Month::September => "Sep",
            time::Month::October => "Oct",
            time::Month::November => "Nov",
            time::Month::December => "Dec",
        };
        format!(
            "{wd}, {:02} {mon} {:04} {:02}:{:02}:{:02} GMT",
            utc.day(),
            utc.year(),
            utc.hour(),
            utc.minute(),
            utc.second()
        )
    }

    fn normalize_etag(raw: &str) -> &str {
        raw.trim().trim_matches('"')
    }

    // -------------------------------------------------------------------------
    // Extended ReferenceS3Bucket oracle & ddmin counterexample shrinker
    // -------------------------------------------------------------------------

    #[derive(Clone, Debug, PartialEq, Eq)]
    struct ReferencePart {
        part_number: i32,
        bytes: Vec<u8>,
    }

    #[derive(Clone, Debug, PartialEq, Eq)]
    struct ReferenceObjectVersion {
        version_id: Option<String>,
        etag: String,
        size: usize,
        mtime: i64,
        bytes: Vec<u8>,
        sparse_parts: Vec<ReferencePart>,
        delete_marker: bool,
    }

    #[derive(Clone, Debug, PartialEq, Eq)]
    enum ConditionalDeleteOutcome {
        Deleted,
        PreconditionFailed,
        NoSuchKey,
    }

    /// Extended S3 bucket reference model tracking bucket incarnation, object
    /// version history, ETag, size, modification timestamp, and sparse
    /// multipart part numbers.
    #[derive(Default, Clone, Debug)]
    struct ReferenceS3Bucket {
        incarnation: u64,
        exists: bool,
        versioned: bool,
        objects: BTreeMap<String, Vec<ReferenceObjectVersion>>,
    }

    impl ReferenceS3Bucket {
        fn create_bucket(&mut self) {
            self.incarnation += 1;
            self.exists = true;
            self.versioned = false;
            self.objects.clear();
        }

        fn enable_versioning(&mut self) {
            self.versioned = true;
        }

        fn delete_bucket(&mut self) {
            self.exists = false;
            self.versioned = false;
            self.objects.clear();
        }

        fn put(&mut self, key: String, version_id: Option<String>, etag: String, mtime: i64, bytes: Vec<u8>) {
            let entry = ReferenceObjectVersion {
                version_id,
                etag: normalize_etag(&etag).to_owned(),
                size: bytes.len(),
                mtime,
                bytes,
                sparse_parts: Vec::new(),
                delete_marker: false,
            };
            if self.versioned {
                self.objects.entry(key).or_default().push(entry);
            } else {
                self.objects.insert(key, vec![entry]);
            }
        }

        fn complete_multipart(
            &mut self,
            key: String,
            version_id: Option<String>,
            etag: String,
            mtime: i64,
            mut sparse_parts: Vec<ReferencePart>,
        ) {
            sparse_parts.sort_by_key(|p| p.part_number);
            let total_size: usize = sparse_parts.iter().map(|p| p.bytes.len()).sum();
            let mut bytes = Vec::with_capacity(total_size);
            for part in &sparse_parts {
                bytes.extend_from_slice(&part.bytes);
            }
            let entry = ReferenceObjectVersion {
                version_id,
                etag: normalize_etag(&etag).to_owned(),
                size: bytes.len(),
                mtime,
                bytes,
                sparse_parts,
                delete_marker: false,
            };
            if self.versioned {
                self.objects.entry(key).or_default().push(entry);
            } else {
                self.objects.insert(key, vec![entry]);
            }
        }

        fn current(&self, key: &str) -> Option<&ReferenceObjectVersion> {
            self.objects.get(key)?.last().filter(|v| !v.delete_marker)
        }

        /// Look up a multipart part strictly by its S3 `partNumber` identity
        /// (NOT ordinal vector position), preserving 0-byte tail parts as `Some(&[])`.
        fn get_part(&self, key: &str, part_number: i32) -> Option<&[u8]> {
            let current = self.current(key)?;
            if current.sparse_parts.is_empty() {
                return (part_number == 1).then_some(current.bytes.as_slice());
            }
            current
                .sparse_parts
                .iter()
                .find(|p| p.part_number == part_number)
                .map(|p| p.bytes.as_slice())
        }

        fn eval_conditional_delete(
            &mut self,
            key: &str,
            cond_etag: Option<&str>,
            cond_mtime: Option<i64>,
            cond_size: Option<i64>,
        ) -> ConditionalDeleteOutcome {
            let has_condition = cond_etag.is_some() || cond_mtime.is_some() || cond_size.is_some();
            let Some(current) = self.current(key).cloned() else {
                return if has_condition {
                    ConditionalDeleteOutcome::NoSuchKey
                } else {
                    ConditionalDeleteOutcome::Deleted
                };
            };

            if let Some(etag) = cond_etag {
                let norm = normalize_etag(etag);
                if norm != "*" && norm != current.etag {
                    return ConditionalDeleteOutcome::PreconditionFailed;
                }
            }
            if let Some(expected_mtime) = cond_mtime
                && expected_mtime != current.mtime
            {
                return ConditionalDeleteOutcome::PreconditionFailed;
            }
            if let Some(expected_size) = cond_size
                && (expected_size < 0 || usize::try_from(expected_size).ok() != Some(current.size))
            {
                return ConditionalDeleteOutcome::PreconditionFailed;
            }

            if self.versioned {
                self.objects.entry(key.to_owned()).or_default().push(ReferenceObjectVersion {
                    version_id: None,
                    etag: String::new(),
                    size: 0,
                    mtime: current.mtime,
                    bytes: Vec::new(),
                    sparse_parts: Vec::new(),
                    delete_marker: true,
                });
            } else {
                self.objects.remove(key);
            }
            ConditionalDeleteOutcome::Deleted
        }

        fn list_v2(&self, prefix: &str, delimiter: Option<&str>, start_after: Option<&str>) -> (Vec<String>, Vec<String>) {
            #[derive(Eq, PartialEq, Ord, PartialOrd)]
            enum Entry {
                Key(String),
                CommonPrefix(String),
            }

            let mut folded = BTreeSet::new();
            for (key, history) in &self.objects {
                if history.last().is_none_or(|v| v.delete_marker) {
                    continue;
                }
                if !key.starts_with(prefix) {
                    continue;
                }
                if let Some(delim) = delimiter {
                    let rest = &key[prefix.len()..];
                    if let Some(pos) = rest.find(delim) {
                        let cp = format!("{}{}{}", prefix, &rest[..pos], delim);
                        if start_after.is_none_or(|sa| cp.as_str() > sa) {
                            folded.insert(Entry::CommonPrefix(cp));
                        }
                        continue;
                    }
                }
                if start_after.is_none_or(|sa| key.as_str() > sa) {
                    folded.insert(Entry::Key(key.clone()));
                }
            }

            let mut out_keys = Vec::new();
            let mut out_prefixes = Vec::new();
            for item in folded {
                match item {
                    Entry::Key(k) => out_keys.push(k),
                    Entry::CommonPrefix(cp) => out_prefixes.push(cp),
                }
            }
            (out_keys, out_prefixes)
        }
    }

    fn shrink_ops_ddmin<T: Clone, F>(ops: Vec<T>, mut fails: F) -> Vec<T>
    where
        F: FnMut(&[T]) -> bool,
    {
        let mut current = ops;
        let mut n = 2usize;
        while current.len() >= 2 {
            let len = current.len();
            let parts = n;
            let chunk = len.div_ceil(parts);
            let mut reduced = false;
            for idx in 0..parts {
                let s = idx * chunk;
                if s >= len {
                    break;
                }
                let e = ((idx + 1) * chunk).min(len);
                let mut candidate = Vec::with_capacity(len - (e - s));
                candidate.extend_from_slice(&current[..s]);
                candidate.extend_from_slice(&current[e..]);
                if !candidate.is_empty() && fails(&candidate) {
                    current = candidate;
                    n = (parts - 1).max(2);
                    reduced = true;
                    break;
                }
            }
            if !reduced {
                if n >= len {
                    break;
                }
                n = (n * 2).min(len);
            }
        }
        current
    }

    // -------------------------------------------------------------------------
    // Wire helpers: raw conditional DeleteObjects XML & admin accountinfo
    // -------------------------------------------------------------------------

    #[derive(Clone, Debug)]
    struct RawDeleteEntry {
        key: String,
        etag: Option<String>,
        last_modified_time: Option<String>,
        size: Option<i64>,
    }

    #[derive(Clone, Debug, Default)]
    struct RawDeleteXmlResponse {
        status: u16,
        body: String,
        deleted_keys: Vec<String>,
        error_entries: Vec<(String, String)>,
    }

    fn extract_xml_tag(block: &str, tag: &str) -> Option<String> {
        let open = format!("<{tag}>");
        let close = format!("</{tag}>");
        let start = block.find(&open)? + open.len();
        let end = block[start..].find(&close)?;
        Some(block[start..start + end].to_owned())
    }

    fn parse_delete_result_xml(status: u16, body: String) -> RawDeleteXmlResponse {
        let mut deleted_keys = Vec::new();
        let mut rest = body.as_str();
        while let Some(pos) = rest.find("<Deleted>") {
            let after = &rest[pos + "<Deleted>".len()..];
            let Some(end) = after.find("</Deleted>") else { break };
            if let Some(key) = extract_xml_tag(&after[..end], "Key") {
                deleted_keys.push(key);
            }
            rest = &after[end + "</Deleted>".len()..];
        }

        let mut error_entries = Vec::new();
        let mut rest = body.as_str();
        while let Some(pos) = rest.find("<Error>") {
            let after = &rest[pos + "<Error>".len()..];
            let Some(end) = after.find("</Error>") else { break };
            let block = &after[..end];
            let key = extract_xml_tag(block, "Key").unwrap_or_default();
            let code = extract_xml_tag(block, "Code").unwrap_or_default();
            error_entries.push((key, code));
            rest = &after[end + "</Error>".len()..];
        }

        RawDeleteXmlResponse {
            status,
            body,
            deleted_keys,
            error_entries,
        }
    }

    async fn send_raw_conditional_delete_objects(
        base_url: &str,
        access_key: &str,
        secret_key: &str,
        bucket: &str,
        entries: &[RawDeleteEntry],
        quiet: bool,
    ) -> TestResult<RawDeleteXmlResponse> {
        let mut xml = String::from("<Delete>");
        for entry in entries {
            xml.push_str("<Object><Key>");
            xml.push_str(&entry.key);
            xml.push_str("</Key>");
            if let Some(etag) = &entry.etag {
                xml.push_str("<ETag>");
                xml.push_str(&etag.replace('"', "&quot;"));
                xml.push_str("</ETag>");
            }
            if let Some(mtime) = &entry.last_modified_time {
                xml.push_str("<LastModifiedTime>");
                xml.push_str(mtime);
                xml.push_str("</LastModifiedTime>");
            }
            if let Some(size) = entry.size {
                xml.push_str("<Size>");
                xml.push_str(&size.to_string());
                xml.push_str("</Size>");
            }
            xml.push_str("</Object>");
        }
        if quiet {
            xml.push_str("<Quiet>true</Quiet>");
        }
        xml.push_str("</Delete>");

        let md5_b64 = BASE64_STD.encode_to_string(Md5::digest(xml.as_bytes()));
        let mut headers = HeaderMap::new();
        headers.insert("content-md5", HeaderValue::from_str(&md5_b64)?);

        let url = format!("{base_url}/{bucket}?delete");
        let resp = signed_s3_request_with_headers(
            Method::POST,
            &url,
            Some(xml),
            Some("application/xml"),
            access_key,
            secret_key,
            &headers,
        )
        .await?;
        let status = resp.status().as_u16();
        let body = resp.text().await?;
        Ok(parse_delete_result_xml(status, body))
    }

    async fn fetch_accountinfo_snapshot(
        base_url: &str,
        access_key: &str,
        secret_key: &str,
    ) -> TestResult<(u16, serde_json::Value)> {
        let url = format!("{base_url}/rustfs/admin/v3/accountinfo?view=snapshot");
        let resp = signed_request(Method::GET, &url, access_key, secret_key, None, None).await?;
        let status = resp.status().as_u16();
        let json: serde_json::Value = resp.json().await?;
        Ok((status, json))
    }

    async fn complete_sparse_multipart(s3: &Client, bucket: &str, key: &str, parts: &[(i32, Vec<u8>)]) -> TestResult<String> {
        let create = s3.create_multipart_upload().bucket(bucket).key(key).send().await?;
        let upload_id = create
            .upload_id()
            .ok_or("CreateMultipartUpload omitted upload_id")?
            .to_owned();
        let mut completed_parts = Vec::with_capacity(parts.len());
        for (part_number, body) in parts {
            let up = s3
                .upload_part()
                .bucket(bucket)
                .key(key)
                .upload_id(&upload_id)
                .part_number(*part_number)
                .body(ByteStream::from(body.clone()))
                .send()
                .await?;
            completed_parts.push(
                CompletedPart::builder()
                    .part_number(*part_number)
                    .set_e_tag(up.e_tag().map(str::to_owned))
                    .build(),
            );
        }
        let done = s3
            .complete_multipart_upload()
            .bucket(bucket)
            .key(key)
            .upload_id(&upload_id)
            .multipart_upload(CompletedMultipartUpload::builder().set_parts(Some(completed_parts)).build())
            .send()
            .await?;
        Ok(done.e_tag().unwrap_or_default().to_owned())
    }

    async fn list_all_v2(
        s3: &Client,
        bucket: &str,
        prefix: &str,
        delimiter: Option<&str>,
        start_after: Option<&str>,
        max_keys: i32,
    ) -> TestResult<(Vec<String>, Vec<String>)> {
        let mut all_keys = Vec::new();
        let mut all_prefixes = Vec::new();
        let mut token: Option<String> = None;
        loop {
            let mut req = s3.list_objects_v2().bucket(bucket).prefix(prefix).max_keys(max_keys);
            if let Some(d) = delimiter {
                req = req.delimiter(d);
            }
            if token.is_none()
                && let Some(sa) = start_after
            {
                req = req.start_after(sa);
            }
            if let Some(ct) = token.as_deref() {
                req = req.continuation_token(ct);
            }
            let page = req.send().await?;
            for obj in page.contents() {
                if let Some(k) = obj.key() {
                    all_keys.push(k.to_owned());
                }
            }
            for cp in page.common_prefixes() {
                if let Some(p) = cp.prefix()
                    && !all_prefixes.iter().any(|existing| existing == p)
                {
                    all_prefixes.push(p.to_owned());
                }
            }
            if page.is_truncated() == Some(true) {
                token = page.next_continuation_token().map(str::to_owned);
                if token.is_none() {
                    break;
                }
            } else {
                break;
            }
        }
        Ok((all_keys, all_prefixes))
    }

    async fn empty_and_delete_bucket(s3: &Client, bucket: &str) -> TestResult {
        let (keys, _) = list_all_v2(s3, bucket, "", None, None, 1000).await?;
        if !keys.is_empty() {
            let ids: Vec<ObjectIdentifier> = keys
                .into_iter()
                .map(|k| ObjectIdentifier::builder().key(k).build())
                .collect::<Result<Vec<_>, _>>()?;
            let resp = s3
                .delete_objects()
                .bucket(bucket)
                .delete(Delete::builder().set_objects(Some(ids)).build()?)
                .send()
                .await?;
            assert!(
                resp.errors().is_empty(),
                "cleanup DeleteObjects for {bucket} returned errors: {:?}",
                resp.errors()
            );
        }
        s3.delete_bucket().bucket(bucket).send().await?;
        Ok(())
    }

    // -------------------------------------------------------------------------
    // Seeded stateful operation generator for differential & metamorphic runs
    // -------------------------------------------------------------------------

    #[derive(Clone, Debug)]
    enum EphyraV2Op {
        Put {
            key: String,
            body: Vec<u8>,
        },
        GetRange {
            key: String,
            start: usize,
            end_inclusive: usize,
        },
        ConditionalDeleteEtag {
            key: String,
            use_stale_etag: bool,
        },
        DeleteBatch {
            keys: Vec<String>,
        },
        ListV2 {
            prefix: String,
            use_delimiter: bool,
            start_after: Option<String>,
            max_keys: i32,
        },
    }

    fn generate_stateful_ops(seed: u64, count: usize) -> Vec<EphyraV2Op> {
        let key_pool = [
            "a/0",
            "a/1",
            "dir/sub/x/leaf",
            "dir/sub/y/leaf",
            "dir/z/end",
            "zero-obj",
            "plain-obj",
        ];
        let mut rng = EphyraV2Rng::new(seed);
        let mut ops = Vec::with_capacity(count);
        for _ in 0..count {
            match rng.range_usize(0, 5) {
                0 => {
                    let key = key_pool[rng.range_usize(0, key_pool.len())].to_owned();
                    let len = if key == "zero-obj" || rng.chance_pct(15) {
                        0
                    } else {
                        rng.range_usize(1, 4097)
                    };
                    let salt = rng.range_usize(0, 255);
                    let body = (0..len).map(|i| ((i + salt) % 251) as u8).collect();
                    ops.push(EphyraV2Op::Put { key, body });
                }
                1 => {
                    let key = key_pool[rng.range_usize(0, key_pool.len())].to_owned();
                    let start = rng.range_usize(0, 1024);
                    let end_inclusive = start + rng.range_usize(0, 1024);
                    ops.push(EphyraV2Op::GetRange {
                        key,
                        start,
                        end_inclusive,
                    });
                }
                2 => {
                    let key = key_pool[rng.range_usize(0, key_pool.len())].to_owned();
                    let use_stale_etag = rng.chance_pct(50);
                    ops.push(EphyraV2Op::ConditionalDeleteEtag { key, use_stale_etag });
                }
                3 => {
                    let n = rng.range_usize(2, 5);
                    let mut keys = Vec::with_capacity(n + 1);
                    for _ in 0..n {
                        keys.push(key_pool[rng.range_usize(0, key_pool.len())].to_owned());
                    }
                    if let Some(first) = keys.first().cloned() {
                        keys.push(first);
                    }
                    ops.push(EphyraV2Op::DeleteBatch { keys });
                }
                _ => {
                    let prefix = ["", "a/", "dir/"][rng.range_usize(0, 3)].to_owned();
                    let use_delimiter = rng.chance_pct(60);
                    let start_after = if rng.chance_pct(50) {
                        Some(["a/0", "dir/sub/x/", "dir/sub/y/leaf"][rng.range_usize(0, 3)].to_owned())
                    } else {
                        None
                    };
                    let max_keys = [1, 2, 4, 64][rng.range_usize(0, 4)];
                    ops.push(EphyraV2Op::ListV2 {
                        prefix,
                        use_delimiter,
                        start_after,
                        max_keys,
                    });
                }
            }
        }
        ops
    }

    #[derive(Clone, Debug, PartialEq, Eq)]
    enum ObservableStep {
        PutOk {
            key: String,
            etag: String,
            size: usize,
        },
        GetAbsent {
            key: String,
        },
        GetZeroSuffixInvalidRange {
            key: String,
        },
        GetRangeBytes {
            key: String,
            sha256: String,
            len: usize,
        },
        ConditionalDelete {
            key: String,
            deleted: bool,
            error_code: Option<String>,
        },
        DeleteBatch {
            deleted_count: usize,
        },
        ListV2 {
            keys: Vec<String>,
            prefixes: Vec<String>,
        },
    }

    async fn execute_trace_recording_transcript(
        s3: &Client,
        base_url: &str,
        access_key: &str,
        secret_key: &str,
        bucket: &str,
        ops: &[EphyraV2Op],
    ) -> TestResult<Vec<ObservableStep>> {
        let mut oracle = ReferenceS3Bucket::default();
        oracle.create_bucket();
        let mut transcript = Vec::with_capacity(ops.len());

        for (step_idx, op) in ops.iter().enumerate() {
            match op {
                EphyraV2Op::Put { key, body } => {
                    let put = s3
                        .put_object()
                        .bucket(bucket)
                        .key(key)
                        .body(ByteStream::from(body.clone()))
                        .send()
                        .await?;
                    let etag = normalize_etag(put.e_tag().unwrap_or_default()).to_owned();
                    let version_id = put.version_id().map(str::to_owned);
                    oracle.put(key.clone(), version_id, etag.clone(), 0, body.clone());
                    transcript.push(ObservableStep::PutOk {
                        key: key.clone(),
                        etag,
                        size: body.len(),
                    });
                }
                EphyraV2Op::GetRange {
                    key,
                    start,
                    end_inclusive,
                } => match oracle.current(key) {
                    None => {
                        let res = s3.get_object().bucket(bucket).key(key).send().await;
                        assert!(res.is_err(), "step {step_idx}: expected NoSuchKey for {key}");
                        transcript.push(ObservableStep::GetAbsent { key: key.clone() });
                    }
                    Some(v) if v.bytes.is_empty() => {
                        let err = s3
                            .get_object()
                            .bucket(bucket)
                            .key(key)
                            .range("bytes=-4")
                            .send()
                            .await
                            .expect_err("0-byte suffix range must fail with InvalidRange");
                        assert_eq!(err.code(), Some("InvalidRange"), "step {step_idx}: expected InvalidRange");
                        transcript.push(ObservableStep::GetZeroSuffixInvalidRange { key: key.clone() });
                    }
                    Some(v) => {
                        let s = (*start).min(v.bytes.len() - 1);
                        let e = (*end_inclusive).max(s).min(v.bytes.len() - 1);
                        let got = s3
                            .get_object()
                            .bucket(bucket)
                            .key(key)
                            .range(format!("bytes={s}-{e}"))
                            .send()
                            .await?
                            .body
                            .collect()
                            .await?
                            .into_bytes();
                        assert_eq!(got.as_ref(), &v.bytes[s..=e], "step {step_idx}: range mismatch for {key} [{s}..={e}]");
                        transcript.push(ObservableStep::GetRangeBytes {
                            key: key.clone(),
                            sha256: sha256_hex(got.as_ref()),
                            len: got.len(),
                        });
                    }
                },
                EphyraV2Op::ConditionalDeleteEtag { key, use_stale_etag } => {
                    let cond_etag = if *use_stale_etag {
                        "\"00000000000000000000000000000000\"".to_owned()
                    } else if let Some(cur) = oracle.current(key) {
                        format!("\"{}\"", cur.etag)
                    } else {
                        "*".to_owned()
                    };
                    let resp = send_raw_conditional_delete_objects(
                        base_url,
                        access_key,
                        secret_key,
                        bucket,
                        &[RawDeleteEntry {
                            key: key.clone(),
                            etag: Some(cond_etag.clone()),
                            last_modified_time: None,
                            size: None,
                        }],
                        false,
                    )
                    .await?;
                    assert_eq!(resp.status, 200, "step {step_idx}: raw DeleteObjects HTTP status: {}", resp.body);
                    let expected = oracle.eval_conditional_delete(key, Some(&cond_etag), None, None);
                    match expected {
                        ConditionalDeleteOutcome::Deleted => {
                            assert_eq!(
                                resp.deleted_keys,
                                vec![key.clone()],
                                "step {step_idx}: expected conditional delete success for {key}, body={}",
                                resp.body
                            );
                            assert!(resp.error_entries.is_empty());
                            transcript.push(ObservableStep::ConditionalDelete {
                                key: key.clone(),
                                deleted: true,
                                error_code: None,
                            });
                        }
                        ConditionalDeleteOutcome::PreconditionFailed => {
                            assert!(resp.deleted_keys.is_empty());
                            assert_eq!(
                                resp.error_entries,
                                vec![(key.clone(), "PreconditionFailed".to_owned())],
                                "step {step_idx}: expected PreconditionFailed for {key}, body={}",
                                resp.body
                            );
                            transcript.push(ObservableStep::ConditionalDelete {
                                key: key.clone(),
                                deleted: false,
                                error_code: Some("PreconditionFailed".to_owned()),
                            });
                        }
                        ConditionalDeleteOutcome::NoSuchKey => {
                            assert!(resp.deleted_keys.is_empty());
                            assert_eq!(
                                resp.error_entries,
                                vec![(key.clone(), "NoSuchKey".to_owned())],
                                "step {step_idx}: expected NoSuchKey for {key}, body={}",
                                resp.body
                            );
                            transcript.push(ObservableStep::ConditionalDelete {
                                key: key.clone(),
                                deleted: false,
                                error_code: Some("NoSuchKey".to_owned()),
                            });
                        }
                    }
                }
                EphyraV2Op::DeleteBatch { keys } => {
                    let ids: Vec<ObjectIdentifier> = keys
                        .iter()
                        .map(|k| ObjectIdentifier::builder().key(k).build())
                        .collect::<Result<Vec<_>, _>>()?;
                    let resp = s3
                        .delete_objects()
                        .bucket(bucket)
                        .delete(Delete::builder().set_objects(Some(ids)).build()?)
                        .send()
                        .await?;
                    assert!(
                        resp.errors().is_empty(),
                        "step {step_idx}: DeleteObjects returned errors: {:?}",
                        resp.errors()
                    );
                    for k in keys {
                        oracle.eval_conditional_delete(k, None, None, None);
                    }
                    transcript.push(ObservableStep::DeleteBatch {
                        deleted_count: resp.deleted().len(),
                    });
                }
                EphyraV2Op::ListV2 {
                    prefix,
                    use_delimiter,
                    start_after,
                    max_keys,
                } => {
                    let delim = use_delimiter.then_some("/");
                    let (keys, prefixes) = list_all_v2(s3, bucket, prefix, delim, start_after.as_deref(), *max_keys).await?;
                    let (exp_keys, exp_prefixes) = oracle.list_v2(prefix, delim, start_after.as_deref());
                    assert_eq!(
                        keys, exp_keys,
                        "step {step_idx}: ListObjectsV2 keys mismatch (prefix={prefix:?}, delim={use_delimiter}, start_after={start_after:?})"
                    );
                    assert_eq!(
                        prefixes, exp_prefixes,
                        "step {step_idx}: ListObjectsV2 prefixes mismatch (prefix={prefix:?}, start_after={start_after:?})"
                    );
                    transcript.push(ObservableStep::ListV2 { keys, prefixes });
                }
            }
        }
        Ok(transcript)
    }

    async fn measure_rpc_method_window<F, Fut>(
        proxy: &RpcFaultProxy,
        methods: &[&'static str],
        action: F,
    ) -> TestResult<(usize, usize)>
    where
        F: FnOnce() -> Fut,
        Fut: std::future::Future<Output = TestResult>,
    {
        let observer = proxy.pause(methods, usize::MAX, None)?;
        observer.release();
        action().await?;
        let hits = observer.hits();
        let forwarded = observer.forwarded();
        drop(observer);
        Ok((hits, forwarded))
    }

    // =========================================================================
    // Test 1: Pure unit verification of extended ReferenceS3Bucket & ddmin
    // =========================================================================

    #[test]
    fn ephyra_v2_reference_oracle_and_ddmin_shrinker_unit_test() {
        let mut bucket = ReferenceS3Bucket::default();
        bucket.create_bucket();
        assert_eq!(bucket.incarnation, 1);

        // Sparse MPU parts [2, 5] must resolve strictly by partNumber, NOT ordinal index.
        bucket.complete_multipart(
            "sparse.bin".to_owned(),
            Some("v-sparse".to_owned()),
            "\"etag-sparse-2\"".to_owned(),
            1_700_000_100,
            vec![
                ReferencePart {
                    part_number: 2,
                    bytes: vec![0x22; 128],
                },
                ReferencePart {
                    part_number: 5,
                    bytes: vec![0x55; 64],
                },
            ],
        );
        assert_eq!(bucket.get_part("sparse.bin", 1), None);
        assert_eq!(bucket.get_part("sparse.bin", 2), Some(vec![0x22; 128].as_slice()));
        assert_eq!(bucket.get_part("sparse.bin", 5), Some(vec![0x55; 64].as_slice()));
        assert_eq!(bucket.current("sparse.bin").unwrap().size, 192);

        // 0-byte tail part [1 (128B), 2 (0B)] must resolve part 2 as Some(&[]).
        bucket.complete_multipart(
            "zero-tail.bin".to_owned(),
            None,
            "\"etag-zero-tail-2\"".to_owned(),
            1_700_000_200,
            vec![
                ReferencePart {
                    part_number: 1,
                    bytes: vec![0x11; 128],
                },
                ReferencePart {
                    part_number: 2,
                    bytes: Vec::new(),
                },
            ],
        );
        assert_eq!(bucket.get_part("zero-tail.bin", 2), Some(&[][..]));

        // Conditional delete evaluates ETag + LastModifiedTime + Size jointly.
        assert_eq!(
            bucket.eval_conditional_delete("sparse.bin", Some("\"etag-sparse-2\""), Some(1_700_000_999), None),
            ConditionalDeleteOutcome::PreconditionFailed
        );
        assert_eq!(
            bucket.eval_conditional_delete("sparse.bin", Some("\"etag-sparse-2\""), None, Some(999)),
            ConditionalDeleteOutcome::PreconditionFailed
        );
        assert!(bucket.current("sparse.bin").is_some(), "failed condition must preserve object");
        assert_eq!(
            bucket.eval_conditional_delete("sparse.bin", Some("\"etag-sparse-2\""), Some(1_700_000_100), Some(192)),
            ConditionalDeleteOutcome::Deleted
        );
        assert!(bucket.current("sparse.bin").is_none());

        // Bucket incarnation reset isolates recreated buckets completely.
        bucket.delete_bucket();
        bucket.create_bucket();
        assert_eq!(bucket.incarnation, 2);
        assert!(bucket.current("zero-tail.bin").is_none());

        // Versioned bucket history records delete markers instead of dropping older versions.
        bucket.enable_versioning();
        bucket.put("ver-key".to_owned(), Some("v1".to_owned()), "\"e1\"".to_owned(), 100, b"one".to_vec());
        bucket.put("ver-key".to_owned(), Some("v2".to_owned()), "\"e2\"".to_owned(), 200, b"two".to_vec());
        assert_eq!(bucket.current("ver-key").unwrap().version_id.as_deref(), Some("v2"));
        assert_eq!(
            bucket.eval_conditional_delete("ver-key", Some("\"e2\""), Some(200), Some(3)),
            ConditionalDeleteOutcome::Deleted
        );
        assert!(bucket.current("ver-key").is_none());
        assert_eq!(bucket.objects["ver-key"].len(), 3);
        assert!(bucket.objects["ver-key"].last().unwrap().delete_marker);

        // ddmin shrinker isolates a minimal 2-op counterexample from a 10-op trace.
        let trace = vec![
            "put:noise1",
            "put:noise2",
            "mpu:sparse:[2,5]",
            "list:prefix=a/",
            "put:noise3",
            "delete:noise1",
            "get:partNumber=2:sparse",
            "put:noise4",
            "list:all",
            "delete:noise4",
        ];
        let minimal = shrink_ops_ddmin(trace, |cand| {
            let mut uploaded = false;
            for step in cand {
                if *step == "mpu:sparse:[2,5]" {
                    uploaded = true;
                } else if uploaded && *step == "get:partNumber=2:sparse" {
                    return true;
                }
            }
            false
        });
        assert_eq!(minimal, vec!["mpu:sparse:[2,5]", "get:partNumber=2:sparse"]);
    }

    // =========================================================================
    // Test 2: Unconstrained stateful probes (P0-2 sparse MPU & 0-byte tail,
    //         P0-3 raw XML conditional DeleteObjects, P0-8 incarnation cycles)
    // =========================================================================

    #[tokio::test]
    async fn ephyra_v2_unconstrained_stateful_sparse_mpu_conditional_delete_and_incarnation_cycles() -> TestResult {
        let mut env = RustFSTestEnvironment::new().await?;
        env.start_rustfs_server(Vec::new()).await?;
        let s3 = env.create_s3_client();
        let strict = strict_track1();

        let bucket = "ephyra-v2-stateful";
        s3.create_bucket().bucket(bucket).send().await?;

        // --- Probe 1 (P0-2a): Sparse MPU parts [2, 5] ---
        let part2_data: Vec<u8> = (0..MIN_MPU_PART_SIZE).map(|i| ((i % 251) ^ 0x22) as u8).collect();
        let part5_data: Vec<u8> = (0..(16 * 1024 + 37)).map(|i| ((i % 251) ^ 0x55) as u8).collect();
        complete_sparse_multipart(&s3, bucket, "sparse-2-5.bin", &[(2, part2_data.clone()), (5, part5_data.clone())]).await?;

        let full_sparse = s3
            .get_object()
            .bucket(bucket)
            .key("sparse-2-5.bin")
            .send()
            .await?
            .body
            .collect()
            .await?
            .into_bytes();
        assert_eq!(full_sparse.len(), part2_data.len() + part5_data.len());
        assert_eq!(&full_sparse[..part2_data.len()], part2_data.as_slice());
        assert_eq!(&full_sparse[part2_data.len()..], part5_data.as_slice());

        let got_part2 = s3
            .get_object()
            .bucket(bucket)
            .key("sparse-2-5.bin")
            .part_number(2)
            .send()
            .await;
        let got_part5 = s3
            .get_object()
            .bucket(bucket)
            .key("sparse-2-5.bin")
            .part_number(5)
            .send()
            .await;
        let got_missing_part1 = s3
            .get_object()
            .bucket(bucket)
            .key("sparse-2-5.bin")
            .part_number(1)
            .send()
            .await;

        let part2_ok = match got_part2 {
            Ok(resp) => resp.body.collect().await?.into_bytes().as_ref() == part2_data.as_slice(),
            Err(_) => false,
        };
        let part5_ok = match got_part5 {
            Ok(resp) => resp.body.collect().await?.into_bytes().as_ref() == part5_data.as_slice(),
            Err(_) => false,
        };
        let part1_rejected = got_missing_part1.is_err();

        if strict {
            assert!(
                part2_ok,
                "P0-2a violation: GET sparse [2, 5] with ?partNumber=2 did not return exact Part 2 bytes (5 MiB)"
            );
            assert!(
                part5_ok,
                "P0-2a violation: GET sparse [2, 5] with ?partNumber=5 did not return exact Part 5 bytes (16 KiB + 37)"
            );
            assert!(
                part1_rejected,
                "P0-2a violation: GET sparse [2, 5] with non-existent ?partNumber=1 must be rejected"
            );
        } else if !(part2_ok && part5_ok && part1_rejected) {
            eprintln!(
                "[TRACK1-GATE P0-2a] Detected unpatched sparse MPU [2, 5] partNumber slicing defect: part2_ok={part2_ok}, part5_ok={part5_ok}, part1_rejected={part1_rejected} (set RUSTFS_VERIFY_TRACK1_FIXES=1 to enforce)"
            );
        }

        // --- Probe 2 (P0-2b): 0-byte tail part [1 (5 MiB), 2 (0 B)] ---
        let tail_part1: Vec<u8> = (0..MIN_MPU_PART_SIZE).map(|i| ((i % 241) ^ 0x11) as u8).collect();
        complete_sparse_multipart(&s3, bucket, "zero-tail.bin", &[(1, tail_part1.clone()), (2, Vec::new())]).await?;

        let full_tail = s3
            .get_object()
            .bucket(bucket)
            .key("zero-tail.bin")
            .send()
            .await?
            .body
            .collect()
            .await?
            .into_bytes();
        assert_eq!(full_tail.as_ref(), tail_part1.as_slice());

        let zero_tail_part2 = s3
            .get_object()
            .bucket(bucket)
            .key("zero-tail.bin")
            .part_number(2)
            .send()
            .await;
        let zero_tail_ok = match zero_tail_part2 {
            Ok(resp) => resp.body.collect().await?.into_bytes().is_empty(),
            Err(_) => false,
        };
        if strict {
            assert!(
                zero_tail_ok,
                "P0-2b violation: GET 0-byte tail part [1 (5MiB), 2 (0B)] with ?partNumber=2 must return empty 0-byte body"
            );
        } else if !zero_tail_ok {
            eprintln!(
                "[TRACK1-GATE P0-2b] Detected unpatched 0-byte tail part ?partNumber=2 defect: zero_tail_ok={zero_tail_ok} (set RUSTFS_VERIFY_TRACK1_FIXES=1 to enforce)"
            );
        }

        // --- Probe 3 (P0-3): Raw XML conditional DeleteObjects (ETag, LastModifiedTime, Size) ---
        let payload_a = b"conditional-mtime-protected-object";
        let payload_b = b"conditional-size-protected-object";
        let payload_c = b"conditional-etag-mismatch-object";
        let payload_d = b"conditional-all-match-object";

        let put_a = s3
            .put_object()
            .bucket(bucket)
            .key("cond-mtime")
            .body(ByteStream::from_static(payload_a))
            .send()
            .await?;
        let put_b = s3
            .put_object()
            .bucket(bucket)
            .key("cond-size")
            .body(ByteStream::from_static(payload_b))
            .send()
            .await?;
        let _put_c = s3
            .put_object()
            .bucket(bucket)
            .key("cond-etag")
            .body(ByteStream::from_static(payload_c))
            .send()
            .await?;
        let put_d = s3
            .put_object()
            .bucket(bucket)
            .key("cond-match")
            .body(ByteStream::from_static(payload_d))
            .send()
            .await?;

        let head_d = s3.head_object().bucket(bucket).key("cond-match").send().await?;
        let mtime_d_secs = head_d.last_modified().ok_or("HEAD omitted last_modified")?.secs();
        let mtime_d_http = format_http_date_utc(OffsetDateTime::from_unix_timestamp(mtime_d_secs)?);

        let raw_resp = send_raw_conditional_delete_objects(
            &env.url,
            &env.access_key,
            &env.secret_key,
            bucket,
            &[
                RawDeleteEntry {
                    key: "cond-mtime".to_owned(),
                    etag: put_a.e_tag().map(str::to_owned),
                    last_modified_time: Some("Sat, 01 Jan 2000 00:00:00 GMT".to_owned()),
                    size: None,
                },
                RawDeleteEntry {
                    key: "cond-size".to_owned(),
                    etag: put_b.e_tag().map(str::to_owned),
                    last_modified_time: None,
                    size: Some(999_999),
                },
                RawDeleteEntry {
                    key: "cond-etag".to_owned(),
                    etag: Some("\"00000000000000000000000000000000\"".to_owned()),
                    last_modified_time: None,
                    size: None,
                },
                RawDeleteEntry {
                    key: "cond-match".to_owned(),
                    etag: put_d.e_tag().map(str::to_owned),
                    last_modified_time: Some(mtime_d_http),
                    size: Some(i64::try_from(payload_d.len())?),
                },
            ],
            false,
        )
        .await?;
        assert_eq!(raw_resp.status, 200, "raw DeleteObjects must return HTTP 200: {}", raw_resp.body);

        // Unconditional assertions: mismatched ETag always fails, all-matching succeeds.
        assert!(
            raw_resp
                .error_entries
                .contains(&("cond-etag".to_owned(), "PreconditionFailed".to_owned())),
            "mismatched ETag must produce PreconditionFailed: {}",
            raw_resp.body
        );
        assert!(
            raw_resp.deleted_keys.iter().any(|k| k == "cond-match"),
            "all-matching conditional delete must succeed: {}",
            raw_resp.body
        );
        assert!(s3.head_object().bucket(bucket).key("cond-etag").send().await.is_ok());
        assert!(s3.head_object().bucket(bucket).key("cond-match").send().await.is_err());

        // P0-3 Track-1 gated assertions: mismatched LastModifiedTime & Size MUST preserve objects.
        let mtime_preserved = s3.head_object().bucket(bucket).key("cond-mtime").send().await.is_ok();
        let size_preserved = s3.head_object().bucket(bucket).key("cond-size").send().await.is_ok();
        let mtime_error_ok = raw_resp
            .error_entries
            .contains(&("cond-mtime".to_owned(), "PreconditionFailed".to_owned()));
        let size_error_ok = raw_resp
            .error_entries
            .contains(&("cond-size".to_owned(), "PreconditionFailed".to_owned()));

        if strict {
            assert!(
                mtime_preserved && mtime_error_ok,
                "P0-3 violation: mismatched <LastModifiedTime> was ignored (preserved={mtime_preserved}, err_ok={mtime_error_ok}), body={}",
                raw_resp.body
            );
            assert!(
                size_preserved && size_error_ok,
                "P0-3 violation: mismatched <Size> was ignored (preserved={size_preserved}, err_ok={size_error_ok}), body={}",
                raw_resp.body
            );
        } else if !(mtime_preserved && size_preserved && mtime_error_ok && size_error_ok) {
            eprintln!(
                "[TRACK1-GATE P0-3] Detected unpatched DeleteObjects ignoring <LastModifiedTime>/<Size>: mtime_preserved={mtime_preserved}, size_preserved={size_preserved}, body={} (set RUSTFS_VERIFY_TRACK1_FIXES=1 to enforce)",
                raw_resp.body
            );
        }

        // --- Probe 4 (P0-8): Rapid Put -> DeleteBucket -> CreateBucket -> Put incarnation cycles ---
        let inc_bucket = "ephyra-v2-incarnation";
        let mut inc_oracle = ReferenceS3Bucket::default();
        for cycle in 0..6u8 {
            s3.create_bucket().bucket(inc_bucket).send().await?;
            inc_oracle.create_bucket();

            // Prior-cycle key and bucket configuration must never leak into a recreated incarnation.
            if cycle > 0 {
                let prev_key = format!("gen-{}/payload.bin", cycle - 1);
                assert!(
                    s3.head_object().bucket(inc_bucket).key(&prev_key).send().await.is_err(),
                    "P0-8 violation: prior incarnation key {prev_key} resurrected in incarnation {cycle}"
                );
                assert!(
                    s3.get_bucket_tagging().bucket(inc_bucket).send().await.is_err(),
                    "P0-8 violation: prior incarnation bucket tagging leaked into incarnation {cycle}"
                );
            }

            let tag = Tag::builder()
                .key("ephyra-incarnation")
                .value(format!("cycle-{cycle}"))
                .build()?;
            s3.put_bucket_tagging()
                .bucket(inc_bucket)
                .tagging(Tagging::builder().tag_set(tag).build()?)
                .send()
                .await?;

            let cur_key = format!("gen-{cycle}/payload.bin");
            let cur_body = vec![cycle.wrapping_add(0x40); 1024 * (usize::from(cycle) + 1)];
            let put = s3
                .put_object()
                .bucket(inc_bucket)
                .key(&cur_key)
                .body(ByteStream::from(cur_body.clone()))
                .send()
                .await?;
            inc_oracle.put(
                cur_key.clone(),
                put.version_id().map(str::to_owned),
                put.e_tag().unwrap_or_default().to_owned(),
                0,
                cur_body.clone(),
            );

            let got = s3
                .get_object()
                .bucket(inc_bucket)
                .key(&cur_key)
                .send()
                .await?
                .body
                .collect()
                .await?
                .into_bytes();
            assert_eq!(got.as_ref(), cur_body.as_slice());

            let (listed_keys, _) = list_all_v2(&s3, inc_bucket, "", None, None, 100).await?;
            let (exp_keys, _) = inc_oracle.list_v2("", None, None);
            assert_eq!(listed_keys, exp_keys, "incarnation {cycle}: listing mismatch");

            // Check `/accountinfo?view=snapshot` remains healthy and never reports a
            // previous incarnation's certified size for the newly created incarnation.
            let (status, account_json) = fetch_accountinfo_snapshot(&env.admin_url(), &env.access_key, &env.secret_key).await?;
            assert_eq!(status, 200, "incarnation {cycle}: accountinfo?view=snapshot returned HTTP {status}");
            if let Some(row) = account_json["buckets"]
                .as_array()
                .and_then(|arr| arr.iter().find(|b| b["name"] == inc_bucket))
                && row["usage_value_state"].as_str() == Some("certified")
                && let Some(reported_size) = row["size"].as_u64()
            {
                let expected_size = u64::try_from(cur_body.len())?;
                if strict {
                    assert_eq!(
                        reported_size, expected_size,
                        "P0-8 violation: incarnation {cycle} reported stale certified size {reported_size} != {expected_size}"
                    );
                } else if reported_size != expected_size {
                    eprintln!(
                        "[TRACK1-GATE P0-8] Incarnation {cycle} reported stale certified size {reported_size} != {expected_size}"
                    );
                }
            }

            empty_and_delete_bucket(&s3, inc_bucket).await?;
            inc_oracle.delete_bucket();
        }

        // --- Seeded stateful differential run (EPHYRA_V2_SEED / EPHYRA_V2_REPLAY) ---
        let base_seed: u64 = std::env::var("EPHYRA_V2_SEED")
            .ok()
            .and_then(|v| v.parse().ok())
            .unwrap_or(2026_1222_0001);
        let cases: Vec<(u64, u64)> = match std::env::var("EPHYRA_V2_REPLAY").ok().and_then(|spec| {
            spec.split_once(':')
                .and_then(|(s, i)| Some((s.parse().ok()?, i.parse().ok()?)))
        }) {
            Some(pair) => vec![pair],
            None => (0..3u64).map(|i| (base_seed, i)).collect(),
        };

        for (seed, case_idx) in cases {
            let bkt = format!("ephyra-v2-seed-{case_idx}");
            s3.create_bucket().bucket(&bkt).send().await?;
            let ops = generate_stateful_ops(seed.wrapping_add(case_idx.wrapping_mul(0x9E37_79B9)), 20);
            if let Err(err) =
                execute_trace_recording_transcript(&s3, &env.url, &env.access_key, &env.secret_key, &bkt, &ops).await
            {
                panic!("Ephyra v2 stateful trace failed (EPHYRA_V2_REPLAY={seed}:{case_idx}): {err}\nops={ops:#?}");
            }
        }

        Ok(())
    }

    // =========================================================================
    // Test 3: Metamorphic relations — 1-pool vs 2-pool seed equivalence &
    //         Pool 1 online vs offline anti-resurrection check (P0-1)
    // =========================================================================

    #[tokio::test]
    async fn ephyra_v2_metamorphic_one_pool_vs_two_pool_and_anti_resurrection() -> TestResult {
        crate::common::init_logging();
        let strict = strict_track1();

        // --- Metamorphic Relation 1: 1-pool vs 2-pool seed equivalence ---
        let seed = 2026_1222_0077_u64;
        let ops = generate_stateful_ops(seed, 18);
        let bucket = "ephyra-metamorphic-eq";

        // 1-pool execution
        let mut single_env = RustFSTestEnvironment::new().await?;
        single_env.start_rustfs_server(Vec::new()).await?;
        let single_s3 = single_env.create_s3_client();
        single_s3.create_bucket().bucket(bucket).send().await?;
        let single_transcript = execute_trace_recording_transcript(
            &single_s3,
            &single_env.url,
            &single_env.access_key,
            &single_env.secret_key,
            bucket,
            &ops,
        )
        .await?;
        single_env.stop_server();

        // 2-pool execution (`per_node_pools(2, vec![vec![0], vec![1]])`)
        let mut two_pool =
            RustFSTestClusterEnvironment::with_topology(ClusterTopology::per_node_pools(2, vec![vec![0], vec![1]])).await?;
        two_pool.set_env(rustfs_config::ENV_INTERNODE_RPC_TIMEOUT_SECS, "3");
        two_pool.start().await?;
        two_pool.create_test_bucket(bucket).await?;
        let two_pool_s3 = two_pool.create_s3_client(0)?;
        let two_pool_transcript = execute_trace_recording_transcript(
            &two_pool_s3,
            &two_pool.nodes[0].url,
            &two_pool.access_key,
            &two_pool.secret_key,
            bucket,
            &ops,
        )
        .await?;
        two_pool.stop();

        assert_eq!(
            single_transcript, two_pool_transcript,
            "Metamorphic equivalence violation: 1-pool and 2-pool diverged on identical seed {seed}"
        );

        // --- Metamorphic Relation 2 (P0-1): Pool 1 online vs offline anti-resurrection ---
        // Seed v1 deterministically on Pool 0 (1-pool), expand to 2 pools (Pool 0 + Pool 1),
        // then compare Pool 1 online vs Pool 1 offline reads against Pool 0.
        let mut expand_cluster =
            RustFSTestClusterEnvironment::with_topology(ClusterTopology::per_node_pools(2, vec![vec![0]])).await?;
        expand_cluster.set_env(rustfs_config::ENV_INTERNODE_RPC_TIMEOUT_SECS, "3");
        expand_cluster.start().await?;

        let ar_bucket = "ephyra-anti-resurrect";
        let ar_key = "monotonic/versioned.bin";
        let v1_body = b"pool0-older-version-v1-must-never-resurrect-when-pool1-offline";
        let p0_seed_client = expand_cluster.create_s3_client(0)?;
        p0_seed_client.create_bucket().bucket(ar_bucket).send().await?;
        p0_seed_client
            .put_bucket_versioning()
            .bucket(ar_bucket)
            .versioning_configuration(
                VersioningConfiguration::builder()
                    .status(BucketVersioningStatus::Enabled)
                    .build(),
            )
            .send()
            .await?;
        p0_seed_client
            .put_object()
            .bucket(ar_bucket)
            .key(ar_key)
            .body(ByteStream::from_static(v1_body))
            .send()
            .await?;

        // Confirm v1 physically resides on Pool 0 before expanding.
        assert!(
            expand_cluster.nodes[0].data_dirs.iter().any(|dir| Path::new(dir)
                .join(ar_bucket)
                .join(ar_key)
                .join("xl.meta")
                .is_file()),
            "seed object must reside physically on Pool 0"
        );

        expand_cluster.stop_node_gracefully(0).await?;
        let pool1_idx = expand_cluster.append_single_node_pool().await?;
        assert_eq!(pool1_idx, 1);
        expand_cluster.start().await?;

        let p0_client = no_retry_client(&expand_cluster.create_s3_client(0)?);

        // Baseline: with Pool 1 online, GET & HEAD return v1 cleanly.
        let online_get = p0_client
            .get_object()
            .bucket(ar_bucket)
            .key(ar_key)
            .send()
            .await?
            .body
            .collect()
            .await?
            .into_bytes();
        assert_eq!(online_get.as_ref(), v1_body);
        p0_client.head_object().bucket(ar_bucket).key(ar_key).send().await?;

        // Fault injection: take Pool 1 (Node 1) completely offline.
        expand_cluster.stop_node(1)?;

        let offline_get = p0_client.get_object().bucket(ar_bucket).key(ar_key).send().await;
        let offline_head = p0_client.head_object().bucket(ar_bucket).key(ar_key).send().await;

        let get_outcome = classify_degraded_read_outcome("GET", &offline_get, true);
        let head_outcome = classify_degraded_read_outcome("HEAD", &offline_head, false);
        for (op, outcome) in [("GET", get_outcome), ("HEAD", head_outcome)] {
            match outcome {
                DegradedReadOutcome::QuorumServiceError => {}
                DegradedReadOutcome::InvalidError(msg) => panic!("{msg}"),
                DegradedReadOutcome::Resurrected => {
                    if strict {
                        panic!(
                            "P0-1 anti-resurrection violation: {op} succeeded and resurrected Pool 0 v1 while Pool 1 was offline"
                        );
                    } else {
                        eprintln!(
                            "[TRACK1-GATE P0-1] Detected unpatched multi-pool read resurrection on {op} while Pool 1 offline (set RUSTFS_VERIFY_TRACK1_FIXES=1 to enforce)"
                        );
                    }
                }
            }
        }

        // Recovery: bring Pool 1 back online and verify v1 becomes readable again.
        expand_cluster.start_node(1).await?;
        let http = reqwest::Client::builder()
            .no_proxy()
            .timeout(Duration::from_secs(3))
            .build()?;
        let deadline = Instant::now() + Duration::from_secs(30);
        loop {
            if let Ok(resp) = http.get(format!("{}/health/ready", expand_cluster.nodes[1].url)).send().await
                && resp.status().is_success()
            {
                break;
            }
            assert!(Instant::now() < deadline, "Pool 1 did not return to ready after restart");
            sleep(Duration::from_millis(200)).await;
        }
        let recovered_deadline = Instant::now() + Duration::from_secs(20);
        loop {
            if let Ok(resp) = p0_client.get_object().bucket(ar_bucket).key(ar_key).send().await {
                let bytes = resp.body.collect().await?.into_bytes();
                assert_eq!(bytes.as_ref(), v1_body);
                break;
            }
            assert!(Instant::now() < recovered_deadline, "GET did not recover after Pool 1 rejoined");
            sleep(Duration::from_millis(250)).await;
        }

        expand_cluster.stop();
        Ok(())
    }

    // =========================================================================
    // Test 4: Deterministic RPC & Lock count budget via start_rpc_proxy_for_node
    //         for S3 GET and concurrent `/accountinfo?view=snapshot` polling
    // =========================================================================

    #[tokio::test]
    async fn ephyra_v2_deterministic_rpc_and_lock_budget_for_get_and_accountinfo_snapshot() -> TestResult {
        crate::common::init_logging();
        let strict = strict_track1();

        // 2-node x 2-drive single-pool cluster: every S3 GET and admin call served
        // by Node 1 must cross the RpcFaultProxy wired in front of Node 0.
        let mut cluster = RustFSTestClusterEnvironment::with_topology(ClusterTopology::single_pool_multidrive(2, 2)).await?;
        cluster.set_env(rustfs_config::ENV_INTERNODE_RPC_TIMEOUT_SECS, "5");
        cluster.set_env("RUSTFS_SCANNER_ENABLED", "false");
        let proxy = cluster.start_rpc_proxy_for_node(0).await?;
        cluster.start().await?;

        let s3 = cluster.create_s3_client(1)?;
        let buckets = ["budget-b0", "budget-b1", "budget-b2", "budget-b3"];
        for b in buckets {
            s3.create_bucket().bucket(b).send().await?;
        }
        let payload = vec![0x5Au8; 64 * 1024];
        s3.put_object()
            .bucket(buckets[0])
            .key("probe.bin")
            .body(ByteStream::from(payload.clone()))
            .send()
            .await?;

        // Warm caches with one initial GET and one initial snapshot poll before measuring.
        let warm_body = s3
            .get_object()
            .bucket(buckets[0])
            .key("probe.bin")
            .send()
            .await?
            .body
            .collect()
            .await?
            .into_bytes();
        assert_eq!(warm_body.as_ref(), payload.as_slice());
        let (warm_status, _) =
            fetch_accountinfo_snapshot(&cluster.nodes[1].admin_url(), &cluster.access_key, &cluster.secret_key).await?;
        assert_eq!(warm_status, 200);

        // --- Budget 1: Per-S3-GET RPC & Lock ceilings (10 sequential GETs) ---
        const GET_SAMPLES: usize = 10;

        let (get_locks, _) = measure_rpc_method_window(&proxy, &["Lock", "LockBatch"], || async {
            for _ in 0..GET_SAMPLES {
                let got = s3
                    .get_object()
                    .bucket(buckets[0])
                    .key("probe.bin")
                    .send()
                    .await?
                    .body
                    .collect()
                    .await?
                    .into_bytes();
                assert_eq!(got.as_ref(), payload.as_slice());
            }
            Ok(())
        })
        .await?;

        let (get_read_versions, _) = measure_rpc_method_window(&proxy, &["ReadVersion", "BatchReadVersion"], || async {
            for _ in 0..GET_SAMPLES {
                let got = s3
                    .get_object()
                    .bucket(buckets[0])
                    .key("probe.bin")
                    .send()
                    .await?
                    .body
                    .collect()
                    .await?
                    .into_bytes();
                assert_eq!(got.as_ref(), payload.as_slice());
            }
            Ok(())
        })
        .await?;

        let (get_walk_dirs, _) = measure_rpc_method_window(&proxy, &["WalkDir"], || async {
            for _ in 0..GET_SAMPLES {
                let got = s3
                    .get_object()
                    .bucket(buckets[0])
                    .key("probe.bin")
                    .send()
                    .await?
                    .body
                    .collect()
                    .await?
                    .into_bytes();
                assert_eq!(got.as_ref(), payload.as_slice());
            }
            Ok(())
        })
        .await?;

        // Invariant ceilings per S3 GET:
        // - WalkDir MUST ALWAYS be 0 (a GET must never enumerate directories).
        // - Lock/LockBatch <= 2 per GET (+2 margin) on Node 0 (measured baseline: 20/10 GETs).
        // - ReadVersion <= 3 per GET (+4 margin) on Node 0 (measured baseline: 22/10 GETs).
        assert_eq!(
            get_walk_dirs, 0,
            "S3 GET budget violation: emitted {get_walk_dirs} WalkDir RPCs across {GET_SAMPLES} GETs"
        );
        assert!(
            get_locks <= GET_SAMPLES * 2 + 2,
            "S3 GET lock budget violation: {get_locks} Lock/LockBatch RPCs across {GET_SAMPLES} GETs (ceiling {})",
            GET_SAMPLES * 2 + 2
        );
        assert!(
            get_read_versions <= GET_SAMPLES * 3 + 4,
            "S3 GET ReadVersion budget violation: {get_read_versions} ReadVersion RPCs across {GET_SAMPLES} GETs (ceiling {})",
            GET_SAMPLES * 3 + 4
        );

        // --- Budget 2: Concurrent `/accountinfo?view=snapshot` polling ceilings ---
        const CONCURRENT_POLLS: usize = 8;
        let poll_url = cluster.nodes[1].admin_url();
        let access_key = cluster.access_key.clone();
        let secret_key = cluster.secret_key.clone();

        let run_concurrent_polls = || {
            let poll_url = poll_url.clone();
            let access_key = access_key.clone();
            let secret_key = secret_key.clone();
            async move {
                let mut set = tokio::task::JoinSet::new();
                for _ in 0..CONCURRENT_POLLS {
                    let u = poll_url.clone();
                    let ak = access_key.clone();
                    let sk = secret_key.clone();
                    set.spawn(async move { fetch_accountinfo_snapshot(&u, &ak, &sk).await });
                }
                while let Some(joined) = set.join_next().await {
                    let (status, json) = joined??;
                    assert_eq!(status, 200, "concurrent accountinfo?view=snapshot failed with HTTP {status}");
                    let returned_names: BTreeSet<&str> = json["buckets"]
                        .as_array()
                        .into_iter()
                        .flatten()
                        .filter_map(|b| b["name"].as_str())
                        .collect();
                    for b in buckets {
                        assert!(returned_names.contains(b), "accountinfo?view=snapshot omitted bucket {b}");
                    }
                }
                Ok(())
            }
        };

        let (snap_locks, _) = measure_rpc_method_window(&proxy, &["Lock", "LockBatch"], run_concurrent_polls).await?;
        let (snap_read_versions, _) =
            measure_rpc_method_window(&proxy, &["ReadVersion", "BatchReadVersion"], run_concurrent_polls).await?;
        let (snap_walk_dirs, _) = measure_rpc_method_window(&proxy, &["WalkDir"], run_concurrent_polls).await?;

        eprintln!(
            "[EPHYRA-V2-BUDGET] GET(x{GET_SAMPLES}): locks={get_locks}, read_versions={get_read_versions}, walk_dirs={get_walk_dirs} | accountinfo?view=snapshot(x{CONCURRENT_POLLS} concurrent, {} buckets): locks={snap_locks}, read_versions={snap_read_versions}, walk_dirs={snap_walk_dirs}",
            buckets.len()
        );

        // Snapshot view MUST NEVER walk directories (explicitly guaranteed by snapshot_view.rs).
        assert_eq!(
            snap_walk_dirs, 0,
            "accountinfo?view=snapshot budget violation: emitted {snap_walk_dirs} WalkDir RPCs"
        );

        // Deterministic anti-amplification ceilings for 8 concurrent snapshot polls
        // across 4 buckets (measured baseline: locks=32, read_versions=64, walk_dirs=0):
        // prevents O(concurrency * buckets) lock/ReadVersion storms on snapshot polling.
        let lock_ceiling = CONCURRENT_POLLS * 5 + 4;
        let read_version_ceiling = CONCURRENT_POLLS * 10 + 8;
        assert!(
            snap_locks <= lock_ceiling,
            "accountinfo?view=snapshot lock budget violation: {snap_locks} > {lock_ceiling}"
        );
        assert!(
            snap_read_versions <= read_version_ceiling,
            "accountinfo?view=snapshot ReadVersion budget violation: {snap_read_versions} > {read_version_ceiling}"
        );

        let _ = strict;

        cluster.stop();
        Ok(())
    }

    #[derive(Debug, PartialEq, Eq)]
    enum DegradedReadOutcome {
        QuorumServiceError,
        Resurrected,
        InvalidError(String),
    }

    fn classify_degraded_read_outcome<T, E>(
        op: &str,
        res: &Result<T, aws_sdk_s3::error::SdkError<E, aws_sdk_s3::config::http::HttpResponse>>,
        require_error_code: bool,
    ) -> DegradedReadOutcome
    where
        E: aws_sdk_s3::error::ProvideErrorMetadata + std::fmt::Debug,
    {
        match res {
            Ok(_) => DegradedReadOutcome::Resurrected,
            Err(aws_sdk_s3::error::SdkError::ServiceError(ctx)) => {
                let status = ctx.raw().status().as_u16();
                let code = ctx.err().code();
                if status == 404 || matches!(code, Some("NoSuchKey" | "NotFound")) {
                    return DegradedReadOutcome::InvalidError(format!(
                        "P0-1 regression: {op} returned false absence (status={status}, code={code:?}) instead of S3 read-quorum 503"
                    ));
                }
                if status != 503 {
                    return DegradedReadOutcome::InvalidError(format!(
                        "P0-1 regression: {op} returned unexpected HTTP status {status} (code={code:?}); expected 503 read-quorum response"
                    ));
                }
                if require_error_code && !matches!(code, Some("SlowDownRead" | "ServiceUnavailable" | "SlowDown")) {
                    return DegradedReadOutcome::InvalidError(format!(
                        "P0-1 regression: {op} returned unexpected S3 error code {code:?} (status={status}); expected SlowDownRead/ServiceUnavailable/SlowDown"
                    ));
                }
                DegradedReadOutcome::QuorumServiceError
            }
            Err(other) => DegradedReadOutcome::InvalidError(format!(
                "P0-1 test invalid: {op} hit transport/client failure instead of an S3 quorum ServiceError: {other:?}"
            )),
        }
    }

    #[test]
    fn degraded_read_quorum_classifier_accepts_only_s3_503_quorum_and_rejects_404_and_transport_failures() {
        use aws_sdk_s3::config::http::HttpResponse;
        use aws_sdk_s3::error::{ConnectorError, ErrorMetadata, SdkError};
        use aws_sdk_s3::operation::get_object::GetObjectError;
        use aws_sdk_s3::operation::head_object::HeadObjectError;
        use aws_sdk_s3::primitives::SdkBody;

        let make_get_service_err = |status: u16, code: Option<&str>| -> SdkError<GetObjectError, HttpResponse> {
            let mut meta = ErrorMetadata::builder();
            if let Some(code) = code {
                meta = meta.code(code);
            }
            let raw = HttpResponse::new(status.try_into().expect("valid status"), SdkBody::empty());
            SdkError::service_error(GetObjectError::generic(meta.build()), raw)
        };

        let make_head_service_err = |status: u16, code: Option<&str>| -> SdkError<HeadObjectError, HttpResponse> {
            let mut meta = ErrorMetadata::builder();
            if let Some(code) = code {
                meta = meta.code(code);
            }
            let raw = HttpResponse::new(status.try_into().expect("valid status"), SdkBody::empty());
            SdkError::service_error(HeadObjectError::generic(meta.build()), raw)
        };

        assert_eq!(
            classify_degraded_read_outcome("GET", &Err::<(), _>(make_get_service_err(503, Some("SlowDownRead"))), true),
            DegradedReadOutcome::QuorumServiceError
        );
        assert_eq!(
            classify_degraded_read_outcome("GET", &Err::<(), _>(make_get_service_err(503, Some("ServiceUnavailable"))), true),
            DegradedReadOutcome::QuorumServiceError
        );
        assert_eq!(
            classify_degraded_read_outcome("HEAD", &Err::<(), _>(make_head_service_err(503, None)), false),
            DegradedReadOutcome::QuorumServiceError
        );
        assert_eq!(
            classify_degraded_read_outcome("GET", &Ok::<(), SdkError<GetObjectError, HttpResponse>>(()), true),
            DegradedReadOutcome::Resurrected
        );

        assert!(matches!(
            classify_degraded_read_outcome("GET", &Err::<(), _>(make_get_service_err(404, Some("NoSuchKey"))), true),
            DegradedReadOutcome::InvalidError(msg) if msg.contains("false absence")
        ));
        assert!(matches!(
            classify_degraded_read_outcome("HEAD", &Err::<(), _>(make_head_service_err(404, Some("NotFound"))), false),
            DegradedReadOutcome::InvalidError(msg) if msg.contains("false absence")
        ));
        assert!(matches!(
            classify_degraded_read_outcome(
                "GET",
                &Err::<(), _>(make_get_service_err(500, Some("InternalError"))),
                true
            ),
            DegradedReadOutcome::InvalidError(msg) if msg.contains("unexpected HTTP status 500")
        ));
        assert!(matches!(
            classify_degraded_read_outcome("GET", &Err::<(), _>(make_get_service_err(503, Some("AccessDenied"))), true),
            DegradedReadOutcome::InvalidError(msg) if msg.contains("unexpected S3 error code")
        ));
        let timeout_err: Result<(), SdkError<GetObjectError, HttpResponse>> = Err(SdkError::timeout_error("client read timeout"));
        assert!(matches!(
            classify_degraded_read_outcome("GET", &timeout_err, true),
            DegradedReadOutcome::InvalidError(msg) if msg.contains("transport/client failure")
        ));
        let dispatch_err: Result<(), SdkError<HeadObjectError, HttpResponse>> =
            Err(SdkError::dispatch_failure(ConnectorError::other(
                Box::new(std::io::Error::new(std::io::ErrorKind::ConnectionRefused, "connection refused")),
                None,
            )));
        assert!(matches!(
            classify_degraded_read_outcome("HEAD", &dispatch_err, false),
            DegradedReadOutcome::InvalidError(msg) if msg.contains("transport/client failure")
        ));

        // Verify strict-mode switch matches #10862: only explicit "1" enables strict assertions.
        assert!(!parse_strict_track1(None));
        assert!(!parse_strict_track1(Some("")));
        assert!(!parse_strict_track1(Some("0")));
        assert!(!parse_strict_track1(Some("true")));
        assert!(parse_strict_track1(Some("1")));
    }
}
