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

//! Ephyra-methodology seed-deterministic stateful S3 model & boundary regression
//! suite against a live `rustfs` server.
//!
//! Combines:
//! 1. Deterministic boundary regressions surfaced during Ephyra exploration:
//!    - 0-byte object Suffix Range (`bytes=-1`, `bytes=-64`) -> `HTTP 200` with an empty body (#11265);
//!    - SSE-C + additional Checksum (`CRC32`) Multipart Upload requiring customer
//!      key headers on `CompleteMultipartUpload` (`HTTP 400 InvalidRequest` when
//!      omitted, `200 OK` when supplied) + per-part `?partNumber=N` reads (`#10081`)
//!      + cross-part seam SSE-C Range GET (`#10114`, `#10126`);
//!    - Duplicate, unordered, and missing keys in one `DeleteObjects` batch (`#10119`);
//!    - `ListObjectsV2` `Delimiter="/"` + `StartAfter` folded-prefix ordering
//!      (`"dir2/a/b/" < "dir2/a/b/c/deep"` omitted per AWS S3 spec).
//! 2. Seed-replayable (`EPHYRA_SEED` / `EPHYRA_REPLAY`) stateful S3 operation
//!    generator + in-memory S3 spec reference oracle + `ddmin` counterexample shrinker.

#[cfg(test)]
mod tests {
    use crate::common::RustFSTestEnvironment;
    use aws_sdk_s3::Client;
    use aws_sdk_s3::error::ProvideErrorMetadata;
    use aws_sdk_s3::primitives::ByteStream;
    use aws_sdk_s3::types::{
        ChecksumAlgorithm, CompletedMultipartUpload, CompletedPart, Delete, ObjectIdentifier, ServerSideEncryption,
    };
    use base64_simd::STANDARD as BASE64_STD;
    use md5::{Digest as _, Md5};
    use std::collections::{BTreeMap, BTreeSet};
    use std::error::Error;

    type TestResult = Result<(), Box<dyn Error + Send + Sync>>;

    struct EphyraRng(u64);

    impl EphyraRng {
        fn new(seed: u64) -> Self {
            Self(seed ^ 0xA5A5_5A5A_1234_5678)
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

    fn ssec_key_and_md5(seed_byte: u8) -> (String, String) {
        let raw = [seed_byte; 32];
        let key_b64 = BASE64_STD.encode_to_string(raw);
        let digest = Md5::digest(raw);
        let md5_b64 = BASE64_STD.encode_to_string(digest);
        (key_b64, md5_b64)
    }

    /// Reference S3 `ListObjectsV2` model implementing exact AWS S3 folded-prefix
    /// comparison against `StartAfter` (`*folded_prefix > start_after`).
    #[derive(Default, Clone, Debug)]
    struct ReferenceS3Bucket {
        objects: BTreeMap<String, Vec<u8>>,
    }

    impl ReferenceS3Bucket {
        fn put(&mut self, key: String, data: Vec<u8>) {
            self.objects.insert(key, data);
        }

        fn get(&self, key: &str) -> Option<&[u8]> {
            self.objects.get(key).map(Vec::as_slice)
        }

        fn delete_batch(&mut self, keys: &[String]) {
            for k in keys {
                self.objects.remove(k);
            }
        }

        fn list_v2(
            &self,
            prefix: &str,
            delimiter: Option<&str>,
            start_after: Option<&str>,
            max_keys: usize,
        ) -> (Vec<String>, Vec<String>) {
            #[derive(Eq, PartialEq, Ord, PartialOrd)]
            enum Entry {
                Key(String),
                CommonPrefix(String),
            }

            let mut folded = BTreeSet::new();
            for key in self.objects.keys() {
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
            for item in folded.into_iter().take(max_keys) {
                match item {
                    Entry::Key(k) => out_keys.push(k),
                    Entry::CommonPrefix(cp) => out_prefixes.push(cp),
                }
            }
            (out_keys, out_prefixes)
        }
    }

    #[derive(Clone, Debug)]
    enum ModelOp {
        Put {
            key: String,
            body: Vec<u8>,
        },
        GetRange {
            key: String,
            start: usize,
            end_inclusive: usize,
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

    fn shrink_ops_ddmin<F>(ops: Vec<ModelOp>, mut fails: F) -> Vec<ModelOp>
    where
        F: FnMut(&[ModelOp]) -> bool,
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

    async fn execute_and_check_trace(s3: &Client, bucket: &str, ops: &[ModelOp]) -> TestResult {
        let mut oracle = ReferenceS3Bucket::default();
        for (step_idx, op) in ops.iter().enumerate() {
            match op {
                ModelOp::Put { key, body } => {
                    s3.put_object()
                        .bucket(bucket)
                        .key(key)
                        .body(ByteStream::from(body.clone()))
                        .send()
                        .await?;
                    oracle.put(key.clone(), body.clone());
                }
                ModelOp::GetRange {
                    key,
                    start,
                    end_inclusive,
                } => match oracle.get(key) {
                    None => {
                        let res = s3.get_object().bucket(bucket).key(key).send().await;
                        assert!(res.is_err(), "step {step_idx}: expected NoSuchKey for {key}");
                    }
                    Some([]) => {
                        let out = s3.get_object().bucket(bucket).key(key).range("bytes=-8").send().await?;
                        assert_eq!(out.content_length(), Some(0));
                        assert!(out.content_range().is_none());
                        assert!(out.body.collect().await?.into_bytes().is_empty());
                    }
                    Some(expected) => {
                        let s = (*start).min(expected.len() - 1);
                        let e = (*end_inclusive).max(s).min(expected.len() - 1);
                        let out = s3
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
                        assert_eq!(out.as_ref(), &expected[s..=e], "step {step_idx}: range mismatch for {key} [{s}..={e}]");
                    }
                },
                ModelOp::DeleteBatch { keys } => {
                    let identifiers: Vec<ObjectIdentifier> = keys
                        .iter()
                        .map(|k| ObjectIdentifier::builder().key(k).build().expect("object id"))
                        .collect();
                    let del = Delete::builder().set_objects(Some(identifiers)).build()?;
                    let resp = s3.delete_objects().bucket(bucket).delete(del).send().await?;
                    assert!(
                        resp.errors().is_empty(),
                        "step {step_idx}: DeleteObjects returned errors: {:?}",
                        resp.errors()
                    );
                    oracle.delete_batch(keys);
                }
                ModelOp::ListV2 {
                    prefix,
                    use_delimiter,
                    start_after,
                    max_keys,
                } => {
                    let mut all_keys = Vec::new();
                    let mut all_prefixes = Vec::new();
                    let mut token: Option<String> = None;
                    loop {
                        let mut req = s3.list_objects_v2().bucket(bucket).prefix(prefix).max_keys(*max_keys);
                        if *use_delimiter {
                            req = req.delimiter("/");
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
                                all_keys.push(k.to_string());
                            }
                        }
                        for cp in page.common_prefixes() {
                            if let Some(p) = cp.prefix()
                                && !all_prefixes.contains(&p.to_string())
                            {
                                all_prefixes.push(p.to_string());
                            }
                        }
                        if page.is_truncated() == Some(true) {
                            token = page.next_continuation_token().map(str::to_string);
                            if token.is_none() {
                                break;
                            }
                        } else {
                            break;
                        }
                    }
                    let (exp_keys, exp_prefixes) =
                        oracle.list_v2(prefix, use_delimiter.then_some("/"), start_after.as_deref(), usize::MAX);
                    assert_eq!(
                        all_keys, exp_keys,
                        "step {step_idx}: ListObjectsV2 keys mismatch (prefix={prefix:?}, delim={use_delimiter}, start_after={start_after:?})"
                    );
                    assert_eq!(
                        all_prefixes, exp_prefixes,
                        "step {step_idx}: ListObjectsV2 CommonPrefixes mismatch (prefix={prefix:?}, start_after={start_after:?})"
                    );
                }
            }
        }
        Ok(())
    }

    #[tokio::test]
    async fn ephyra_protocol_boundaries_zero_byte_range_ssec_mpu_checksum_and_folded_list() -> TestResult {
        let mut env = RustFSTestEnvironment::new_https().await?;
        env.start_rustfs_server(Vec::new()).await?;
        let s3 = env.create_s3_client();
        let bucket = "ephyra-boundary-suite";
        s3.create_bucket().bucket(bucket).send().await?;

        // 1. A positive suffix on an empty object returns the same empty 200 as a full GET.
        s3.put_object()
            .bucket(bucket)
            .key("zero.bin")
            .body(ByteStream::from_static(b""))
            .send()
            .await?;
        for suffix in ["bytes=-1", "bytes=-64"] {
            let out = s3.get_object().bucket(bucket).key("zero.bin").range(suffix).send().await?;
            assert_eq!(out.content_length(), Some(0));
            assert!(out.content_range().is_none());
            assert!(out.body.collect().await?.into_bytes().is_empty());
        }
        for range in ["bytes=-0", "bytes=0-1"] {
            let err = s3
                .get_object()
                .bucket(bucket)
                .key("zero.bin")
                .range(range)
                .send()
                .await
                .expect_err("unsatisfiable range");
            assert_eq!(err.code(), Some("InvalidRange"));
        }
        let full_zero = s3.get_object().bucket(bucket).key("zero.bin").send().await?;
        assert_eq!(full_zero.body.collect().await?.into_bytes().len(), 0);

        // 2. SSE-C + CRC32 Multipart Upload:
        //    - CompleteMultipartUpload without SSE-C customer key headers -> 400 InvalidRequest
        //    - CompleteMultipartUpload with SSE-C customer key headers -> 200 OK
        //    - Per-part `?partNumber=1/2` GET and cross-part seam SSE-C Range GET -> exact bytes
        let (key_b64, md5_b64) = ssec_key_and_md5(0x5A);
        let part1_bytes: Vec<u8> = (0..(5 * 1024 * 1024 + 321)).map(|i| (i % 251) as u8).collect();
        let part2_bytes: Vec<u8> = (0..(256 * 1024 + 77)).map(|i| ((i + 73) % 251) as u8).collect();

        let create_mpu = s3
            .create_multipart_upload()
            .bucket(bucket)
            .key("ssec-crc32-mpu.bin")
            .sse_customer_algorithm("AES256")
            .sse_customer_key(&key_b64)
            .sse_customer_key_md5(&md5_b64)
            .checksum_algorithm(ChecksumAlgorithm::Crc32)
            .send()
            .await?;
        let upload_id = create_mpu.upload_id().expect("upload_id").to_string();

        let up1 = s3
            .upload_part()
            .bucket(bucket)
            .key("ssec-crc32-mpu.bin")
            .upload_id(&upload_id)
            .part_number(1)
            .sse_customer_algorithm("AES256")
            .sse_customer_key(&key_b64)
            .sse_customer_key_md5(&md5_b64)
            .checksum_algorithm(ChecksumAlgorithm::Crc32)
            .body(ByteStream::from(part1_bytes.clone()))
            .send()
            .await?;
        let up2 = s3
            .upload_part()
            .bucket(bucket)
            .key("ssec-crc32-mpu.bin")
            .upload_id(&upload_id)
            .part_number(2)
            .sse_customer_algorithm("AES256")
            .sse_customer_key(&key_b64)
            .sse_customer_key_md5(&md5_b64)
            .checksum_algorithm(ChecksumAlgorithm::Crc32)
            .body(ByteStream::from(part2_bytes.clone()))
            .send()
            .await?;

        let completed = CompletedMultipartUpload::builder()
            .parts(
                CompletedPart::builder()
                    .part_number(1)
                    .set_e_tag(up1.e_tag().map(str::to_string))
                    .set_checksum_crc32(up1.checksum_crc32().map(str::to_string))
                    .build(),
            )
            .parts(
                CompletedPart::builder()
                    .part_number(2)
                    .set_e_tag(up2.e_tag().map(str::to_string))
                    .set_checksum_crc32(up2.checksum_crc32().map(str::to_string))
                    .build(),
            )
            .build();

        // Omitting SSE-C customer key on SSE-C + checksum completion must fail with InvalidRequest.
        let missing_key_err = s3
            .complete_multipart_upload()
            .bucket(bucket)
            .key("ssec-crc32-mpu.bin")
            .upload_id(&upload_id)
            .multipart_upload(completed.clone())
            .send()
            .await
            .expect_err("SSE-C + checksum CompleteMultipartUpload without customer key must be rejected");
        assert_eq!(missing_key_err.code(), Some("InvalidRequest"));

        // Providing SSE-C customer key headers must succeed.
        let _ = ServerSideEncryption::Aes256;
        s3.complete_multipart_upload()
            .bucket(bucket)
            .key("ssec-crc32-mpu.bin")
            .upload_id(&upload_id)
            .sse_customer_algorithm("AES256")
            .sse_customer_key(&key_b64)
            .sse_customer_key_md5(&md5_b64)
            .multipart_upload(completed)
            .send()
            .await?;

        // Verify per-part GET (?partNumber=2) and cross-part seam Range GET.
        let got_part2 = s3
            .get_object()
            .bucket(bucket)
            .key("ssec-crc32-mpu.bin")
            .part_number(2)
            .sse_customer_algorithm("AES256")
            .sse_customer_key(&key_b64)
            .sse_customer_key_md5(&md5_b64)
            .send()
            .await?
            .body
            .collect()
            .await?
            .into_bytes();
        assert_eq!(got_part2.as_ref(), part2_bytes.as_slice());

        let mut combined = part1_bytes.clone();
        combined.extend_from_slice(&part2_bytes);
        let seam_start = part1_bytes.len() - 4097;
        let seam_end = part1_bytes.len() + 8193;
        let got_seam = s3
            .get_object()
            .bucket(bucket)
            .key("ssec-crc32-mpu.bin")
            .range(format!("bytes={seam_start}-{seam_end}"))
            .sse_customer_algorithm("AES256")
            .sse_customer_key(&key_b64)
            .sse_customer_key_md5(&md5_b64)
            .send()
            .await?
            .body
            .collect()
            .await?
            .into_bytes();
        assert_eq!(got_seam.as_ref(), &combined[seam_start..=seam_end]);

        // 3. ListObjectsV2 folded CommonPrefixes + StartAfter exact AWS S3 ordering rule.
        for key in ["dir2/a/b/c/deep2", "dir2/a/z/after"] {
            s3.put_object()
                .bucket(bucket)
                .key(key)
                .body(ByteStream::from_static(b"v"))
                .send()
                .await?;
        }
        let folded_resp = s3
            .list_objects_v2()
            .bucket(bucket)
            .prefix("dir2/a/")
            .delimiter("/")
            .start_after("dir2/a/b/c/deep")
            .send()
            .await?;
        let cps: Vec<&str> = folded_resp.common_prefixes().iter().filter_map(|p| p.prefix()).collect();
        // `"dir2/a/b/" < "dir2/a/b/c/deep"` must be skipped; `"dir2/a/z/" > "dir2/a/b/c/deep"` must appear.
        assert_eq!(cps, vec!["dir2/a/z/"]);

        Ok(())
    }

    #[tokio::test]
    async fn ephyra_seeded_stateful_s3_model_and_shrinker_verification() -> TestResult {
        // 1. Self-test ddmin shrinker on a synthetic oracle mismatch to guarantee minimality.
        let sample_ops = vec![
            ModelOp::Put {
                key: "a/1".to_string(),
                body: vec![1, 2, 3],
            },
            ModelOp::Put {
                key: "dir2/a/b/c/deep2".to_string(),
                body: vec![9],
            },
            ModelOp::DeleteBatch {
                keys: vec!["missing".to_string(), "a/1".to_string(), "a/1".to_string()],
            },
            ModelOp::ListV2 {
                prefix: "dir2/a/".to_string(),
                use_delimiter: true,
                start_after: Some("dir2/a/b/c/deep".to_string()),
                max_keys: 2,
            },
            ModelOp::Put {
                key: "z/tail".to_string(),
                body: vec![4, 5],
            },
        ];
        let shrunk = shrink_ops_ddmin(sample_ops, |candidate| {
            // Simulate the buggy pre-fold StartAfter oracle defect to verify ddmin isolates the 2-op pair.
            let mut has_deep = false;
            for op in candidate {
                match op {
                    ModelOp::Put { key, .. } if key == "dir2/a/b/c/deep2" => has_deep = true,
                    ModelOp::ListV2 {
                        prefix,
                        use_delimiter: true,
                        start_after: Some(sa),
                        ..
                    } if has_deep && prefix == "dir2/a/" && sa == "dir2/a/b/c/deep" => return true,
                    _ => {}
                }
            }
            false
        });
        assert_eq!(shrunk.len(), 2, "ddmin shrinker must minimize failing trace to 2 ops");

        // 2. Live seeded stateful exploration against RustFS (`EPHYRA_SEED` / `EPHYRA_REPLAY`).
        let base_seed: u64 = std::env::var("EPHYRA_SEED")
            .ok()
            .and_then(|v| v.parse().ok())
            .unwrap_or(2026_1209_0001);
        let replay_case: Option<(u64, u64)> = std::env::var("EPHYRA_REPLAY").ok().and_then(|spec| {
            let (s, idx) = spec.split_once(':')?;
            Some((s.parse().ok()?, idx.parse().ok()?))
        });

        let mut env = RustFSTestEnvironment::new().await?;
        env.start_rustfs_server(Vec::new()).await?;
        let s3 = env.create_s3_client();

        let key_pool = [
            "alpha/0",
            "alpha/1",
            "dir2/a/b/c/deep2",
            "dir2/a/b/sibling",
            "dir2/a/m/mid",
            "dir2/a/z/end",
            "flat-zero",
            "flat-data",
        ];

        let cases: Vec<(u64, u64)> = match replay_case {
            Some(pair) => vec![pair],
            None => (0..6u64).map(|i| (base_seed, i)).collect(),
        };

        for (seed, case_idx) in cases {
            let mut rng = EphyraRng::new(seed.wrapping_add(case_idx.wrapping_mul(0x9E37_79B9)));
            let bucket = format!("ephyra-model-{case_idx}");
            s3.create_bucket().bucket(&bucket).send().await?;

            let mut ops = Vec::with_capacity(24);
            for _ in 0..24 {
                match rng.range_usize(0, 4) {
                    0 => {
                        let key = key_pool[rng.range_usize(0, key_pool.len())].to_string();
                        let len = if key == "flat-zero" || rng.chance_pct(15) {
                            0
                        } else {
                            rng.range_usize(1, 8193)
                        };
                        let salt = rng.range_usize(0, 255);
                        let body: Vec<u8> = (0..len).map(|i| ((i + salt) % 251) as u8).collect();
                        ops.push(ModelOp::Put { key, body });
                    }
                    1 => {
                        let key = key_pool[rng.range_usize(0, key_pool.len())].to_string();
                        let start = rng.range_usize(0, 2048);
                        let end_inclusive = start + rng.range_usize(0, 2048);
                        ops.push(ModelOp::GetRange {
                            key,
                            start,
                            end_inclusive,
                        });
                    }
                    2 => {
                        let count = rng.range_usize(2, 6);
                        let mut keys = Vec::with_capacity(count + 1);
                        for _ in 0..count {
                            keys.push(key_pool[rng.range_usize(0, key_pool.len())].to_string());
                        }
                        // Deliberately duplicate an entry to exercise duplicate-key batch delete.
                        if let Some(first) = keys.first().cloned() {
                            keys.push(first);
                        }
                        ops.push(ModelOp::DeleteBatch { keys });
                    }
                    _ => {
                        let prefix = ["", "alpha/", "dir2/a/"][rng.range_usize(0, 3)].to_string();
                        let use_delimiter = rng.chance_pct(60);
                        let start_after = if rng.chance_pct(50) {
                            Some(["alpha/0", "dir2/a/b/c/deep", "dir2/a/m/"][rng.range_usize(0, 3)].to_string())
                        } else {
                            None
                        };
                        let max_keys = [1, 2, 5, 100][rng.range_usize(0, 4)];
                        ops.push(ModelOp::ListV2 {
                            prefix,
                            use_delimiter,
                            start_after,
                            max_keys,
                        });
                    }
                }
            }

            if let Err(err) = execute_and_check_trace(&s3, &bucket, &ops).await {
                panic!("Ephyra stateful S3 model failed (EPHYRA_REPLAY={seed}:{case_idx}): {err}\nops={ops:#?}");
            }
        }

        Ok(())
    }
}
