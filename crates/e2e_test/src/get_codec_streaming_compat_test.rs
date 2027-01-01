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

//! GET codec-streaming fast-path body/header compatibility net (backlog#1183).
//!
//! backlog#1183 tracks flipping the default GET data path from the legacy
//! `tokio::io::duplex` double-copy (`GET_OBJECT_PATH_LEGACY_DUPLEX`) to the
//! zero-duplex codec-streaming fast path (`GET_OBJECT_PATH_CODEC_STREAMING`,
//! `crates/ecstore/src/set_disk/ops/object.rs`). That flip is gated behind two
//! deliberate safety confirmations — `RUSTFS_GET_CODEC_STREAMING_BODY_COMPAT_CONFIRMED`
//! and `..._HEADER_COMPAT_CONFIRMED` (`crates/ecstore/src/set_disk/mod.rs`) —
//! because it rewrites the GET hot path's data flow and any divergence is a
//! data-availability incident.
//!
//! This suite provides the empirical evidence those two gates ask for. It runs
//! the SAME object matrix twice against the SAME on-disk EC shards, changing
//! only the codec-streaming env gates between runs, and asserts that the codec
//! path is **byte-for-byte and header-for-header identical** to the legacy
//! duplex path:
//!
//!   * Phase A (baseline): default env → GETs take `GET_OBJECT_PATH_LEGACY_DUPLEX`.
//!   * Phase B (codec):    gates opened → GETs take `GET_OBJECT_PATH_CODEC_STREAMING`.
//!
//! Path confirmation is not assumed: the legacy path emits a
//! `"Created duplex pipe for object data transfer"` debug line per full GET, so
//! the test captures each phase's server log and asserts the baseline phase
//! created duplex pipes for the large objects while the codec phase created
//! **zero** — proving the codec path actually ran rather than silently falling
//! back to the very path it is being compared against.
//!
//! Beyond the all-healthy happy path, the suite also drives the codec/legacy
//! A/B under two conditions the `DiskFaultHarness` makes reachable:
//!
//!   * Parity reconstruction: one data disk is taken offline
//!     (`take_disk_offline`) and the SAME object matrix is GET both ways while
//!     the EC set rebuilds each large object from the surviving shards. The
//!     eager first/single-part setup may keep its conservative whole-request
//!     fallback when shard placement makes codec streaming unsafe, so this phase
//!     asserts byte- and header-equality vs the legacy path rather than requiring
//!     zero duplex fallbacks under degraded drive health.
//!   * Missing object: a GET for an absent key is compared across both phases
//!     to prove the error semantics (HTTP status + S3 error code) are identical
//!     — the codec env must not perturb the NoSuchKey negative path.
//!   * On EC 2+2 a separate auto-rollout GET checks that explicit lockstep
//!     rejects an unverified first stripe before returning any object bytes.
//!
//! Topology: single-node 4-disk EC set via the in-process `DiskFaultHarness`
//! (see `chaos.rs`), run twice: EC 2+2 (the default; 1 MiB blocks split into
//! shards with no padding) and EC 3+1 (every full 1 MiB block carries 2 bytes
//! of shard padding that must not reach the response, #10777). Small objects
//! are inlined into `xl.meta` (served identically on both paths); large
//! objects span one or more 1 MiB EC blocks so real shard reconstruction runs.

#[cfg(test)]
mod tests {
    use crate::chaos::DiskFaultHarness;
    use crate::common::init_logging;
    use aws_sdk_s3::Client;
    use aws_sdk_s3::error::ProvideErrorMetadata;
    use aws_sdk_s3::primitives::ByteStream;
    use aws_sdk_s3::types::{CompletedMultipartUpload, CompletedPart};
    use sha2::{Digest, Sha256};
    use std::collections::BTreeMap;
    use std::error::Error;
    use tokio::time::{Duration, sleep, timeout};
    use tracing::info;

    type TestResult = Result<(), Box<dyn Error + Send + Sync>>;

    const MIB: usize = 1024 * 1024;
    const BUCKET: &str = "codec-streaming-compat";
    const CONTENT_TYPE: &str = "application/x-rustfs-compat";
    /// A key that is never uploaded — used to compare the NoSuchKey negative
    /// path across the legacy and codec phases.
    const MISSING_KEY: &str = "does-not-exist/ghost.bin";

    /// Marker the legacy duplex GET path logs once per full-object read
    /// (`crates/ecstore/src/set_disk/ops/object.rs`). Its presence/absence in a
    /// phase's captured server log tells us which reader path actually ran.
    const DUPLEX_MARKER: &str = "Created duplex pipe for object data transfer";

    fn sha256_hex(data: &[u8]) -> String {
        Sha256::digest(data).iter().map(|b| format!("{b:02x}")).collect()
    }

    /// Deterministic pseudo-random payload so hashes are reproducible.
    fn payload(len: usize, seed: u8) -> Vec<u8> {
        (0..len)
            .map(|i| (i as u64).wrapping_mul(2654435761).wrapping_add(seed as u64) as u8)
            .collect()
    }

    /// A comparable projection of the GET response headers we require the codec
    /// path to reproduce exactly. Stored in a `BTreeMap` for a stable, readable
    /// diff on mismatch.
    #[derive(Debug, Clone, PartialEq, Eq)]
    struct GetView {
        sha256: String,
        len: usize,
        headers: BTreeMap<String, String>,
    }

    fn header_projection(resp: &aws_sdk_s3::operation::get_object::GetObjectOutput) -> BTreeMap<String, String> {
        let mut m = BTreeMap::new();
        m.insert("content-length".into(), resp.content_length().unwrap_or(-1).to_string());
        m.insert("etag".into(), resp.e_tag().unwrap_or("<none>").to_string());
        m.insert("content-type".into(), resp.content_type().unwrap_or("<none>").to_string());
        m.insert("accept-ranges".into(), resp.accept_ranges().unwrap_or("<none>").to_string());
        m.insert("content-encoding".into(), resp.content_encoding().unwrap_or("<none>").to_string());
        m.insert("content-disposition".into(), resp.content_disposition().unwrap_or("<none>").to_string());
        m.insert("cache-control".into(), resp.cache_control().unwrap_or("<none>").to_string());
        m.insert("content-range".into(), resp.content_range().unwrap_or("<none>").to_string());
        m.insert("version-id".into(), resp.version_id().unwrap_or("<none>").to_string());
        m.insert(
            "last-modified".into(),
            resp.last_modified()
                .map(|t| t.secs().to_string())
                .unwrap_or_else(|| "<none>".into()),
        );
        // User metadata (x-amz-meta-*), order-independent.
        if let Some(meta) = resp.metadata() {
            let mut sorted: BTreeMap<&String, &String> = BTreeMap::new();
            for (k, v) in meta {
                sorted.insert(k, v);
            }
            for (k, v) in sorted {
                m.insert(format!("meta:{k}"), v.clone());
            }
        }
        m
    }

    /// Full-object GET, returning body hash/len + the header projection.
    async fn get_full(client: &Client, key: &str) -> Result<GetView, Box<dyn Error + Send + Sync>> {
        let resp = client.get_object().bucket(BUCKET).key(key).send().await?;
        let headers = header_projection(&resp);
        let body = resp.body.collect().await?.into_bytes();
        Ok(GetView {
            sha256: sha256_hex(&body),
            len: body.len(),
            headers,
        })
    }

    /// Ranged GET, returning body hash/len + header projection.
    async fn get_range(client: &Client, key: &str, range: &str) -> Result<GetView, Box<dyn Error + Send + Sync>> {
        let resp = client.get_object().bucket(BUCKET).key(key).range(range).send().await?;
        let headers = header_projection(&resp);
        let body = resp.body.collect().await?.into_bytes();
        Ok(GetView {
            sha256: sha256_hex(&body),
            len: body.len(),
            headers,
        })
    }

    /// GET a key expected to be absent, projecting the wire-visible error
    /// semantics — HTTP status code plus the S3 error code — so the legacy and
    /// codec phases can be asserted to reject a missing object identically. A
    /// missing object fails during metadata resolution, before the reader-path
    /// gate is consulted, so both phases MUST agree; a divergence here would
    /// mean the codec env perturbed the negative path.
    async fn missing_key_semantics(client: &Client, key: &str) -> Result<(u16, String), Box<dyn Error + Send + Sync>> {
        match client.get_object().bucket(BUCKET).key(key).send().await {
            Ok(_) => Err(format!("GET {key} unexpectedly succeeded; expected a NoSuchKey error").into()),
            Err(err) => {
                let status = err.raw_response().map(|r| r.status().as_u16()).unwrap_or(0);
                let code = err.as_service_error().and_then(|e| e.code()).unwrap_or("<none>").to_string();
                Ok((status, code))
            }
        }
    }

    /// Env that opens every codec-streaming gate to 100% for the codec phase.
    /// Mirrors the exact knobs `get_codec_streaming_reader_gate` inspects
    /// (`crates/ecstore/src/set_disk/mod.rs`).
    fn codec_env() -> Vec<(&'static str, &'static str)> {
        vec![
            ("RUSTFS_GET_CODEC_STREAMING_ENABLE", "true"),
            ("RUSTFS_GET_CODEC_STREAMING_ROLLOUT", "internal"),
            ("RUSTFS_GET_CODEC_STREAMING_ROLLOUT_PCT", "100"),
            ("RUSTFS_GET_CODEC_STREAMING_BODY_COMPAT_CONFIRMED", "true"),
            ("RUSTFS_GET_CODEC_STREAMING_HEADER_COMPAT_CONFIRMED", "true"),
            // Route multipart objects through per-part codec streaming too.
            ("RUSTFS_GET_CODEC_STREAMING_MULTIPART_ENABLE", "true"),
            // Lock optimization is on by default, but pin it so the gate's
            // `LockOptimizationDisabled` fallback can never mask the codec path.
            ("RUSTFS_OBJECT_LOCK_OPTIMIZATION_ENABLE", "true"),
        ]
    }

    async fn put_plain(client: &Client, key: &str, data: &[u8]) -> TestResult {
        client
            .put_object()
            .bucket(BUCKET)
            .key(key)
            .content_type(CONTENT_TYPE)
            .metadata("compat", "yes")
            .metadata("shape", "single-part")
            .body(ByteStream::from(data.to_vec()))
            .send()
            .await?;
        Ok(())
    }

    /// Upload a 2-part multipart object; returns the concatenated payload.
    async fn put_multipart(
        client: &Client,
        key: &str,
        part_len: usize,
        seed: u8,
    ) -> Result<Vec<u8>, Box<dyn Error + Send + Sync>> {
        let create = client
            .create_multipart_upload()
            .bucket(BUCKET)
            .key(key)
            .content_type(CONTENT_TYPE)
            .metadata("compat", "yes")
            .metadata("shape", "multipart")
            .send()
            .await?;
        let upload_id = create.upload_id().ok_or("missing upload id")?.to_string();

        let mut whole = Vec::new();
        let mut completed = Vec::new();
        for part_number in 1..=2i32 {
            let part = payload(part_len, seed.wrapping_add(part_number as u8));
            whole.extend_from_slice(&part);
            let resp = client
                .upload_part()
                .bucket(BUCKET)
                .key(key)
                .upload_id(&upload_id)
                .part_number(part_number)
                .body(ByteStream::from(part))
                .send()
                .await?;
            completed.push(
                CompletedPart::builder()
                    .part_number(part_number)
                    .e_tag(resp.e_tag().unwrap_or_default())
                    .build(),
            );
        }

        client
            .complete_multipart_upload()
            .bucket(BUCKET)
            .key(key)
            .upload_id(&upload_id)
            .multipart_upload(CompletedMultipartUpload::builder().set_parts(Some(completed)).build())
            .send()
            .await?;
        Ok(whole)
    }

    fn count_marker(log_path: &str, marker: &str) -> usize {
        std::fs::read_to_string(log_path)
            .map(|s| s.lines().filter(|l| l.contains(marker)).count())
            .unwrap_or(0)
    }

    /// Object shapes exercised. `expect_large` marks objects that are stored as
    /// real EC shards (not inlined), i.e. the ones that take the duplex path in
    /// the baseline phase and must switch to codec streaming in the codec phase.
    struct Shape {
        key: &'static str,
        expect_large: bool,
    }

    /// One erasure layout for the codec/legacy A/B run on 4 disks.
    struct Topology {
        name: &'static str,
        /// `RUSTFS_STORAGE_CLASS_STANDARD` for the run, or `None` for the
        /// default parity.
        standard_parity: Option<&'static str>,
        /// The data and parity shard counts that `xl.meta` must record.
        data_blocks: usize,
        parity_blocks: usize,
        /// The smallest object whose shards exceed the 128 KiB inline limit,
        /// so the object is stored as real EC shards and stays in the mid-size
        /// range.
        non_inline_size: usize,
    }

    /// EC 2+2: each 1 MiB block splits into 2 shards with no padding.
    const EC_2_2: Topology = Topology {
        name: "ec-2-2",
        standard_parity: None,
        data_blocks: 2,
        parity_blocks: 2,
        non_inline_size: 256 * 1024 + 1,
    };

    /// EC 3+1: each 1 MiB block splits into 3 shards of 349,526 bytes, so every
    /// full block carries 2 bytes of shard padding (#10777).
    const EC_3_1: Topology = Topology {
        name: "ec-3-1",
        standard_parity: Some("EC:1"),
        data_blocks: 3,
        parity_blocks: 1,
        non_inline_size: 384 * 1024 + 1,
    };

    #[tokio::test]
    async fn codec_streaming_matches_legacy_duplex_body_and_headers() -> TestResult {
        assert_codec_streaming_matches_legacy(&EC_2_2).await
    }

    #[tokio::test]
    async fn codec_streaming_matches_legacy_duplex_with_padded_shards() -> TestResult {
        assert_codec_streaming_matches_legacy(&EC_3_1).await
    }

    async fn assert_lockstep_rejects_unverified_first_stripe(harness: &mut DiskFaultHarness) -> TestResult {
        use std::io::{Read, Seek, Write};

        harness.kill_server();
        let log = format!("{}/codec-lockstep.log", harness.env.temp_dir);
        harness.env.capture_log_path = Some(log.clone());
        harness.set_env("RUSTFS_GET_CODEC_STREAMING_ROLLOUT", "auto");
        harness.set_env("RUSTFS_GET_LOCKSTEP_DATA_SHARDS_ONLY_ENABLE", "true");
        harness.set_env("RUSTFS_SHARD_INTEGRITY_WRITE", "false");
        harness.set_env("RUSTFS_OBJECT_DATA_CACHE_ENABLE", "false");
        harness.restart_server().await?;

        let client = harness.env.create_s3_client();
        let key = "lockstep-64mib";
        let data = payload(64 * MIB, 7);
        put_plain(&client, key, &data).await?;
        let healthy = client.get_object().bucket(BUCKET).key(key).send().await?;
        assert_eq!(healthy.content_length(), Some(64 * 1024 * 1024));
        assert!(healthy.body.collect().await?.into_bytes().as_ref() == data);

        // Preserve shard lengths and successful opens. Damage the first frame
        // on one data shard and one parity shard, using their actual placement.
        let mut damaged = Vec::new();
        for disk in 0..4 {
            let dir = harness.disk_path(disk).join(BUCKET).join(key);
            let meta = rustfs_filemeta::FileMeta::load(&std::fs::read(dir.join("xl.meta"))?)?;
            let fi = meta.into_fileinfo(BUCKET, key, "", true, false, true)?;
            assert_eq!((fi.erasure.data_blocks, fi.erasure.parity_blocks), (2, 2));
            assert_eq!(fi.parts.len(), 1);
            assert!(fi.parts[0].integrity.is_none());
            if matches!(fi.erasure.index, 1 | 3) {
                let path = dir
                    .join(fi.data_dir.ok_or("missing shard directory")?.to_string())
                    .join("part.1");
                let mut file = std::fs::File::options().read(true).write(true).open(path)?;
                let mut first = [0];
                file.read_exact(&mut first)?;
                file.rewind()?;
                file.write_all(&[first[0] ^ 1])?;
                damaged.push(fi.erasure.index);
            }
        }
        damaged.sort_unstable();
        assert_eq!(damaged, [1, 3]);

        // The server may abort before the SDK receives headers. Require its
        // specific rejection as well, so a transport failure cannot pass.
        timeout(Duration::from_secs(90), async {
            if let Ok(mut response) = client.get_object().bucket(BUCKET).key(key).send().await {
                assert!(
                    matches!(response.body.next().await, Some(Err(_))),
                    "lockstep GET must fail before the first object byte"
                );
            }
        })
        .await?;
        timeout(Duration::from_secs(5), async {
            loop {
                for line in std::fs::read_to_string(&log)?.lines().filter(|line| line.contains(key)) {
                    assert!(!line.contains(DUPLEX_MARKER), "auto GET fell back to legacy duplex");
                    if line.contains("insufficient source shards") {
                        return Ok::<_, std::io::Error>(());
                    }
                }
                sleep(Duration::from_millis(50)).await;
            }
        })
        .await
        .map_err(|_| "missing lockstep reconstruction failure in server log")??;
        Ok(())
    }

    async fn assert_codec_streaming_matches_legacy(topology: &Topology) -> TestResult {
        init_logging();

        let scratch = std::env::var("TMPDIR").unwrap_or_else(|_| "/tmp".into());
        let run_id = uuid::Uuid::new_v4();
        let base_log = format!("{scratch}/codec_compat_baseline_{}_{run_id}.log", topology.name);
        let codec_log = format!("{scratch}/codec_compat_codec_{}_{run_id}.log", topology.name);

        let mut harness = DiskFaultHarness::with_live_removable_disk(4).await?;
        // Capture ecstore debug logs so we can count the legacy duplex marker.
        harness.set_env("RUST_LOG", "rustfs=info,rustfs_ecstore=debug");
        // The parity is fixed when the disks are formatted, so it stays set for
        // every restart below.
        if let Some(parity) = topology.standard_parity {
            harness.set_env("RUSTFS_STORAGE_CLASS_STANDARD", parity);
        }

        // ---- Phase A: baseline (default env → legacy duplex) ----
        harness.env.capture_log_path = Some(base_log.clone());
        harness.start_server().await?;
        let client = harness.env.create_s3_client();
        client.create_bucket().bucket(BUCKET).send().await?;

        // Object matrix: sizes crossing the inline boundary, the codec min-size
        // and the 1 MiB EC-block boundary, plus a multipart object.
        let plain: &[(Shape, Vec<u8>)] = &[
            (
                Shape {
                    key: "inline-1kib",
                    expect_large: false,
                },
                payload(1024, 1),
            ),
            (
                Shape {
                    key: "small-64kib",
                    expect_large: false,
                },
                payload(64 * 1024, 2),
            ),
            (
                Shape {
                    key: "small-non-inline",
                    expect_large: true,
                },
                payload(topology.non_inline_size, 6),
            ),
            (
                Shape {
                    key: "mid-1_5mib",
                    expect_large: true,
                },
                payload(MIB + MIB / 2, 3),
            ),
            (
                Shape {
                    key: "large-3mib",
                    expect_large: true,
                },
                payload(3 * MIB, 4),
            ),
            (
                Shape {
                    key: "large-5mib-plus",
                    expect_large: true,
                },
                payload(5 * MIB + 12345, 5),
            ),
        ];
        for (shape, data) in plain {
            put_plain(&client, shape.key, data).await?;
        }
        let multipart_key = "multipart-2x5mib";
        let multipart_body = put_multipart(&client, multipart_key, 5 * MIB, 40).await?;

        // Prove the layout from `xl.meta`, so a parity setting that stops
        // applying cannot turn this run into another EC 2+2 run.
        let census = harness.census_object_version(0, BUCKET, "large-3mib", None)?;
        assert_eq!(
            (census.data_blocks, census.parity_blocks),
            (Some(topology.data_blocks), Some(topology.parity_blocks)),
            "{}: unexpected erasure layout for large-3mib",
            topology.name
        );

        // Full-object baseline GETs.
        let mut baseline: BTreeMap<String, GetView> = BTreeMap::new();
        for (shape, data) in plain {
            let view = get_full(&client, shape.key).await?;
            assert_eq!(view.sha256, sha256_hex(data), "baseline body mismatch for {}", shape.key);
            assert_eq!(view.len, data.len(), "baseline length mismatch for {}", shape.key);
            baseline.insert(shape.key.to_string(), view);
        }
        let mp_view = get_full(&client, multipart_key).await?;
        assert_eq!(mp_view.sha256, sha256_hex(&multipart_body), "baseline multipart body mismatch");
        baseline.insert(multipart_key.to_string(), mp_view);

        // Range GET baseline (a range that starts mid-first-block and crosses a
        // block boundary) on a large object.
        let range_spec = "bytes=1048570-2097160";
        let baseline_range = get_range(&client, "large-3mib", range_spec).await?;

        // Flush + snapshot the baseline duplex count.
        sleep(Duration::from_millis(300)).await;
        let num_large = plain.iter().filter(|(s, _)| s.expect_large).count() + 1; // + multipart
        let dup_base = count_marker(&base_log, DUPLEX_MARKER);
        info!(dup_base, num_large, "baseline duplex marker count");
        assert!(
            dup_base >= num_large,
            "baseline phase should have used the legacy duplex path for the {num_large} large objects, but only saw {dup_base} duplex markers in {base_log}"
        );

        // Legacy negative path: a GET for an absent key must fail with a
        // well-formed NoSuchKey (404). Captured now so Phase B can prove the
        // codec env returns the identical error semantics.
        let legacy_missing = missing_key_semantics(&client, MISSING_KEY).await?;
        assert_eq!(
            legacy_missing,
            (404, "NoSuchKey".to_string()),
            "legacy GET of a missing key should be 404/NoSuchKey, got {legacy_missing:?}"
        );

        // ---- Phase A degraded: pull one data disk, force parity reconstruction ----
        // With disk0 offline the EC set must rebuild every large object's
        // data from the surviving data+parity shards. Record the legacy-duplex
        // bytes and headers produced under reconstruction so Phase B can prove
        // the codec path reconstructs the same bytes and headers. The duplex
        // marker snapshot (`dup_base`) is already taken, so these extra reads do
        // not affect the path-confirmation assertion above.
        harness.take_disk_offline(0)?;
        let mut baseline_degraded: BTreeMap<String, GetView> = BTreeMap::new();
        for (shape, data) in plain {
            let view = get_full(&client, shape.key).await?;
            assert_eq!(view.sha256, sha256_hex(data), "degraded baseline body mismatch for {}", shape.key);
            assert_eq!(view.len, data.len(), "degraded baseline length mismatch for {}", shape.key);
            baseline_degraded.insert(shape.key.to_string(), view);
        }
        let mp_view = get_full(&client, multipart_key).await?;
        assert_eq!(mp_view.sha256, sha256_hex(&multipart_body), "degraded baseline multipart body mismatch");
        baseline_degraded.insert(multipart_key.to_string(), mp_view);
        // Restore the disk so Phase B restarts from a clean, complete disk set.
        harness.bring_disk_online(0)?;

        // ---- Phase B: codec streaming (gates opened) ----
        harness.kill_server();
        for (k, v) in codec_env() {
            harness.set_env(k, v);
        }
        harness.env.capture_log_path = Some(codec_log.clone());
        harness.restart_server().await?;
        let client = harness.env.create_s3_client();

        // Full-object codec GETs — compare byte-for-byte and header-for-header.
        let mut codec: BTreeMap<String, GetView> = BTreeMap::new();
        for (shape, data) in plain {
            let view = get_full(&client, shape.key).await?;
            assert_eq!(view.sha256, sha256_hex(data), "codec body mismatch for {}", shape.key);
            codec.insert(shape.key.to_string(), view);
        }
        let mp_view = get_full(&client, multipart_key).await?;
        assert_eq!(mp_view.sha256, sha256_hex(&multipart_body), "codec multipart body mismatch");
        codec.insert(multipart_key.to_string(), mp_view);

        // Negative-path equivalence: the codec env must return the exact same
        // status + error code as the legacy phase for a missing key.
        let codec_missing = missing_key_semantics(&client, MISSING_KEY).await?;
        assert_eq!(
            codec_missing, legacy_missing,
            "NoSuchKey error semantics diverged between codec and legacy phases: codec={codec_missing:?} legacy={legacy_missing:?}"
        );

        // Snapshot the codec-phase duplex count BEFORE issuing the ranged GET
        // (range falls back to the duplex path by design and would pollute it).
        sleep(Duration::from_millis(300)).await;
        let dup_codec = count_marker(&codec_log, DUPLEX_MARKER);
        info!(dup_codec, "codec phase duplex marker count (full GETs only)");

        // Header + body equivalence: codec == baseline for every object.
        for key in baseline.keys() {
            let b = &baseline[key];
            let c = &codec[key];
            assert_eq!(c.sha256, b.sha256, "body hash diverged for {key}");
            assert_eq!(c.len, b.len, "body length diverged for {key}");
            assert_eq!(
                c.headers, b.headers,
                "response headers diverged for {key}\nbaseline={:#?}\ncodec={:#?}",
                b.headers, c.headers
            );
        }

        // Path confirmation: the codec phase must NOT have created any duplex
        // pipe for the full-object GETs — otherwise it silently fell back to the
        // legacy path and the equivalence above proves nothing.
        assert_eq!(
            dup_codec, 0,
            "codec phase created {dup_codec} duplex pipe(s) for full GETs; the codec-streaming fast path was not exercised (see {codec_log})"
        );

        // Range GET while codec streaming is enabled. NOTE ON COVERAGE: the
        // reader gate unconditionally routes every ranged request back to the
        // legacy duplex path (`GetCodecStreamingFallbackReason::Range`), so both
        // `baseline_range` and `codec_range` are produced by the SAME legacy
        // path. This assertion therefore only verifies that ranged GETs keep
        // working (and keep falling back to legacy) with the codec gates open —
        // it does NOT exercise or validate a codec-streaming range reader, which
        // does not exist. It must not be read as codec range-correctness
        // coverage.
        let codec_range = get_range(&client, "large-3mib", range_spec).await?;
        assert_eq!(
            codec_range.sha256, baseline_range.sha256,
            "ranged GET body diverged with codec streaming enabled (both served by the legacy range path)"
        );
        assert_eq!(
            codec_range.len, baseline_range.len,
            "ranged GET length diverged with codec streaming enabled"
        );

        // ---- Phase B degraded: the same reconstruction, with codec gates open ----
        // Re-run the reconstruction A/B with codec-streaming enabled. If eager
        // first/single-part setup cannot prove the codec path is safe for the
        // surviving shards, the implementation intentionally preserves the
        // whole-request legacy fallback; later multipart parts can degrade in
        // place. This phase verifies parity-reconstructed bytes and headers,
        // while the healthy phase above remains the strict zero-duplex path
        // confirmation.
        let dup_codec_before_degraded = count_marker(&codec_log, DUPLEX_MARKER);
        harness.take_disk_offline(0)?;
        let mut codec_degraded: BTreeMap<String, GetView> = BTreeMap::new();
        for (shape, data) in plain {
            let view = get_full(&client, shape.key).await?;
            assert_eq!(view.sha256, sha256_hex(data), "degraded codec body mismatch for {}", shape.key);
            codec_degraded.insert(shape.key.to_string(), view);
        }
        let mp_view = get_full(&client, multipart_key).await?;
        assert_eq!(mp_view.sha256, sha256_hex(&multipart_body), "degraded codec multipart body mismatch");
        codec_degraded.insert(multipart_key.to_string(), mp_view);
        harness.bring_disk_online(0)?;

        // A/B under parity reconstruction: codec == legacy, byte-for-byte and
        // header-for-header, for every object in the matrix.
        for key in baseline_degraded.keys() {
            let b = &baseline_degraded[key];
            let c = &codec_degraded[key];
            assert_eq!(c.sha256, b.sha256, "degraded body hash diverged for {key} (parity reconstruction)");
            assert_eq!(c.len, b.len, "degraded body length diverged for {key} (parity reconstruction)");
            assert_eq!(
                c.headers, b.headers,
                "degraded response headers diverged for {key} (parity reconstruction)\nbaseline={:#?}\ncodec={:#?}",
                b.headers, c.headers
            );
        }

        // Keep degraded duplex markers as diagnostic evidence only: eager setup
        // may fall back before streaming when shard safety cannot be proven.
        sleep(Duration::from_millis(300)).await;
        let dup_codec_degraded = count_marker(&codec_log, DUPLEX_MARKER).saturating_sub(dup_codec_before_degraded);
        info!(dup_codec_degraded, "codec phase degraded-read legacy duplex marker count");

        info!(
            objects = baseline.len(),
            topology = topology.name,
            "codec streaming produced byte- and header-identical GET responses vs legacy duplex (healthy + parity-reconstructed + NoSuchKey)"
        );

        // Best-effort cleanup of the capture logs.
        let _ = std::fs::remove_file(&base_log);
        let _ = std::fs::remove_file(&codec_log);
        if topology.data_blocks == 2 {
            assert_lockstep_rejects_unverified_first_stripe(&mut harness).await?;
        }
        harness.finish_live_removable_test()?;
        Ok(())
    }
}
