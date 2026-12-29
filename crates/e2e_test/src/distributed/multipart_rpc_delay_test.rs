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

//! Method-selective delay and post-entry peer-loss coverage. Four nodes with
//! EC:2 require three write acknowledgements. The lifecycle shared lock needs
//! two grants, so three/two-survivor Create/Part/Complete/Abort straddle the
//! ordinary write quorum. Native Abort selects deletion only after write-quorum
//! closure or absence proof. Losing peers affects both RPC planes; these
//! cases do not attribute their final error solely to metadata latency.
//!
//! Ordinary Create/Part/Complete/Abort share write quorum three: a Q-only
//! Create can both Abort cleanly (before or after the fourth peer rejoins,
//! leaving zero directories across all peers) and Complete after rejoin (with
//! UploadPart leaving zero directories on the uninitialized fourth peer), while
//! discoverable sub-Q Create orphans can be aborted once write-quorum peers
//! return and undiscoverable sub-read-quorum roots remain untouched.
//!
//! RPC entry owner IDs and real lock-table snapshots are recorded. Full owner
//! lifetime intervals and exported lock counters remain separate acceptance
//! gaps; these tests do not infer either from logs or request completion.

use super::harness::{
    DistCluster, DistLayout, TestResult, assert_object_bytes, put_object, s3_probe_client, unique_bucket, wait_until,
};
use crate::common::{admin_request, init_logging, local_http_client, rustfs_binary_path_with_features};
use crate::storage_api::multipart_rpc_delay::RUSTFS_META_MULTIPART_BUCKET;
use aws_sdk_s3::Client;
use aws_sdk_s3::error::{ProvideErrorMetadata, SdkError};
use aws_sdk_s3::primitives::ByteStream;
use aws_sdk_s3::types::{CompletedMultipartUpload, CompletedPart};
use http::Method;
use serde::Serialize;
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::collections::{BTreeMap, BTreeSet};
use std::path::{Path, PathBuf};
use std::time::Duration;
use tokio::task::JoinHandle;
use tokio::time::timeout;
use uuid::Uuid;

const HOOK_ENV: &str = "RUSTFS_E2E_RPC_DELAY_DIR";
const REQUEST_LIMIT: Duration = Duration::from_secs(100);
const OLD_PART: &[u8] = b"previous acknowledged multipart part";
const NEW_PART: &[u8] = b"replacement acknowledged multipart part";
const OLD_OBJECT: &[u8] = b"previous acknowledged destination";

#[derive(Clone, Copy, Debug)]
enum Operation {
    Create,
    Part,
    Complete,
    Abort,
}

impl Operation {
    const ALL: [Self; 4] = [Self::Create, Self::Part, Self::Complete, Self::Abort];

    fn method(self) -> &'static str {
        match self {
            Self::Create => "write_metadata",
            Self::Part => "rename_part",
            Self::Complete => "rename_multipart_data",
            Self::Abort => "delete_aborted_multipart_source",
        }
    }
}

#[derive(Clone, Copy, Debug)]
enum Plane {
    Metadata,
    Lock,
}

#[derive(Clone, Copy, Debug)]
enum Scenario {
    BoundedDelay,
    PostEntryThreePeers,
    PostEntryTwoPeers,
}

#[derive(Clone)]
struct Session {
    bucket: String,
    key: String,
    upload_id: Option<String>,
    etag: Option<String>,
}

#[derive(Debug, Serialize)]
struct Ack {
    upload_id: Option<String>,
    etag: Option<String>,
}

#[derive(Debug, Serialize)]
struct Failure {
    status: Option<u16>,
    code: Option<String>,
    cause: Option<String>,
    retry_after: Option<String>,
    content_type: Option<String>,
    request_id: Option<String>,
    amz_request_id: Option<String>,
}

impl Failure {
    fn from_sdk<E: ProvideErrorMetadata>(error: SdkError<E>) -> Box<Self> {
        let response = error.raw_response();
        let header = |name: &str| response.and_then(|response| response.headers().get(name)).map(str::to_owned);
        Box::new(Self {
            status: response.map(|response| response.status().as_u16()),
            code: error
                .as_service_error()
                .and_then(ProvideErrorMetadata::code)
                .map(str::to_owned),
            cause: header("x-rustfs-error-cause"),
            retry_after: header("retry-after"),
            content_type: header("content-type"),
            request_id: header("x-request-id"),
            amz_request_id: header("x-amz-request-id"),
        })
    }

    fn assert_unavailable(&self) {
        assert_eq!(self.status, Some(503), "native quorum failure must fail closed: {self:?}");
        assert_eq!(self.code.as_deref(), Some("ServiceUnavailable"), "{self:?}");
        assert!(
            self.request_id.as_ref().is_some_and(|id| !id.is_empty()),
            "missing real response ID: {self:?}"
        );
        assert_eq!(self.request_id, self.amz_request_id, "server response ID pair: {self:?}");
        if let Some(cause) = self.cause.as_deref() {
            assert!(
                matches!(cause, "namespace_lock_timeout" | "namespace_lock_unavailable" | "storage_write_quorum"),
                "{self:?}"
            );
            assert_eq!(self.content_type.as_deref(), Some("application/xml"), "{self:?}");
        }
        if self.cause.as_deref() == Some("namespace_lock_timeout") {
            assert_eq!(self.retry_after.as_deref(), Some("1"), "{self:?}");
        } else {
            assert!(self.retry_after.is_none(), "only namespace lock timeout supplies retry advice: {self:?}");
        }
    }
}

impl Session {
    async fn prepare(run: &Run, operation: Operation) -> TestResult<Self> {
        let session = Self {
            bucket: unique_bucket("mpurpc"),
            key: "scoped/object.bin".into(),
            upload_id: None,
            etag: None,
        };
        run.dist.create_bucket(&session.bucket).await?;
        let client = run.client(0)?;
        if matches!(operation, Operation::Complete) {
            put_object(&client, &session.bucket, &session.key, OLD_OBJECT.to_vec()).await?;
        }
        if matches!(operation, Operation::Create) {
            return Ok(session);
        }
        let upload = client
            .create_multipart_upload()
            .bucket(&session.bucket)
            .key(&session.key)
            .send()
            .await?;
        let upload_id = upload.upload_id().ok_or("CreateMultipartUpload omitted ID")?.to_owned();
        let part = client
            .upload_part()
            .bucket(&session.bucket)
            .key(&session.key)
            .upload_id(&upload_id)
            .part_number(1)
            .body(ByteStream::from_static(OLD_PART))
            .send()
            .await?;
        Ok(Self {
            upload_id: Some(upload_id),
            etag: Some(part.e_tag().ok_or("UploadPart omitted ETag")?.to_owned()),
            ..session
        })
    }

    fn completion(&self) -> CompletedMultipartUpload {
        CompletedMultipartUpload::builder()
            .parts(CompletedPart::builder().part_number(1).set_e_tag(self.etag.clone()).build())
            .build()
    }

    async fn execute(&self, client: &Client, operation: Operation) -> Result<Ack, Box<Failure>> {
        match operation {
            Operation::Create => client
                .create_multipart_upload()
                .bucket(&self.bucket)
                .key(&self.key)
                .send()
                .await
                .map(|result| Ack {
                    upload_id: result.upload_id().map(str::to_owned),
                    etag: None,
                })
                .map_err(Failure::from_sdk),
            Operation::Part => client
                .upload_part()
                .bucket(&self.bucket)
                .key(&self.key)
                .set_upload_id(self.upload_id.clone())
                .part_number(1)
                .body(ByteStream::from_static(NEW_PART))
                .send()
                .await
                .map(|result| Ack {
                    upload_id: None,
                    etag: result.e_tag().map(str::to_owned),
                })
                .map_err(Failure::from_sdk),
            Operation::Complete => client
                .complete_multipart_upload()
                .bucket(&self.bucket)
                .key(&self.key)
                .set_upload_id(self.upload_id.clone())
                .multipart_upload(self.completion())
                .send()
                .await
                .map(|_| Ack {
                    upload_id: None,
                    etag: None,
                })
                .map_err(Failure::from_sdk),
            Operation::Abort => client
                .abort_multipart_upload()
                .bucket(&self.bucket)
                .key(&self.key)
                .set_upload_id(self.upload_id.clone())
                .send()
                .await
                .map(|_| Ack {
                    upload_id: None,
                    etag: None,
                })
                .map_err(Failure::from_sdk),
        }
    }

    fn multipart_hash(&self) -> String {
        rustfs_utils::crypto::hex(Sha256::digest(format!("{}/{}", self.bucket, self.key)))
    }

    fn upload_path(&self, upload_id: &str) -> TestResult<String> {
        let decoded = base64_simd::URL_SAFE_NO_PAD.decode_to_vec(upload_id.as_bytes())?;
        let decoded = std::str::from_utf8(&decoded)?;
        let (_, raw) = decoded.split_once('.').ok_or("actual MPU ID omitted its deployment prefix")?;
        let (id, timestamp) = raw.split_once('x').ok_or("actual MPU ID omitted its timestamp")?;
        let parsed = Uuid::parse_str(id)?;
        assert!(!parsed.is_nil() && parsed.to_string() == id);
        assert_eq!(timestamp.parse::<i128>()?.to_string(), timestamp);
        Ok(format!("{}/{raw}", self.multipart_hash()))
    }

    fn scope(&self, operation: Operation, plane: Plane) -> TestResult<Value> {
        if matches!(plane, Plane::Lock) {
            return Ok(json!({ "class": "lifecycle", "bucket": self.bucket }));
        }
        if matches!(operation, Operation::Complete) {
            return Ok(json!({ "class": "object", "bucket": self.bucket, "key": self.key }));
        }
        if matches!(operation, Operation::Abort) {
            let path = self.upload_path(self.upload_id.as_deref().ok_or("Abort session omitted upload ID")?)?;
            return Ok(json!({ "class": "multipart_upload", "path": path }));
        }
        Ok(json!({ "class": "multipart", "sha256": self.multipart_hash() }))
    }

    async fn verify_and_cleanup(
        &self,
        run: &mut Run,
        operation: Operation,
        ack: Option<Ack>,
        available_at_create: usize,
    ) -> TestResult {
        if matches!(operation, Operation::Create) {
            return Box::pin(self.verify_created_upload(run, ack, available_at_create)).await;
        }
        let client = run.client(0)?;
        let mut recovered = self.clone();
        if ack.is_none() {
            match operation {
                Operation::Part => {
                    let parts = client
                        .list_parts()
                        .bucket(&self.bucket)
                        .key(&self.key)
                        .set_upload_id(self.upload_id.clone())
                        .send()
                        .await?;
                    assert_eq!(parts.parts().len(), 1, "failed replacement must preserve acknowledged part");
                    assert_eq!(
                        parts.parts()[0].e_tag(),
                        self.etag.as_deref(),
                        "failed replacement changed acknowledged ETag"
                    );
                    // Re-uploading first could hide damage to the previously
                    // acknowledged payload. Consume the old upload using its
                    // original ETag and verify its bytes before any new write.
                    self.execute(&client, Operation::Complete)
                        .await
                        .map_err(|error| format!("complete acknowledged old part after failed replacement: {error:?}"))?;
                    for node in 0..4 {
                        assert_object_bytes(&run.client(node)?, &self.bucket, &self.key, OLD_PART).await?;
                    }
                    let upload = client
                        .create_multipart_upload()
                        .bucket(&self.bucket)
                        .key(&self.key)
                        .send()
                        .await?;
                    let upload_id = upload.upload_id().ok_or("fresh recovery MPU omitted ID")?.to_owned();
                    assert_ne!(Some(upload_id.as_str()), self.upload_id.as_deref(), "recovery must use a fresh upload");
                    recovered.upload_id = Some(upload_id);
                    recovered.etag = None;
                }
                Operation::Complete => assert_object_bytes(&client, &self.bucket, &self.key, OLD_OBJECT).await?,
                _ => {}
            }
        }
        let ack = match ack {
            Some(ack) => ack,
            None => match recovered.execute(&client, operation).await {
                Ok(ack) => ack,
                Err(failure) if matches!(operation, Operation::Abort) && failure.code.as_deref() == Some("NoSuchUpload") => Ack {
                    upload_id: None,
                    etag: None,
                },
                Err(failure) => return Err(format!("{operation:?} did not recover after peer restart: {failure:?}").into()),
            },
        };
        match operation {
            Operation::Create => unreachable!("Create uses its actual-source admission verifier"),
            Operation::Part => {
                let mut completed = recovered;
                completed.etag = Some(ack.etag.ok_or("successful UploadPart omitted ETag")?);
                completed
                    .execute(&client, Operation::Complete)
                    .await
                    .map_err(|error| format!("complete recovered part: {error:?}"))?;
                for node in 0..4 {
                    assert_object_bytes(&run.client(node)?, &self.bucket, &self.key, NEW_PART).await?;
                }
            }
            Operation::Complete => {
                for node in 0..4 {
                    assert_object_bytes(&run.client(node)?, &self.bucket, &self.key, OLD_PART).await?;
                }
            }
            Operation::Abort => {
                // A Q delete ACK can precede the last participant's cleanup.
                // Resume the same closed upload directly; a remaining single
                // root need not appear in a read-Q listing.
                match self.execute(&client, Operation::Abort).await {
                    Ok(_) => {}
                    Err(failure) if failure.status == Some(404) && failure.code.as_deref() == Some("NoSuchUpload") => {}
                    Err(failure) => return Err(format!("resume closed native Abort cleanup: {failure:?}").into()),
                }
            }
        }
        // These sessions began with all original participants. Preserve the
        // strict cleanup oracle; Q-only Create is verified separately.
        let uploads = client
            .list_multipart_uploads()
            .bucket(&self.bucket)
            .prefix(&self.key)
            .send()
            .await?;
        for upload in uploads.uploads() {
            client
                .abort_multipart_upload()
                .bucket(&self.bucket)
                .key(&self.key)
                .upload_id(upload.upload_id().ok_or("listed upload omitted ID")?)
                .send()
                .await?;
        }
        let uploads = client
            .list_multipart_uploads()
            .bucket(&self.bucket)
            .prefix(&self.key)
            .send()
            .await?;
        assert!(uploads.uploads().is_empty(), "upload metadata survived cleanup");
        if matches!(operation, Operation::Abort) {
            let missing = client
                .head_object()
                .bucket(&self.bucket)
                .key(&self.key)
                .send()
                .await
                .expect_err("unpublished MPU must not expose an object");
            assert_eq!(missing.raw_response().map(|response| response.status().as_u16()), Some(404));
        }
        Ok(())
    }
}

#[derive(Eq, PartialEq)]
struct PhysicalUpload {
    node: usize,
    root: PathBuf,
    directories: BTreeSet<PathBuf>,
    files: BTreeMap<PathBuf, Vec<u8>>,
}

type UploadSources = BTreeMap<String, Vec<PhysicalUpload>>;

fn actual_upload_sources(run: &Run, session: &Session) -> TestResult<UploadSources> {
    let mut uploads = UploadSources::new();
    for (node, participant) in run.dist.cluster.nodes.iter().enumerate() {
        for volume in &participant.data_dirs {
            let hash_root = Path::new(volume)
                .join(RUSTFS_META_MULTIPART_BUCKET)
                .join(session.multipart_hash());
            let entries = match std::fs::read_dir(&hash_root) {
                Ok(entries) => entries,
                Err(error) if error.kind() == std::io::ErrorKind::NotFound => continue,
                Err(error) => return Err(error.into()),
            };
            for entry in entries {
                let entry = entry?;
                assert!(
                    entry.file_type()?.is_dir(),
                    "unique fixture SHA contains an unexpected non-upload artifact"
                );
                let root = entry.path();
                let raw = entry
                    .file_name()
                    .into_string()
                    .map_err(|_| "physical upload ID is not UTF-8")?;
                let mut source = PhysicalUpload {
                    node,
                    root: root.clone(),
                    directories: BTreeSet::new(),
                    files: BTreeMap::new(),
                };
                for child in walkdir::WalkDir::new(&root).sort_by_file_name() {
                    let child = child?;
                    let relative = child.path().strip_prefix(&root)?.to_owned();
                    if child.file_type().is_dir() {
                        source.directories.insert(relative);
                    } else {
                        assert!(child.file_type().is_file(), "physical source contains a non-regular artifact");
                        source.files.insert(relative, std::fs::read(child.path())?);
                    }
                }
                let copies = uploads.entry(raw).or_default();
                assert!(
                    !copies.iter().any(|copy| copy.node == node),
                    "one actual physical participant cannot supply two heads"
                );
                copies.push(source);
            }
        }
    }
    Ok(uploads)
}

fn actual_head_count(copies: &[PhysicalUpload]) -> usize {
    copies
        .iter()
        .filter(|copy| copy.files.contains_key(Path::new("xl.meta")))
        .count()
}

fn assert_sources_unchanged(run: &Run, session: &Session, expected: &UploadSources) -> TestResult {
    let actual = actual_upload_sources(run, session)?;
    assert!(
        actual == *expected,
        "native cleanup changed retained physical source bytes or directory inventory"
    );
    Ok(())
}

impl Session {
    async fn assert_no_target(&self, run: &Run) -> TestResult {
        for node in 0..4 {
            let missing = run
                .client(node)?
                .get_object()
                .bucket(&self.bucket)
                .key(&self.key)
                .send()
                .await
                .expect_err("unpublished Create must retain target absence");
            assert_eq!(missing.raw_response().map(|response| response.status().as_u16()), Some(404));
            assert_eq!(missing.as_service_error().and_then(ProvideErrorMetadata::code), Some("NoSuchKey"));
        }
        Ok(())
    }

    async fn listed_upload_ids(&self, client: &Client) -> TestResult<Vec<String>> {
        let uploads = client
            .list_multipart_uploads()
            .bucket(&self.bucket)
            .prefix(&self.key)
            .send()
            .await?;
        assert_ne!(uploads.is_truncated(), Some(true));
        let mut ids = uploads
            .uploads()
            .iter()
            .map(|upload| {
                assert_eq!(upload.key(), Some(self.key.as_str()), "the fixture key is isolated");
                upload.upload_id().map(str::to_owned).ok_or("listed actual upload omitted ID")
            })
            .collect::<Result<Vec<_>, _>>()?;
        ids.sort();
        Ok(ids)
    }

    async fn settle_admitted_create(&self, run: &Run, upload_id: String, original_nodes: BTreeSet<usize>) -> TestResult {
        let client = run.client(0)?;
        // A 3/4-created upload remains Complete-able after the 4th peer rejoins
        // as root_missing; UploadPart must keep actual_head_count == 3 and
        // materialize zero directories on the rejoined 4th peer.
        let part = client
            .upload_part()
            .bucket(&self.bucket)
            .key(&self.key)
            .upload_id(&upload_id)
            .part_number(1)
            .body(ByteStream::from_static(NEW_PART))
            .send()
            .await?;
        run.drained(&self.bucket, Uuid::new_v4()).await?;
        let path = self.upload_path(&upload_id)?;
        let raw = path.split_once('/').ok_or("admitted upload path missing root")?.1;
        let sources = actual_upload_sources(run, self)?;
        assert_eq!(sources.len(), 1, "Part must not invent another upload directory");
        let part_copies = sources.get(raw).ok_or("admitted source disappeared after Part")?;
        assert_eq!(
            part_copies.len(),
            3,
            "Part must not materialize any directory on the uninitialized 4th peer"
        );
        assert_eq!(
            actual_head_count(part_copies),
            3,
            "Part must use ordinary Q3 without initializing the missing original"
        );
        assert_eq!(
            part_copies.iter().map(|copy| copy.node).collect::<BTreeSet<_>>(),
            original_nodes,
            "Part must stay confined to the original three initialized peers"
        );
        let completed = client
            .complete_multipart_upload()
            .bucket(&self.bucket)
            .key(&self.key)
            .upload_id(&upload_id)
            .multipart_upload(
                CompletedMultipartUpload::builder()
                    .parts(
                        CompletedPart::builder()
                            .part_number(1)
                            .e_tag(part.e_tag().ok_or("admitted upload's part omitted ETag")?)
                            .build(),
                    )
                    .build(),
            )
            .send()
            .await?;
        let etag = completed.e_tag().ok_or("admitted upload completion omitted ETag")?;
        for node in 0..4 {
            let response = run
                .client(node)?
                .get_object()
                .bucket(&self.bucket)
                .key(&self.key)
                .set_version_id(completed.version_id().map(str::to_owned))
                .send()
                .await?;
            assert_eq!(response.e_tag(), Some(etag), "same-upload completion identity through node {node}");
            if let Some(version) = completed.version_id() {
                assert_eq!(response.version_id(), Some(version), "same-upload version through node {node}");
            }
            assert_eq!(
                response.body.collect().await?.into_bytes().as_ref(),
                NEW_PART,
                "same admitted upload must retain its complete acknowledged payload through node {node}"
            );
        }
        run.drained(&self.bucket, Uuid::new_v4()).await?;
        assert!(
            self.listed_upload_ids(&client).await?.is_empty(),
            "same-upload completion must settle its upload"
        );
        assert!(
            actual_upload_sources(run, self)?.is_empty(),
            "settled Q-only upload must leave zero staging directories across all four peers"
        );
        Ok(())
    }

    async fn verify_created_upload(&self, run: &mut Run, ack: Option<Ack>, available_at_create: usize) -> TestResult {
        // A returned HTTP response does not itself prove ownership drain.
        run.drained(&self.bucket, Uuid::new_v4()).await?;
        let client = run.client(0)?;
        let sources = actual_upload_sources(run, self)?;
        self.assert_no_target(run).await?;
        if let Some(ack) = ack {
            let upload_id = ack.upload_id.ok_or("acknowledged Create omitted ID")?;
            let path = self.upload_path(&upload_id)?;
            let raw = path.split_once('/').ok_or("actual upload path missing root")?.1;
            let copies = sources.get(raw).ok_or("acknowledged Create has no actual source")?;
            assert_eq!(sources.len(), 1, "the isolated Create must not invent another upload");
            assert_eq!(
                copies.len(),
                available_at_create,
                "uninitialized peers must have no physical upload directory"
            );
            assert_eq!(
                actual_head_count(copies),
                available_at_create,
                "count actual initialized physical participants"
            );
            assert!(available_at_create >= 3, "an acknowledgement still needs ordinary write quorum three");
            // Case (ii-after): Abort of the matrix's 3/4- or 4/4-created upload
            // after all four peers are online (with any missing peer as root_missing).
            client
                .abort_multipart_upload()
                .bucket(&self.bucket)
                .key(&self.key)
                .upload_id(&upload_id)
                .send()
                .await?;
            run.drained(&self.bucket, Uuid::new_v4()).await?;
            assert!(
                self.listed_upload_ids(&client).await?.is_empty(),
                "quorum native Abort must clean its upload whether initialized on 3 or 4 peers"
            );
            assert!(
                actual_upload_sources(run, self)?.is_empty(),
                "quorum native Abort after rejoin must leave zero directories across all four peers"
            );
            self.assert_no_target(run).await?;

            if available_at_create < 4 {
                // Also verify both:
                // (ii-before) a 3/4-created upload aborts cleanly (204, zero dirs) BEFORE the 4th peer rejoins, and
                // (i) a 3/4-created upload remains Complete-able (UploadPart keeping 3 heads and zero dir on the 4th peer) AFTER rejoin.
                let offline_peer = 3;
                run.dist.cluster.stop_node(offline_peer)?;
                let abort_down_id = client
                    .create_multipart_upload()
                    .bucket(&self.bucket)
                    .key(&self.key)
                    .send()
                    .await?
                    .upload_id()
                    .ok_or("3/4 Create for pre-rejoin Abort omitted ID")?
                    .to_owned();
                let settle_rejoin_id = client
                    .create_multipart_upload()
                    .bucket(&self.bucket)
                    .key(&self.key)
                    .send()
                    .await?
                    .upload_id()
                    .ok_or("3/4 Create for post-rejoin Complete omitted ID")?
                    .to_owned();
                wait_until(
                    Duration::from_secs(60),
                    || async {
                        run.lock_snapshot(&self.bucket, "drained_degraded", Uuid::new_v4(), &[0, 1, 2])
                            .await
                    },
                    "degraded three-peer scoped lock tables drained",
                )
                .await?;
                let abort_down_path = self.upload_path(&abort_down_id)?;
                let abort_down_raw = abort_down_path.split_once('/').ok_or("abort_down path missing root")?.1;
                let settle_rejoin_path = self.upload_path(&settle_rejoin_id)?;
                let settle_rejoin_raw = settle_rejoin_path.split_once('/').ok_or("settle_rejoin path missing root")?.1;
                let degraded_sources = actual_upload_sources(run, self)?;
                let expected_nodes: BTreeSet<usize> = [0, 1, 2].into_iter().collect();
                for check_raw in [abort_down_raw, settle_rejoin_raw] {
                    let check_copies = degraded_sources.get(check_raw).ok_or("3/4 Create missing physical source")?;
                    assert_eq!(check_copies.len(), 3, "offline 4th peer must have no directory");
                    assert_eq!(actual_head_count(check_copies), 3);
                    assert_eq!(check_copies.iter().map(|copy| copy.node).collect::<BTreeSet<_>>(), expected_nodes);
                }

                client
                    .abort_multipart_upload()
                    .bucket(&self.bucket)
                    .key(&self.key)
                    .upload_id(&abort_down_id)
                    .send()
                    .await?;
                wait_until(
                    Duration::from_secs(60),
                    || async {
                        run.lock_snapshot(&self.bucket, "drained_abort_down", Uuid::new_v4(), &[0, 1, 2])
                            .await
                    },
                    "degraded three-peer Abort lock tables drained",
                )
                .await?;
                assert_eq!(
                    self.listed_upload_ids(&client).await?,
                    vec![settle_rejoin_id.clone()],
                    "pre-rejoin 3/4 Abort must remove only its own upload from listing"
                );
                let after_down_abort = actual_upload_sources(run, self)?;
                assert!(
                    !after_down_abort.contains_key(abort_down_raw),
                    "pre-rejoin 3/4 Abort must leave zero directories across all four peers"
                );

                run.dist.cluster.start_node_process(offline_peer).await?;
                run.fully_rejoined("settle_rejoin", Uuid::new_v4()).await?;
                self.assert_no_target(run).await?;
                atomic_json(
                    &run.directory.join(format!("create-q-only.{}.json", Uuid::new_v4())),
                    &json!({"physical_originals": available_at_create, "abort_before_rejoin": "ok_204",
                        "abort_after_rejoin": "ok_204", "settlement": "same_upload_part_and_complete", "write_quorum": 3}),
                )
                .await?;
                self.settle_admitted_create(run, settle_rejoin_id, expected_nodes).await?;
            }
            return Ok(());
        }

        let heads: usize = sources.values().map(|copies| actual_head_count(copies)).sum();
        assert!(
            heads <= available_at_create && heads < 3,
            "failed Create cannot become an acknowledged source quorum"
        );
        let retained_ids = self.listed_upload_ids(&client).await?;
        let mut aborted_raws = BTreeSet::new();
        for upload_id in &retained_ids {
            let path = self.upload_path(upload_id)?;
            let raw = path.split_once('/').ok_or("listed path omitted upload root")?.1.to_owned();
            assert!(sources.contains_key(&raw), "listed orphan must have actual physical source bytes");
            client
                .abort_multipart_upload()
                .bucket(&self.bucket)
                .key(&self.key)
                .upload_id(upload_id)
                .send()
                .await?;
            aborted_raws.insert(raw);
        }
        run.drained(&self.bucket, Uuid::new_v4()).await?;
        assert!(
            self.listed_upload_ids(&client).await?.is_empty(),
            "discoverable sub-quorum Create orphans can be aborted once write quorum peers rejoin"
        );
        self.assert_no_target(run).await?;
        let remaining_after_orphan_abort = actual_upload_sources(run, self)?;
        for raw in &aborted_raws {
            assert!(
                !remaining_after_orphan_abort.contains_key(raw),
                "quorum orphan Abort must delete physical roots and materialize no directory on uninitialized peers"
            );
        }
        for (raw, expected) in &sources {
            if !aborted_raws.contains(raw) {
                assert!(
                    remaining_after_orphan_abort.get(raw) == Some(expected),
                    "undiscoverable sub-read-quorum roots must remain byte-for-byte unchanged"
                );
            }
        }
        assert_eq!(
            remaining_after_orphan_abort.len(),
            sources.len() - aborted_raws.len(),
            "orphan Abort must not create unexpected physical upload roots"
        );
        // A genuinely new admission proves recovery without manufacturing the
        // failed upload's missing originals or laundering it through a donor.
        let fresh = self
            .execute(&client, Operation::Create)
            .await
            .map_err(|error| format!("fresh Create after peers rejoin: {error:?}"))?;
        let fresh_id = fresh.upload_id.ok_or("fresh Create omitted ID")?;
        let fresh_path = self.upload_path(&fresh_id)?;
        let fresh_raw = fresh_path.split_once('/').ok_or("fresh path omitted upload root")?.1;
        assert!(!sources.contains_key(fresh_raw), "fresh admission must use another upload ID");
        run.drained(&self.bucket, Uuid::new_v4()).await?;
        let fresh_sources = actual_upload_sources(run, self)?;
        assert_eq!(
            actual_head_count(fresh_sources.get(fresh_raw).ok_or("fresh Create has no actual source")?),
            4,
            "fresh recovery uses its own actual all-participant originals"
        );
        client
            .abort_multipart_upload()
            .bucket(&self.bucket)
            .key(&self.key)
            .upload_id(&fresh_id)
            .send()
            .await?;
        run.drained(&self.bucket, Uuid::new_v4()).await?;
        assert_sources_unchanged(run, self, &remaining_after_orphan_abort)?;
        assert!(
            self.listed_upload_ids(&client).await?.is_empty(),
            "cleanup removes the fresh admission cleanly"
        );
        self.assert_no_target(run).await?;
        atomic_json(
            &run.directory.join(format!("create-sub-quorum.{}.json", Uuid::new_v4())),
            &json!({"physical_originals": heads, "physical_upload_roots": sources.len(),
                "discoverable_retained_uploads": retained_ids, "orphan_cleanup": "quorum_aborted",
                "fresh_all_n_admission_cleaned": true}),
        )
        .await?;
        Ok(())
    }
}

struct Run {
    dist: DistCluster,
    directory: PathBuf,
    keep: bool,
    passed: bool,
}

async fn atomic_json(path: &Path, value: &Value) -> TestResult {
    let temporary = path.with_extension("tmp");
    tokio::fs::write(&temporary, serde_json::to_vec(value)?).await?;
    tokio::fs::rename(temporary, path).await?;
    Ok(())
}

impl Run {
    async fn start(label: &str) -> TestResult<Self> {
        rustfs_binary_path_with_features(Some("e2e-test-hooks"));
        let evidence = std::env::var_os("RUSTFS_E2E_LOG_DIR");
        let keep = evidence.is_some();
        let directory = evidence
            .map(PathBuf::from)
            .unwrap_or_else(std::env::temp_dir)
            .join(format!("multipart-rpc-{label}-{}", Uuid::new_v4()));
        let directory = std::path::absolute(directory)?;
        tokio::fs::create_dir_all(&directory).await?;
        let mut dist =
            DistCluster::new_stopped_with_env(DistLayout::FourNodeFourDisk, &[("RUSTFS_STORAGE_CLASS_STANDARD", "EC:2")]).await?;
        for node in 0..4 {
            let path = directory.join(format!("peer-{node}"));
            tokio::fs::create_dir_all(&path).await?;
            dist.cluster
                .set_node_env(node, HOOK_ENV, path.to_string_lossy().into_owned())?;
        }
        dist.capture_logs_under(&directory.join("logs"))?;
        dist.cluster.start().await?;
        let run = Self {
            dist,
            directory,
            keep,
            passed: false,
        };
        run.fully_rejoined("initial", Uuid::new_v4()).await?;
        Ok(run)
    }

    /// HTTP 200 supplies read quorum, which is insufficient to arm all remote
    /// writers or consume an old part with write quorum after a peer restart.
    /// Use each coordinator's own runtime inventory; an aggregate of peers'
    /// local storage snapshots cannot establish remote-handle readmission.
    async fn fully_rejoined(&self, phase: &str, nonce: Uuid) -> TestResult {
        let http = local_http_client();
        wait_until(
            Duration::from_secs(90),
            || async {
                let mut ready = true;
                let mut observations = Vec::with_capacity(4);
                assert!(self.dist.cluster.nodes.len() >= 4);
                for (node, cluster_node) in self.dist.cluster.nodes.iter().enumerate().take(4) {
                    match http
                        .get(format!("{}/health/ready", cluster_node.url))
                        .timeout(Duration::from_secs(3))
                        .send()
                        .await
                    {
                        Ok(response) => {
                            let status = response.status();
                            let payload: Value = response.json().await?;
                            let storage = &payload["details"]["storage"];
                            let node_ready = status.is_success()
                                && payload["ready"] == true
                                && storage["source"] == "local_runtime"
                                && storage["writeQuorum"] == true
                                && storage["unavailableDrives"].as_array().is_some_and(Vec::is_empty)
                                && storage["missingDrives"].as_array().is_some_and(Vec::is_empty)
                                && payload["details"]["poolMetadata"]["ready"] == true
                                && payload["details"]["lock"]["ready"] == true;
                            ready &= node_ready;
                            observations.push(json!({ "node": node, "status": status.as_u16(), "payload": payload }));
                        }
                        Err(error) => {
                            ready = false;
                            observations.push(json!({ "node": node, "error": "transport", "timed_out": error.is_timeout() }));
                        }
                    }
                }
                atomic_json(
                    &self
                        .directory
                        .join(format!("readiness.{phase}.{nonce}.{}.json", Uuid::new_v4())),
                    &json!({ "phase": phase, "all_drives_rejoined": ready, "nodes": observations }),
                )
                .await?;
                Ok(ready)
            },
            &format!("all four coordinator runtime disk views rejoined before {phase}"),
        )
        .await
    }

    fn client(&self, node: usize) -> TestResult<Client> {
        Ok(s3_probe_client(&self.dist.client(node)?))
    }
    fn peer_dir(&self, node: usize) -> PathBuf {
        self.directory.join(format!("peer-{node}"))
    }

    async fn arm(&self, nonce: Uuid, methods: &[&str], scope: Value, bounded: bool) -> TestResult {
        self.fully_rejoined("before_arm", nonce).await?;
        let arm = json!({ "nonce": nonce, "methods": methods, "scope": scope,
            "delay": if bounded { json!({ "kind": "delay", "milliseconds": 80 }) } else { json!({ "kind": "hold" }) } });
        for node in 1..4 {
            atomic_json(&self.peer_dir(node).join("arm.json"), &arm).await?;
        }
        Ok(())
    }

    async fn observations(&self, node: usize, prefix: &str, nonce: Uuid) -> TestResult<Vec<Value>> {
        let mut entries = tokio::fs::read_dir(self.peer_dir(node)).await?;
        let mut observations = Vec::new();
        while let Some(entry) = entries.next_entry().await? {
            let name = entry.file_name().to_string_lossy().into_owned();
            if name.starts_with("hook_error.") {
                return Err(format!("RPC hook failure: {}", tokio::fs::read_to_string(entry.path()).await?).into());
            }
            if name.starts_with(&format!("{prefix}.{nonce}.")) && name.ends_with(".json") {
                observations.push(serde_json::from_slice(&tokio::fs::read(entry.path()).await?)?);
            }
        }
        Ok(observations)
    }

    async fn reached(&self, nonce: Uuid, methods: &[&str], minimum_peers: usize) -> TestResult<Vec<usize>> {
        wait_until(
            Duration::from_secs(20),
            || async {
                let mut reached_peers = 0;
                for node in 1..4 {
                    let observations = self.observations(node, "reached", nonce).await?;
                    assert!(
                        observations
                            .iter()
                            .all(|value| methods.contains(&value["method"].as_str().unwrap_or(""))),
                        "wrong method reached: {observations:?}"
                    );
                    for observation in &observations {
                        assert!(
                            observation["request_id"].as_str().is_some_and(|id| !id.is_empty()),
                            "RPC entry must carry its actual propagated request ID: {observation}"
                        );
                        if observation["method"]
                            .as_str()
                            .is_some_and(|method| method == "lock" || method == "lock_batch")
                        {
                            assert!(
                                observation["owners"].as_array().is_some_and(|owners| !owners.is_empty()
                                    && owners
                                        .iter()
                                        .all(|owner| owner[0].as_str().is_some_and(|value| !value.is_empty())
                                            && owner[1].as_str().is_some_and(|value| !value.is_empty()))),
                                "lock entry must identify its actual owner: {observation}"
                            );
                        }
                    }
                    reached_peers += usize::from(!observations.is_empty());
                }
                Ok(reached_peers >= minimum_peers)
            },
            &format!("{minimum_peers} authenticated remote method entries {nonce}"),
        )
        .await?;
        let mut peers = Vec::new();
        for node in 1..4 {
            if !self.observations(node, "reached", nonce).await?.is_empty() {
                peers.push(node);
            }
        }
        Ok(peers)
    }

    async fn release(&self, nonce: Uuid) -> TestResult {
        for node in 1..4 {
            let path = self.peer_dir(node);
            // Disarm first so retries and cleanup cannot enter the old window.
            match tokio::fs::remove_file(path.join("arm.json")).await {
                Ok(()) => {}
                Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
                Err(error) => return Err(error.into()),
            }
            tokio::fs::write(path.join(format!("release.{nonce}")), b"release").await?;
        }
        Ok(())
    }

    async fn exited(&self, nonce: Uuid, surviving: &[usize]) -> TestResult {
        for &node in surviving {
            if node == 0 {
                continue;
            }
            wait_until(
                Duration::from_secs(20),
                || async {
                    let reached = self.observations(node, "reached", nonce).await?;
                    let exited = self.observations(node, "exited", nonce).await?;
                    Ok(reached
                        .iter()
                        .all(|entry| exited.iter().any(|exit| exit["event"] == entry["event"])))
                },
                &format!("peer {node} RPC hook exited {nonce}"),
            )
            .await?;
        }
        Ok(())
    }

    async fn lock_snapshot(&self, bucket: &str, label: &str, nonce: Uuid, nodes: &[usize]) -> TestResult<bool> {
        let mut snapshots = Vec::new();
        let mut drained = true;
        for &node in nodes {
            let (status, body) = admin_request(
                &self.dist.cluster.nodes[node].admin_url(),
                Method::GET,
                "/rustfs/admin/v3/top/locks?count=1000",
                None,
                &self.dist.cluster.access_key,
                &self.dist.cluster.secret_key,
            )
            .await?;
            assert!(status.is_success(), "lock table query on peer {node}: {status}");
            let locks: Value = serde_json::from_str(&body)?;
            assert_eq!(locks["truncated"], false, "lock evidence must be complete");
            assert!(locks.get("capability_note").is_none(), "lock subsystem is required");
            let scoped: Vec<_> = locks["locks"]
                .as_array()
                .ok_or("lock response omitted inventory")?
                .iter()
                .filter(|entry| entry["bucket"] == bucket)
                .cloned()
                .collect();
            drained &= scoped.is_empty();
            snapshots.push(json!({ "node": node, "locks": scoped }));
        }
        atomic_json(&self.directory.join(format!("locks.{nonce}.{label}.json")), &json!(snapshots)).await?;
        Ok(drained)
    }

    async fn drained(&self, bucket: &str, nonce: Uuid) -> TestResult {
        wait_until(
            Duration::from_secs(60),
            || async { self.lock_snapshot(bucket, "drained", nonce, &[0, 1, 2, 3]).await },
            "real scoped remote lock tables drained",
        )
        .await
    }
}

impl Drop for Run {
    fn drop(&mut self) {
        self.dist.cluster.stop();
        if self.passed && !self.keep && self.dist.cluster.all_stopped() {
            let _ = std::fs::remove_dir_all(&self.directory);
        } else {
            eprintln!("multipart RPC evidence: {}", self.directory.display());
        }
    }
}

async fn finish_request(task: JoinHandle<Result<Ack, Box<Failure>>>) -> TestResult<Result<Ack, Box<Failure>>> {
    Ok(timeout(REQUEST_LIMIT, task)
        .await
        .map_err(|_| "MPU exceeded its unchanged production budgets and E2E observation bound")??)
}

async fn run_matrix(plane: Plane) -> TestResult {
    init_logging();
    let mut run = Run::start(&format!("{plane:?}")).await?;
    for operation in Operation::ALL {
        for scenario in [
            Scenario::BoundedDelay,
            Scenario::PostEntryThreePeers,
            Scenario::PostEntryTwoPeers,
        ] {
            let session = Session::prepare(&run, operation).await?;
            // A previous successful response can precede its commit tail and
            // lifecycle release. Establish the actual owner boundary before
            // testing a new lifecycle acquisition or cold incarnation read.
            run.drained(&session.bucket, Uuid::new_v4()).await?;
            let nonce = Uuid::new_v4();
            let methods = match plane {
                Plane::Metadata => vec![operation.method()],
                Plane::Lock => vec!["lock", "lock_batch"],
            };
            run.arm(
                nonce,
                &methods,
                session.scope(operation, plane)?,
                matches!(scenario, Scenario::BoundedDelay),
            )
            .await?;
            let client = run.client(0)?;
            let action = session.clone();
            let task = tokio::spawn(async move { action.execute(&client, operation).await });
            // A lifecycle read needs two grants. Its bounded fanout starts
            // quorum + one clients, which can be local zero plus two remotes;
            // requiring the fourth client would wait for an unissued RPC.
            let required_remote_entries = if matches!(plane, Plane::Lock) { 2 } else { 3 };
            let reached = run.reached(nonce, &methods, required_remote_entries).await?;
            let kill_count = match scenario {
                Scenario::BoundedDelay => 0,
                Scenario::PostEntryThreePeers => 1,
                Scenario::PostEntryTwoPeers => 2,
            };
            let killed: Vec<_> = reached.iter().rev().copied().take(kill_count).collect();
            assert_eq!(killed.len(), kill_count, "each killed peer must have entered the selected RPC");
            if !killed.is_empty() {
                assert!(
                    !task.is_finished(),
                    "MPU finished while only one peer could pass the selected RPC entry barrier"
                );
                run.lock_snapshot(&session.bucket, "entered", nonce, &[0, 1, 2, 3]).await?;
                for &node in &killed {
                    run.dist.cluster.stop_node(node)?;
                }
            }
            run.release(nonce).await?;
            let result = finish_request(task).await?;
            atomic_json(
                &run.directory.join(format!("response.{nonce}.json")),
                &json!({ "plane": format!("{plane:?}"), "operation": format!("{operation:?}"),
                "scenario": format!("{scenario:?}"), "reached_remote_peers": reached, "killed_peers": killed,
                "mpu_write_quorum": { "required": 3, "available_peers": 4 - killed.len(), "acknowledged": result.is_ok() },
                "lifecycle_read_quorum": { "required": 2, "available_peers": 4 - killed.len() },
                "native_abort_initial_closure": { "required": 3,
                    "closed_before_fault": matches!(operation, Operation::Abort) && matches!(plane, Plane::Metadata) },
                "ack": result.as_ref().ok(), "failure": result.as_ref().err() }),
            )
            .await?;
            let ack = if matches!(scenario, Scenario::PostEntryTwoPeers) {
                result
                    .as_ref()
                    .expect_err("insufficient write quorum must not acknowledge")
                    .assert_unavailable();
                None
            } else {
                Some(result.map_err(|failure| format!("{plane:?}/{operation:?}/{scenario:?}: {failure:?}"))?)
            };
            let surviving: Vec<_> = (0..4).filter(|node| !killed.contains(node)).collect();
            run.exited(nonce, &surviving).await?;
            if matches!(scenario, Scenario::BoundedDelay) {
                let mut delayed = 0;
                for node in 1..4 {
                    for exit in run.observations(node, "exited", nonce).await? {
                        if exit["state"] == "delay_elapsed" {
                            assert!(
                                exit["elapsed_ms"].as_u64().is_some_and(|elapsed| elapsed >= 80),
                                "selected RPC did not receive its configured bounded delay: {exit}"
                            );
                            delayed += 1;
                        }
                    }
                }
                let minimum = if matches!(plane, Plane::Metadata) { 2 } else { 1 };
                assert!(
                    delayed >= minimum,
                    "acknowledgement bypassed all delayed RPC peers: {plane:?}/{operation:?}"
                );
            }
            for &node in &killed {
                run.dist.cluster.start_node_process(node).await?;
            }
            if !killed.is_empty() {
                run.fully_rejoined("restart", nonce).await?;
            }
            session.verify_and_cleanup(&mut run, operation, ack, 4 - killed.len()).await?;
            run.drained(&session.bucket, nonce).await?;
        }
    }
    run.passed = true;
    Ok(())
}

#[tokio::test]
async fn multipart_rpc_delay_metadata_preserves_quorum_and_cleanup() -> TestResult {
    run_matrix(Plane::Metadata).await
}

#[tokio::test]
async fn multipart_rpc_delay_lock_preserves_quorum_and_cleanup() -> TestResult {
    run_matrix(Plane::Lock).await
}

#[tokio::test]
async fn multipart_rpc_delay_cancel_recreate_preserves_incarnation() -> TestResult {
    init_logging();
    let mut run = Run::start("cancel-recreate").await?;
    let session = Session::prepare(&run, Operation::Part).await?;
    // Force no cache or generation state. The real owner boundary prevents a
    // legitimate overlap memo from bypassing this cold incarnation RPC.
    run.drained(&session.bucket, Uuid::new_v4()).await?;
    let nonce = Uuid::new_v4();
    run.arm(
        nonce,
        &["read_version"],
        json!({ "class": "incarnation", "bucket": session.bucket }),
        false,
    )
    .await?;
    let client = run.client(0)?;
    let old = session.clone();
    let task = tokio::spawn(async move { old.execute(&client, Operation::Part).await });
    // The default bounded read fanout starts three drives, including at least
    // two remote peers. Do not require an RPC that the scheduler has not sent.
    run.reached(nonce, &["read_version"], 2).await?;
    run.lock_snapshot(&session.bucket, "before_disconnect", nonce, &[0, 1, 2, 3])
        .await?;
    task.abort();
    assert!(task.await.expect_err("SDK task was aborted").is_cancelled());
    // Disconnecting the client does not establish server cancellation. Release
    // the prewrite window and let the actual lifecycle writer and lock tables
    // establish that the old request no longer owns the bucket.
    run.release(nonce).await?;
    run.exited(nonce, &[1, 2, 3]).await?;
    let writer = run.client(1)?;
    timeout(REQUEST_LIMIT, writer.delete_bucket().bucket(&session.bucket).send()).await??;
    run.drained(&session.bucket, nonce).await?;
    writer.create_bucket().bucket(&session.bucket).send().await?;
    put_object(&writer, &session.bucket, &session.key, b"new incarnation sentinel".to_vec()).await?;
    for operation in [Operation::Part, Operation::Complete, Operation::Abort] {
        let failure = session
            .execute(&writer, operation)
            .await
            .expect_err("old upload ID must not mutate a recreated bucket");
        assert_eq!(failure.status, Some(404), "{operation:?}: {failure:?}");
        assert_eq!(failure.code.as_deref(), Some("NoSuchUpload"), "{operation:?}: {failure:?}");
        assert_object_bytes(&writer, &session.bucket, &session.key, b"new incarnation sentinel").await?;
    }
    let upload = writer
        .create_multipart_upload()
        .bucket(&session.bucket)
        .key("fresh.bin")
        .send()
        .await?;
    let upload_id = upload.upload_id().ok_or("fresh MPU omitted ID")?;
    let part = writer
        .upload_part()
        .bucket(&session.bucket)
        .key("fresh.bin")
        .upload_id(upload_id)
        .part_number(1)
        .body(ByteStream::from_static(NEW_PART))
        .send()
        .await?;
    writer
        .complete_multipart_upload()
        .bucket(&session.bucket)
        .key("fresh.bin")
        .upload_id(upload_id)
        .multipart_upload(
            CompletedMultipartUpload::builder()
                .parts(
                    CompletedPart::builder()
                        .part_number(1)
                        .e_tag(part.e_tag().ok_or("fresh part omitted ETag")?)
                        .build(),
                )
                .build(),
        )
        .send()
        .await?;
    for node in 0..4 {
        assert_object_bytes(&run.client(node)?, &session.bucket, "fresh.bin", NEW_PART).await?;
    }
    run.drained(&session.bucket, Uuid::new_v4()).await?;
    run.passed = true;
    Ok(())
}
