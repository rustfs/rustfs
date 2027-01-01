// Copyright 2026 RustFS Team
// SPDX-License-Identifier: Apache-2.0

//! Temporary encrypted chunks let a different node verify an ordered whole-file
//! digest. Memory remains bounded independently of negotiated native part size.

use super::receipt::{Part, Pending};
use super::*;
use crate::storage::storage_api::ecstore_object::WriteCompletion;
use bytes::{Bytes, BytesMut};
use futures_util::{
    StreamExt,
    stream::{BoxStream, try_unfold},
};
use http_body_util::BodyExt;
use rustfs_gateway_stream::{Body, PayloadCaps, PayloadRead, PayloadStream, StreamError, TrailingHeaders};
use rustfs_s3_types::s3_error;
use std::{
    pin::Pin,
    task::{Context, Poll},
};
use zeroize::Zeroizing;

const CHUNK: usize = 8 * 1024 * 1024;
const MAX_SEALED: usize = CHUNK + 64 * 1024;
const READ_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(60);
const ORPHAN_STAGING_RETENTION: Duration = Duration::hours(48);

struct Stage {
    store: Arc<ECStore>,
    prefix: String,
    key: Zeroizing<Vec<u8>>,
    size: u64,
}

impl Stage {
    fn prefix(key: Key, part: &Part) -> String {
        format!(
            "admin-v5/object-upload-data/{}/{}/{}/{}/{}/",
            key.deployment,
            faster_hex::hex_string(&key.owner),
            key.id,
            part.number,
            part.stage
        )
    }

    fn new(req: &AdminRequest, store: &Arc<ECStore>, key: Key, part: &Part) -> S3Result<Self> {
        let app = app_context_from_envelope(req.envelope())
            .filter(|app| Arc::ptr_eq(&app.object_store(), store))
            .ok_or_else(unavailable)?;
        let secret = rustfs_iam::keyring::encrypt_key()
            .or_else(|| {
                app.action_credentials_ref()
                    .get_shared()
                    .map(|cred| cred.secret_key.as_bytes().to_vec())
            })
            .filter(|value| !value.is_empty())
            .ok_or_else(unavailable)?;
        Ok(Self {
            store: store.clone(),
            prefix: Self::prefix(key, part),
            key: Zeroizing::new(secret),
            size: part.size,
        })
    }

    fn location(&self, index: u64) -> (String, Zeroizing<Vec<u8>>) {
        let path = format!("{}{index:06}", self.prefix);
        let mut password = self.key.clone();
        password.extend_from_slice(path.as_bytes());
        (path, password)
    }

    async fn write(&self, index: u64, bytes: Bytes) -> S3Result<()> {
        let (path, password) = self.location(index);
        let sealed = tokio::task::spawn_blocking(move || rustfs_crypto::encrypt_stream_io(&password, &bytes))
            .await
            .map_err(|_| unavailable())?
            .map_err(|_| unavailable())?;
        let options = StorageObjectOptions {
            max_parity: true,
            write_completion: WriteCompletion::TailDrained,
            http_preconditions: Some(HTTPPreconditions {
                if_none_match: Some("*".to_owned()),
                ..Default::default()
            }),
            ..Default::default()
        };
        com::save_config_with_opts_quiet(self.store.clone(), &path, sealed, &options)
            .await
            .map_err(|_| unavailable())
    }

    async fn read(&self, index: u64) -> S3Result<Bytes> {
        let (path, password) = self.location(index);
        let (sealed, _) = com::read_config_limited_preserve_empty_with_metadata_opts(
            self.store.clone(),
            &path,
            &StorageObjectOptions::default(),
            MAX_SEALED,
        )
        .await
        .map_err(|_| unavailable())?;
        let plain = tokio::task::spawn_blocking(move || rustfs_crypto::decrypt_stream_io(&password, &sealed))
            .await
            .map_err(|_| unavailable())?
            .map_err(|_| unavailable())?;
        if plain.len() as u64 != (self.size - index * CHUNK as u64).min(CHUNK as u64) {
            return Err(unavailable());
        }
        Ok(Bytes::from(plain))
    }

    fn stream(self) -> BoxStream<'static, S3Result<Bytes>> {
        try_unfold((self, 0), |(stage, index)| async move {
            if index >= stage.size.div_ceil(CHUNK as u64) {
                return Ok(None);
            }
            let bytes = stage.read(index).await?;
            Ok(Some((bytes, (stage, index + 1))))
        })
        .boxed()
    }
}

async fn cleanup_part(store: &Arc<ECStore>, key: Key, part: &Part) -> S3Result<()> {
    let prefix = Stage::prefix(key, part);
    for index in 0..part.size.div_ceil(CHUNK as u64) {
        match com::delete_config(store.clone(), &format!("{prefix}{index:06}")).await {
            Ok(()) | Err(StorageError::ConfigNotFound) => {}
            Err(_) => return Err(unavailable()),
        }
    }
    Ok(())
}

fn parse_staged_chunk_path(deployment: Uuid, name: &str) -> Option<(Key, u32, Uuid)> {
    let root = format!("admin-v5/object-upload-data/{deployment}/");
    let rest = name.strip_prefix(&root)?;
    let mut parts = rest.split('/');
    let raw_owner = parts.next()?;
    let raw_id = parts.next()?;
    let raw_part = parts.next()?;
    let raw_stage = parts.next()?;
    let raw_chunk = parts.next()?;
    if parts.next().is_some()
        || !protocol::valid_digest(raw_owner)
        || raw_chunk.len() != 6
        || !raw_chunk.bytes().all(|b| b.is_ascii_digit())
    {
        return None;
    }
    let part_number = raw_part.parse::<u32>().ok()?;
    if !(1..=10_000).contains(&part_number) || raw_part != part_number.to_string() {
        return None;
    }
    let mut owner = [0; 32];
    faster_hex::hex_decode(raw_owner.as_bytes(), &mut owner).ok()?;
    let id = canonical_id(raw_id)?;
    let stage = canonical_id(raw_stage)?;
    let key = Key { deployment, owner, id };
    let reconstructed = format!("{root}{raw_owner}/{id}/{part_number}/{stage}/{raw_chunk}");
    (reconstructed == name).then_some((key, part_number, stage))
}

/// Bounded TTL garbage collection for orphaned encrypted staging chunks under
/// `.rustfs.sys/admin-v5/object-upload-data/` past `ORPHAN_STAGING_RETENTION`
/// (48h, safely beyond the 24h upload TTL). Chunks still referenced by an
/// unsettled session are preserved for normal settlement.
pub(in crate::admin::handlers) async fn sweep_orphan_staging(
    store: Arc<ECStore>,
    cursor: Option<String>,
    now: OffsetDateTime,
) -> Result<Option<String>, StorageError> {
    use crate::storage::storage_api::{RUSTFS_META_BUCKET, contract::list::ListOperations as _};
    use std::collections::HashMap;

    let root = format!("admin-v5/object-upload-data/{}/", store.id);
    let page = store
        .clone()
        .list_objects_v2(RUSTFS_META_BUCKET, &root, cursor.clone(), None, 64, false, None, false)
        .await?;
    let mut sessions: HashMap<([u8; 32], Uuid), Result<Option<Session>, ()>> = HashMap::new();
    for object in page.objects {
        let Some((key, part_number, stage_id)) = parse_staged_chunk_path(store.id, &object.name) else {
            continue;
        };
        if object
            .mod_time
            .is_some_and(|modified| now - modified < ORPHAN_STAGING_RETENTION)
        {
            continue;
        }
        let cached = match sessions.entry((key.owner, key.id)) {
            std::collections::hash_map::Entry::Occupied(entry) => entry.into_mut(),
            std::collections::hash_map::Entry::Vacant(entry) => {
                let loaded = key.read(&store).await.map(|opt| opt.map(|(row, _)| row)).map_err(|_| ());
                entry.insert(loaded)
            }
        };
        let orphan = match cached {
            Ok(None) => true,
            Ok(Some(session)) => {
                let released = session.state == State::Aborted
                    || (session.state == State::Completed
                        && session.publication.as_ref().is_some_and(|proof| proof.staging_released));
                let referenced = !released
                    && (session.parts.get(&part_number).is_some_and(|p| p.stage == stage_id)
                        || session.pending.get(&part_number).is_some_and(|p| p.part.stage == stage_id));
                !referenced
            }
            Err(()) => false,
        };
        if orphan {
            let _ = com::delete_config(store.clone(), &object.name).await;
        }
    }
    if page.is_truncated {
        return page
            .next_continuation_token
            .filter(|next| !next.is_empty() && cursor.as_ref() != Some(next))
            .map(Some)
            .ok_or(StorageError::CorruptedFormat);
    }
    Ok(None)
}

struct Payload {
    stream: BoxStream<'static, S3Result<Bytes>>,
    remaining: u64,
    ended: bool,
}

impl PayloadStream for Payload {
    fn poll_read(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Result<PayloadRead, StreamError>> {
        if self.ended {
            return Poll::Ready(Err(StreamError::polled_after_eof()));
        }
        match self.stream.poll_next_unpin(cx) {
            Poll::Pending => Poll::Pending,
            Poll::Ready(Some(Ok(bytes))) if bytes.len() as u64 <= self.remaining => {
                self.remaining -= bytes.len() as u64;
                Poll::Ready(Ok(PayloadRead::Chunk(bytes)))
            }
            Poll::Ready(None) if self.remaining == 0 => {
                self.ended = true;
                Poll::Ready(Ok(PayloadRead::Eof {
                    trailers: TrailingHeaders::empty(),
                }))
            }
            Poll::Ready(_) => {
                self.ended = true;
                Poll::Ready(Err(StreamError::upstream(Box::new(std::io::Error::other("upload staging unavailable")))))
            }
        }
    }

    fn caps(&self) -> PayloadCaps {
        PayloadCaps::PUSH | PayloadCaps::KNOWN_LENGTH
    }

    fn len_hint(&self) -> Option<u64> {
        Some(self.remaining)
    }
}

fn staged_body_for(req: &AdminRequest, store: &Arc<ECStore>, key: Key, part: &Part) -> S3Result<Body> {
    Body::from_stream(Payload {
        stream: Stage::new(req, store, key, part)?.stream(),
        remaining: part.size,
        ended: false,
    })
    .map_err(|_| unavailable())
}

impl Session {
    pub(super) fn staged_body(&self, req: &AdminRequest, store: &Arc<ECStore>, part: &Part) -> S3Result<Body> {
        staged_body_for(req, store, self.key, part)
    }

    pub(super) async fn verify_manifest(&self, req: &AdminRequest, store: &Arc<ECStore>, input: &Complete) -> S3Result<()> {
        if self.plan.file.sha256.is_none() && input.sha256.is_none() {
            return Ok(());
        }
        if let (Some(declared), Some(provided)) = (&self.plan.file.sha256, &input.sha256)
            && declared != provided
        {
            return Err(s3_error!(BadDigest));
        }
        let actual = if self.parts.len() <= 1 {
            match self.parts.values().next() {
                Some(part) => part.sha256.clone(),
                None => faster_hex::hex_string(&Sha256::digest([])),
            }
        } else {
            let mut whole = Sha256::new();
            for part in self.parts.values() {
                let mut digest = Sha256::new();
                let mut stream = Stage::new(req, store, self.key, part)?.stream();
                while let Some(bytes) = stream.next().await {
                    let bytes = bytes?;
                    digest.update(&bytes);
                    whole.update(&bytes);
                }
                if faster_hex::hex_string(&digest.finalize()) != part.sha256 {
                    return Err(unavailable());
                }
            }
            faster_hex::hex_string(&whole.finalize())
        };
        if [&self.plan.file.sha256, &input.sha256]
            .into_iter()
            .flatten()
            .any(|expected| expected != &actual)
        {
            return Err(s3_error!(BadDigest));
        }
        Ok(())
    }

    pub(super) async fn cleanup_batch(&self, store: &Arc<ECStore>) -> (u64, bool) {
        // Progress is persisted after each small batch. Once cleanup starts
        // the part map is immutable and missing prior chunks are harmless.
        let mut next = self.cleanup_cursor;
        let mut skip = next;
        for part in self.parts.values().chain(self.pending.values().map(|p| &p.part)) {
            let count = part.size.div_ceil(CHUNK as u64);
            if skip >= count {
                skip -= count;
                continue;
            }
            let root = Stage::prefix(self.key, part);
            for index in skip..count {
                if next - self.cleanup_cursor >= 32 {
                    return (next, false);
                }
                match com::delete_config(store.clone(), &format!("{root}{index:06}")).await {
                    Ok(()) | Err(StorageError::ConfigNotFound) => next += 1,
                    Err(_) => return (next, false),
                }
            }
            skip = 0;
        }
        (next, skip == 0)
    }
}

async fn receive(mut body: rustfs_s3_types::Body, part: &Part, destination: Option<(&Stage, &WriteCommitGuard)>) -> S3Result<()> {
    let mut hash = Sha256::new();
    let mut remaining = part.size;
    let mut index = 0;
    let mut chunk = BytesMut::new();
    loop {
        let frame = tokio::time::timeout(READ_TIMEOUT, body.frame())
            .await
            .map_err(|_| s3_error!(RequestTimeout))?;
        let Some(frame) = frame else { break };
        let bytes = frame
            .map_err(|_| s3_error!(InvalidRequest))?
            .into_data()
            .map_err(|_| s3_error!(InvalidRequest))?;
        remaining = remaining
            .checked_sub(bytes.len() as u64)
            .ok_or_else(|| s3_error!(EntityTooLarge))?;
        hash.update(&bytes);
        if let Some((stage, guard)) = destination {
            let mut source = bytes.as_ref();
            while !source.is_empty() {
                let take = source.len().min(CHUNK - chunk.len());
                chunk.extend_from_slice(&source[..take]);
                source = &source[take..];
                if chunk.len() == CHUNK {
                    if guard.is_lock_lost() {
                        return Err(unavailable());
                    }
                    stage.write(index, chunk.split().freeze()).await?;
                    index += 1;
                }
            }
        }
    }
    if remaining != 0 {
        return Err(s3_error!(IncompleteBody));
    }
    if faster_hex::hex_string(&hash.finalize()) != part.sha256 {
        return Err(s3_error!(BadDigest));
    }
    if let Some((stage, guard)) = destination
        && !chunk.is_empty()
    {
        if guard.is_lock_lost() {
            return Err(unavailable());
        }
        stage.write(index, chunk.freeze()).await?;
    }
    Ok(())
}

struct NativePartTarget {
    bucket: String,
    object: String,
    incarnation: Uuid,
    allocation: Uuid,
    created: OffsetDateTime,
    upload_id: String,
}

impl NativePartTarget {
    fn from_session(row: &Session) -> S3Result<Self> {
        Ok(Self {
            bucket: row.plan.bucket.clone(),
            object: row.plan.file.object.clone(),
            incarnation: row.incarnation,
            allocation: row.allocation,
            created: row.created,
            upload_id: row.native_id()?.to_owned(),
        })
    }

    async fn confirm_part(&self, store: &Arc<ECStore>, part: &Part) -> S3Result<String> {
        Session::confirm_part_for(store, &self.bucket, &self.object, self.incarnation, &self.upload_id, part).await
    }

    async fn native_part(&self, req: &AdminRequest, envelope: RequestEnvelope, part: &Part, body: Body) -> S3Result<String> {
        Session::native_part_for(req, &self.bucket, &self.object, &self.upload_id, envelope, part, body).await
    }
}

enum Phase1Outcome {
    Replay(Part),
    Resume { part: Part, target: NativePartTarget },
    Stage { part: Part, stage: Stage },
}

enum Phase2Outcome {
    Done(Value),
    UploadNative {
        envelope: Box<RequestEnvelope>,
        target: NativePartTarget,
    },
}

async fn finish_acknowledge(store: Arc<ECStore>, key: Key, part: Part) -> S3Result<Value> {
    let stage_id = part.stage;
    let number = part.number;
    let cleanup_copy = part.clone();
    let result = with_config_object_write_lock(store.clone(), key.lock(), {
        let store = store.clone();
        move |guard| async move {
            let mut claim = Claim::acquire(store, guard, key).await?;
            let row = claim.session()?;
            let still_ours = row
                .pending
                .get(&number)
                .is_some_and(|pending| pending.native_started && pending.part.stage == stage_id);
            if row.active().is_err() || !still_ours {
                return Err(conflict());
            }
            claim.acknowledge(part).await
        }
    })
    .await
    .map_err(|_| unavailable())?;
    if let Err(error) = result {
        if error.status_code() == Some(StatusCode::CONFLICT) {
            let _ = cleanup_part(&store, key, &cleanup_copy).await;
        }
        return Err(error);
    }
    result
}

pub(super) async fn write_part(
    store: Arc<ECStore>,
    key: Key,
    part_guard: WriteCommitGuard,
    req: AdminRequest,
    body: rustfs_s3_types::Body,
    number: u32,
    digest: String,
) -> S3Result<Value> {
    let (mut req, phase1) = with_config_object_write_lock(store.clone(), key.lock(), {
        let store = store.clone();
        let digest = digest.clone();
        move |guard| async move {
            let mut req = req;
            let result = async {
                key.reauthorize(&mut req, &store).await?;
                let mut claim = Claim::acquire(store.clone(), guard, key).await?;
                let row = claim.session()?;
                row.active()?;
                let size = row.plan.bytes(number)?;
                row.authorize_part(&req, &store, number, &digest).await?;
                protocol::check_length(req.headers(), size)?;
                if let Some(existing) = row.parts.get(&number) {
                    if existing.sha256 != digest {
                        return Err(conflict());
                    }
                    return Ok(Phase1Outcome::Replay(existing.clone()));
                }
                if let Some(pending) = row.pending.get(&number) {
                    let part = pending.part.clone();
                    if pending.native_started {
                        if part.sha256 != digest {
                            return Err(conflict());
                        }
                        return Ok(Phase1Outcome::Resume {
                            part,
                            target: NativePartTarget::from_session(row)?,
                        });
                    }
                    cleanup_part(&store, row.key, &part).await?;
                }
                let part = Part {
                    number,
                    size,
                    sha256: digest,
                    stage: Uuid::new_v4(),
                    native_etag: None,
                };
                let stage = Stage::new(&req, &store, row.key, &part)?;
                claim.session_mut()?.pending.insert(
                    number,
                    Pending {
                        part: part.clone(),
                        native_started: false,
                    },
                );
                claim.save().await?;
                Ok(Phase1Outcome::Stage { part, stage })
            }
            .await;
            (req, result)
        }
    })
    .await
    .map_err(|_| unavailable())?;
    let phase1 = phase1?;

    match phase1 {
        Phase1Outcome::Replay(existing) => {
            receive(body, &existing, None).await?;
            key.reauthorize(&mut req, &store).await?;
            let (row, _) = key.read(&store).await?.ok_or_else(|| s3_error!(NoSuchUpload))?;
            row.active()?;
            if row.parts.get(&number) != Some(&existing) {
                return Err(conflict());
            }
            row.authorize_part(&req, &store, number, &digest).await?;
            Ok(existing.render())
        }
        Phase1Outcome::Resume { mut part, target } => {
            receive(body, &part, None).await?;
            key.reauthorize(&mut req, &store).await?;
            let (row, _) = key.read(&store).await?.ok_or_else(|| s3_error!(NoSuchUpload))?;
            row.active()?;
            if !row
                .pending
                .get(&number)
                .is_some_and(|pending| pending.native_started && pending.part == part)
            {
                return Err(conflict());
            }
            let envelope = row.authorize_part(&req, &store, number, &digest).await?;
            let native_etag = match target.confirm_part(&store, &part).await {
                Ok(etag) => etag,
                Err(_) => {
                    if !store
                        .admin_multipart_part_available(
                            &target.bucket,
                            &target.object,
                            target.incarnation,
                            target.allocation,
                            target.created,
                            number as usize,
                        )
                        .await
                        .map_err(|_| unavailable())?
                    {
                        return Err(unavailable());
                    }
                    if part_guard.is_lock_lost() {
                        return Err(unavailable());
                    }
                    // Only a quorum still able to admit this ordinal may
                    // restart an attempt that did not reach native rename.
                    // Read the immutable original body, never replacement bytes.
                    let staged = staged_body_for(&req, &store, key, &part)?;
                    target.native_part(&req, envelope, &part, staged).await?
                }
            };
            part.native_etag = Some(native_etag);
            finish_acknowledge(store, key, part).await
        }
        Phase1Outcome::Stage { mut part, stage } => {
            if let Err(error) = receive(body, &part, Some((&stage, &part_guard))).await {
                if cleanup_part(&store, key, &part).await.is_ok() {
                    let part_stage = part.stage;
                    let store_c = store.clone();
                    let _ = with_config_object_write_lock(store_c.clone(), key.lock(), move |guard| async move {
                        let mut claim = Claim::acquire(store_c, guard, key).await?;
                        if let Some(row) = claim.row.as_mut()
                            && row.active().is_ok()
                            && row
                                .pending
                                .get(&number)
                                .is_some_and(|pending| pending.part.stage == part_stage && !pending.native_started)
                        {
                            row.pending.remove(&number);
                            let _ = claim.save().await;
                        }
                        Ok::<_, S3Error>(())
                    })
                    .await;
                }
                return Err(error);
            }
            let part_stage = part.stage;
            let phase2_locked = with_config_object_write_lock(store.clone(), key.lock(), {
                let store = store.clone();
                let part = part.clone();
                let digest = digest.clone();
                move |guard| async move {
                    let mut req = req;
                    let mut commit_attempted = false;
                    let result = async {
                        key.reauthorize(&mut req, &store).await?;
                        let mut claim = Claim::acquire(store.clone(), guard, key).await?;
                        let row = claim.session()?;
                        let still_ours = row
                            .pending
                            .get(&number)
                            .is_some_and(|pending| pending.part.stage == part_stage && !pending.native_started);
                        if row.active().is_err() || !still_ours {
                            return Err(conflict());
                        }
                        let envelope = row.authorize_part(&req, &store, number, &digest).await?;
                        if !row.plan.multipart() {
                            commit_attempted = true;
                            return claim.acknowledge(part).await.map(Phase2Outcome::Done);
                        }
                        let target = NativePartTarget::from_session(row)?;
                        claim
                            .session_mut()?
                            .pending
                            .get_mut(&number)
                            .ok_or_else(unavailable)?
                            .native_started = true;
                        commit_attempted = true;
                        claim.save().await?;
                        Ok(Phase2Outcome::UploadNative {
                            envelope: Box::new(envelope),
                            target,
                        })
                    }
                    .await;
                    (req, result, commit_attempted)
                }
            })
            .await;
            let (req, phase2, commit_attempted) = match phase2_locked {
                Ok(tuple) => tuple,
                Err(_) => {
                    if cleanup_part(&store, key, &part).await.is_ok() {
                        let store_c = store.clone();
                        let _ = with_config_object_write_lock(store_c.clone(), key.lock(), move |guard| async move {
                            let mut claim = Claim::acquire(store_c, guard, key).await?;
                            if let Some(row) = claim.row.as_mut()
                                && row.active().is_ok()
                                && row
                                    .pending
                                    .get(&number)
                                    .is_some_and(|pending| pending.part.stage == part_stage && !pending.native_started)
                            {
                                row.pending.remove(&number);
                                let _ = claim.save().await;
                            }
                            Ok::<_, S3Error>(())
                        })
                        .await;
                    }
                    return Err(unavailable());
                }
            };
            let (envelope, target) = match phase2 {
                Ok(Phase2Outcome::Done(value)) => return Ok(value),
                Ok(Phase2Outcome::UploadNative { envelope, target }) => (*envelope, target),
                Err(error) => {
                    if !commit_attempted
                        && cleanup_part(&store, key, &part).await.is_ok()
                        && error.status_code() != Some(StatusCode::CONFLICT)
                    {
                        let store_c = store.clone();
                        let _ = with_config_object_write_lock(store_c.clone(), key.lock(), move |guard| async move {
                            let mut claim = Claim::acquire(store_c, guard, key).await?;
                            if let Some(row) = claim.row.as_mut()
                                && row.active().is_ok()
                                && row
                                    .pending
                                    .get(&number)
                                    .is_some_and(|pending| pending.part.stage == part_stage && !pending.native_started)
                            {
                                row.pending.remove(&number);
                                let _ = claim.save().await;
                            }
                            Ok::<_, S3Error>(())
                        })
                        .await;
                    }
                    return Err(error);
                }
            };
            if part_guard.is_lock_lost() {
                return Err(unavailable());
            }
            let staged = staged_body_for(&req, &store, key, &part)?;
            #[cfg(test)]
            super::tests::disconnect(key.id, super::tests::Cut::BeforePart)?;
            let native_etag = target.native_part(&req, envelope, &part, staged).await?;
            #[cfg(test)]
            super::tests::disconnect(key.id, super::tests::Cut::AfterPart)?;
            part.native_etag = Some(native_etag);
            finish_acknowledge(store, key, part).await
        }
    }
}

impl Claim {
    async fn acknowledge(&mut self, part: Part) -> S3Result<Value> {
        let result = part.render();
        let row = self.session_mut()?;
        row.active()?;
        row.pending.remove(&part.number);
        row.parts.insert(part.number, part);
        row.parts_revision = Uuid::new_v4();
        self.save().await?;
        Ok(result)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn object_upload_sweep_retires_expired_private_chunks_without_abort() {
        crate::app::gating_test_env::run_isolated_root_test("object-upload-cleanup", || async {
            let dir = tempfile::tempdir().unwrap();
            let env = rustfs_test_utils::TestECStoreEnv::builder()
                .base_dir(dir.path())
                .init_bucket_metadata(true)
                .build()
                .await;
            let store = env.ecstore;
            let mut session = super::super::tests::open(3);
            session.key.deployment = store.id;
            session.created -= Duration::hours(25);
            let key = session.key;
            let part = Part {
                number: 1,
                size: 3,
                sha256: faster_hex::hex_string(&Sha256::digest(b"abc")),
                stage: Uuid::new_v4(),
                native_etag: None,
            };
            let location = format!("{}000000", Stage::prefix(key, &part));
            com::save_config_with_opts_quiet(
                store.clone(),
                &location,
                b"opaque chunk".to_vec(),
                &StorageObjectOptions::default(),
            )
            .await
            .unwrap();
            session.parts.insert(1, part);
            let current = store.clone();
            with_config_object_write_lock(store.clone(), key.lock(), move |guard| async move {
                let mut claim = Claim::acquire(current, guard, key).await?;
                claim.row = Some(session);
                claim.save().await
            })
            .await
            .unwrap()
            .unwrap();
            assert!(sweep(store.clone(), None).await.unwrap().is_none());
            let (row, _) = key.read(&store).await.unwrap().unwrap();
            assert!(row.retired);
            assert!(row.parts.is_empty());
            assert!(row.cancellation.is_none());
            assert_eq!(row.render().unwrap()["state"], "EXPIRED");
            assert!(row.active().is_err());
            assert!(row.cancel_condition().is_ok());
            assert!(matches!(com::read_config(store, &location).await, Err(StorageError::ConfigNotFound)));
        });
    }

    #[tokio::test]
    async fn object_upload_replay_checks_every_body_byte() {
        let part = Part {
            number: 1,
            size: 3,
            sha256: faster_hex::hex_string(&Sha256::digest(b"abc")),
            stage: Uuid::new_v4(),
            native_etag: None,
        };
        receive("abc".into(), &part, None).await.unwrap();
        for invalid in ["ab", "abcd", "abd"] {
            assert!(receive(invalid.into(), &part, None).await.is_err());
        }
        let interrupted = rustfs_s3_types::Body::from_stream(futures_util::stream::iter([
            Ok(Bytes::from_static(b"abc")),
            Err(std::io::Error::other("interrupted")),
        ]));
        assert!(receive(interrupted, &part, None).await.is_err());
    }

    #[test]
    fn object_upload_sweep_uses_active_marker_and_expires_installing_sessions() {
        crate::app::gating_test_env::run_isolated_root_test("object-upload-active-installing", || async {
            let dir = tempfile::tempdir().unwrap();
            let env = rustfs_test_utils::TestECStoreEnv::builder()
                .base_dir(dir.path())
                .init_bucket_metadata(true)
                .build()
                .await;
            let store = env.ecstore;

            // 1. Expired State::Installing session must be expired, settled by sweep, and lose its active marker.
            let mut installing = super::super::tests::open(10 * 1024 * 1024);
            installing.key.deployment = store.id;
            installing.state = State::Installing;
            installing.installation = None;
            let prepared_raw = "{}".to_owned();
            installing.prepared = Some((prepared_raw.clone(), Sha256::digest(prepared_raw.as_bytes()).into()));
            installing.created -= Duration::hours(25);
            assert!(installing.expiration_due());
            let wire = installing.render().unwrap();
            assert_eq!(wire["state"], "EXPIRED");
            assert!(wire.get("retryAfterSeconds").is_none());
            assert!(installing.settlement_pending());
            let installing_key = installing.key;
            let current = store.clone();
            with_config_object_write_lock(store.clone(), installing_key.lock(), move |guard| async move {
                let mut claim = Claim::acquire(current, guard, installing_key).await?;
                claim.row = Some(installing);
                claim.save().await
            })
            .await
            .unwrap()
            .unwrap();
            assert!(com::read_config(store.clone(), &installing_key.active_path()).await.is_ok());

            // 2. Settled historical session must not keep an active marker so sweep never visits it.
            let mut settled = super::super::tests::open(0);
            settled.key.deployment = store.id;
            settled.state = State::Aborted;
            settled.cancellation = Some(Cancel {
                etag: settled.etag(),
                request_id: Uuid::new_v4().to_string(),
            });
            let settled_key = settled.key;
            let current = store.clone();
            with_config_object_write_lock(store.clone(), settled_key.lock(), move |guard| async move {
                let mut claim = Claim::acquire(current, guard, settled_key).await?;
                claim.row = Some(settled);
                claim.save().await
            })
            .await
            .unwrap()
            .unwrap();
            assert!(matches!(
                com::read_config(store.clone(), &settled_key.active_path()).await,
                Err(StorageError::ConfigNotFound)
            ));

            assert!(sweep(store.clone(), None).await.unwrap().is_none());
            let (row, _) = installing_key.read(&store).await.unwrap().unwrap();
            assert!(row.retired);
            assert!(!row.settlement_pending());
            assert_eq!(row.render().unwrap()["state"], "EXPIRED");
            assert!(matches!(
                com::read_config(store.clone(), &installing_key.active_path()).await,
                Err(StorageError::ConfigNotFound)
            ));
        });
    }

    #[test]
    fn object_upload_verify_manifest_short_circuits_without_reading_staged_chunks() {
        use crate::admin::operation::test_support::TestRequest;

        crate::app::gating_test_env::run_isolated_root_test("object-upload-verify-short-circuit", || async {
            let dir = tempfile::tempdir().unwrap();
            let env = rustfs_test_utils::TestECStoreEnv::builder()
                .base_dir(dir.path())
                .init_bucket_metadata(true)
                .build()
                .await;
            let store = env.ecstore;
            let req = TestRequest::new(Method::POST, "/rustfs/admin/objectUploads/test:complete").build();

            // Multi-part session without any staged chunks on disk: omitting sha256 short-circuits cleanly.
            let mut mp = super::super::tests::open(10 * 1024 * 1024);
            mp.key.deployment = store.id;
            for number in 1..=mp.plan.part_count {
                mp.parts.insert(
                    number,
                    Part {
                        number,
                        size: mp.plan.bytes(number).unwrap(),
                        sha256: faster_hex::hex_string(&Sha256::digest([number as u8])),
                        stage: Uuid::new_v4(),
                        native_etag: Some(format!("etag-{number}")),
                    },
                );
            }
            let no_digest = Complete {
                etag: mp.etag(),
                request_id: Uuid::new_v4().to_string(),
                sha256: None,
            };
            mp.verify_manifest(&req, &store, &no_digest)
                .await
                .expect("complete without sha256 must not read staged chunks");

            // Single-part session with sha256 compares directly against part.sha256 without reading chunks.
            let mut single = super::super::tests::open(3);
            single.key.deployment = store.id;
            let part_digest = faster_hex::hex_string(&Sha256::digest(b"abc"));
            single.parts.insert(
                1,
                Part {
                    number: 1,
                    size: 3,
                    sha256: part_digest.clone(),
                    stage: Uuid::new_v4(),
                    native_etag: None,
                },
            );
            let matching = Complete {
                etag: single.etag(),
                request_id: Uuid::new_v4().to_string(),
                sha256: Some(part_digest),
            };
            single
                .verify_manifest(&req, &store, &matching)
                .await
                .expect("single-part sha256 matches part.sha256 directly");
            let mismatched = Complete {
                etag: single.etag(),
                request_id: Uuid::new_v4().to_string(),
                sha256: Some("0".repeat(64)),
            };
            assert_eq!(
                single.verify_manifest(&req, &store, &mismatched).await.unwrap_err().code(),
                &S3ErrorCode::BadDigest
            );
        });
    }

    #[test]
    fn object_upload_sweep_terminal_receipts_reaps_only_expired_settled_receipts() {
        crate::app::gating_test_env::run_isolated_root_test("object-upload-terminal-gc", || async {
            let dir = tempfile::tempdir().unwrap();
            let env = rustfs_test_utils::TestECStoreEnv::builder()
                .base_dir(dir.path())
                .init_bucket_metadata(true)
                .build()
                .await;
            let store = env.ecstore;
            let base_now = OffsetDateTime::now_utc();

            // 1. Settled aborted receipt.
            let mut aborted = super::super::tests::open(0);
            aborted.key.deployment = store.id;
            aborted.state = State::Aborted;
            aborted.cancellation = Some(Cancel {
                etag: aborted.etag(),
                request_id: Uuid::new_v4().to_string(),
            });
            let aborted_key = aborted.key;
            let current = store.clone();
            with_config_object_write_lock(store.clone(), aborted_key.lock(), move |guard| async move {
                let mut claim = Claim::acquire(current, guard, aborted_key).await?;
                claim.row = Some(aborted);
                claim.save().await
            })
            .await
            .unwrap()
            .unwrap();

            // 2. Active open receipt (must never be deleted even far in the future until retired).
            let mut active = super::super::tests::open(0);
            active.key.deployment = store.id;
            let active_key = active.key;
            let current = store.clone();
            with_config_object_write_lock(store.clone(), active_key.lock(), move |guard| async move {
                let mut claim = Claim::acquire(current, guard, active_key).await?;
                claim.row = Some(active);
                claim.save().await
            })
            .await
            .unwrap()
            .unwrap();

            // Within 30-day TERMINAL_RETENTION: neither receipt is deleted.
            assert!(
                sweep_terminal_receipts(store.clone(), None, base_now + Duration::days(10))
                    .await
                    .unwrap()
                    .is_none()
            );
            assert!(aborted_key.read(&store).await.unwrap().is_some());
            assert!(active_key.read(&store).await.unwrap().is_some());

            // Past 30-day TERMINAL_RETENTION: settled aborted receipt is reaped, active non-retired receipt stays.
            assert!(
                sweep_terminal_receipts(store.clone(), None, base_now + Duration::days(31))
                    .await
                    .unwrap()
                    .is_none()
            );
            assert!(aborted_key.read(&store).await.unwrap().is_none());
            assert!(active_key.read(&store).await.unwrap().is_some());
        });
    }

    #[test]
    fn object_upload_sweep_orphan_staging_reaps_only_aged_unreferenced_chunks() {
        crate::app::gating_test_env::run_isolated_root_test("object-upload-orphan-staging-gc", || async {
            let dir = tempfile::tempdir().unwrap();
            let env = rustfs_test_utils::TestECStoreEnv::builder()
                .base_dir(dir.path())
                .init_bucket_metadata(true)
                .build()
                .await;
            let store = env.ecstore;
            let base_now = OffsetDateTime::now_utc();

            // 1. Orphan chunk with no receipt at all.
            let missing_row = super::super::tests::open(3);
            let mut missing_key = missing_row.key;
            missing_key.deployment = store.id;
            let missing_part = Part {
                number: 1,
                size: 3,
                sha256: faster_hex::hex_string(&Sha256::digest(b"abc")),
                stage: Uuid::new_v4(),
                native_etag: None,
            };
            let missing_chunk = format!("{}000000", Stage::prefix(missing_key, &missing_part));

            // 2. Active unsettled session referencing part 1 (stage A) while an orphaned stage B exists.
            let mut unsettled = super::super::tests::open(10 * 1024 * 1024);
            unsettled.key.deployment = store.id;
            let referenced_part = Part {
                number: 1,
                size: unsettled.plan.bytes(1).unwrap(),
                sha256: faster_hex::hex_string(&Sha256::digest(b"ref")),
                stage: Uuid::new_v4(),
                native_etag: None,
            };
            let orphan_stage_part = Part {
                stage: Uuid::new_v4(),
                ..referenced_part.clone()
            };
            unsettled.pending.insert(
                1,
                Pending {
                    part: referenced_part.clone(),
                    native_started: false,
                },
            );
            let unsettled_key = unsettled.key;
            let current = store.clone();
            with_config_object_write_lock(store.clone(), unsettled_key.lock(), move |guard| async move {
                let mut claim = Claim::acquire(current, guard, unsettled_key).await?;
                claim.row = Some(unsettled);
                claim.save().await
            })
            .await
            .unwrap()
            .unwrap();
            let referenced_chunk = format!("{}000000", Stage::prefix(unsettled_key, &referenced_part));
            let orphan_stage_chunk = format!("{}000000", Stage::prefix(unsettled_key, &orphan_stage_part));

            for path in [&missing_chunk, &referenced_chunk, &orphan_stage_chunk] {
                let opts = StorageObjectOptions {
                    mod_time: Some(base_now),
                    ..Default::default()
                };
                com::save_config_with_opts_quiet(store.clone(), path, b"sealed".to_vec(), &opts)
                    .await
                    .unwrap();
            }

            // Within 48h retention: nothing deleted.
            assert!(
                sweep_orphan_staging(store.clone(), None, base_now + Duration::hours(25))
                    .await
                    .unwrap()
                    .is_none()
            );
            for path in [&missing_chunk, &referenced_chunk, &orphan_stage_chunk] {
                assert!(com::read_config(store.clone(), path).await.is_ok());
            }

            // Past 48h retention: unreferenced orphans deleted, referenced unsettled chunk preserved.
            assert!(
                sweep_orphan_staging(store.clone(), None, base_now + Duration::hours(49))
                    .await
                    .unwrap()
                    .is_none()
            );
            assert!(matches!(
                com::read_config(store.clone(), &missing_chunk).await,
                Err(StorageError::ConfigNotFound)
            ));
            assert!(matches!(
                com::read_config(store.clone(), &orphan_stage_chunk).await,
                Err(StorageError::ConfigNotFound)
            ));
            assert!(com::read_config(store.clone(), &referenced_chunk).await.is_ok());
        });
    }

    #[test]
    fn object_upload_post_cancel_receive_failure_preserves_cleanup_cursor_and_pending() {
        use crate::admin::handlers::object_api::Routes;
        use crate::admin::operation::test_support::TestRequest;
        use crate::admin::runtime_sources::{AppContext, ServerContextSlot, publish_test_app_context};
        use rustfs_iam::store::{
            Store as _, UserType,
            object::{IAM_CONFIG_PREFIX, ObjectStore},
        };
        use rustfs_madmin::{AccountStatus, AddOrUpdateUserReq};
        use rustfs_policy::policy::Policy;
        use tokio::sync::Notify;

        crate::app::gating_test_env::run_isolated_root_test("object-upload-cleanup-cursor", || async {
            let dir = tempfile::tempdir().unwrap();
            let env = rustfs_test_utils::TestECStoreEnv::builder()
                .base_dir(dir.path())
                .init_bucket_metadata(true)
                .build()
                .await;
            crate::admin::storage_api::runtime::bootstrap_ctx().set_endpoints(env.endpoint_pools.clone());
            env.make_bucket("photos", true).await;
            ObjectStore::new(env.ecstore.clone())
                .save_iam_config(json!({"version":1}), format!("{}/format.json", *IAM_CONFIG_PREFIX))
                .await
                .unwrap();
            let iam = rustfs_iam::build_iam_sys(env.ecstore.clone()).await.unwrap();
            let principal = "cursor-uploader";
            let secret = Uuid::new_v4().to_string();
            let policy = json!({
                "Version": "2012-10-17",
                "Statement": [{
                    "Effect": "Allow",
                    "Action": ["s3:PutObject", "s3:AbortMultipartUpload"],
                    "Resource": ["arn:aws:s3:::photos/*"]
                }]
            });
            iam.set_policy(principal, Policy::parse_config(&serde_json::to_vec(&policy).unwrap()).unwrap())
                .await
                .unwrap();
            iam.create_user(
                principal,
                &AddOrUpdateUserReq {
                    secret_key: secret.clone(),
                    policy: None,
                    status: AccountStatus::Enabled,
                },
            )
            .await
            .unwrap();
            iam.policy_db_set(principal, UserType::Reg, false, principal).await.unwrap();
            let app = Arc::new(AppContext::with_default_interfaces(
                env.ecstore.clone(),
                iam.clone(),
                Arc::new(rustfs_kms::KmsServiceManager::new()),
            ));
            assert!(app.publish_action_credentials(rustfs_credentials::Credentials {
                access_key: "test-cursor-root".to_owned(),
                secret_key: Uuid::new_v4().to_string(),
                status: "on".to_owned(),
                ..Default::default()
            }));
            publish_test_app_context(app.clone());
            let slot = ServerContextSlot::new();
            assert!(slot.install(app));
            let routes = Arc::new(Routes::from_contract().unwrap());
            let request = |method: Method, path: &str| {
                TestRequest::new(method, format!("/rustfs/admin/{path}"))
                    .extension(slot.clone())
                    .credentials(principal, &secret, None)
                    .console_enabled(true)
                    .header("host", "console.test")
                    .header("x-rustfs-admin-contract", "distributed-v2")
            };

            let create = json!({
                "requestId": Uuid::new_v4(),
                "file": {
                    "object": "cursor/test",
                    "sizeBytes": "4",
                    "contentType": "application/octet-stream"
                }
            });
            let resp = routes
                .call(
                    request(Method::POST, "buckets/photos/objectUploads")
                        .header("content-type", "application/json")
                        .body(create.to_string())
                        .build(),
                )
                .await
                .unwrap();
            let (status, _, mut body) = resp.into_parts();
            assert_eq!(status, StatusCode::OK);
            let row: Value = serde_json::from_slice(&body.store_all_limited(16 * 1024).await.unwrap()).unwrap();
            let name = row["name"].as_str().unwrap().to_owned();
            let id = Uuid::parse_str(name.strip_prefix("objectUploads/").unwrap()).unwrap();

            let started = Arc::new(Notify::new());
            let release = Arc::new(Notify::new());
            let failing_stream = {
                let started = started.clone();
                let release = release.clone();
                futures_util::stream::unfold(0u8, move |step| {
                    let started = started.clone();
                    let release = release.clone();
                    async move {
                        match step {
                            0 => Some((Ok::<Bytes, std::io::Error>(Bytes::from_static(b"ab")), 1)),
                            1 => {
                                started.notify_one();
                                release.notified().await;
                                Some((Err(std::io::Error::other("client disconnected")), 2))
                            }
                            _ => None,
                        }
                    }
                })
            };
            let digest = format!("sha-256=:{}:", base64_simd::STANDARD.encode_to_string(Sha256::digest(b"abcd")));
            let put_req = request(Method::PUT, &format!("media/{name}/parts/1"))
                .header("content-type", "application/octet-stream")
                .header("content-digest", &digest)
                .body(rustfs_s3_types::Body::from_stream(failing_stream))
                .build();
            let put_task = {
                let routes = routes.clone();
                tokio::spawn(async move { routes.call(put_req).await })
            };
            tokio::time::timeout(std::time::Duration::from_secs(10), started.notified())
                .await
                .expect("part 1 entered receive");

            // Transition session to CleanupPending with a nonzero cleanup_cursor (simulating cancel/sweep in progress).
            let mut auth_req = request(Method::GET, &name).build();
            authenticate_settings_request(&mut auth_req).await.unwrap();
            let key = Key::new(&auth_req, &env.ecstore, id).await.unwrap();
            let store_c = env.ecstore.clone();
            with_config_object_write_lock(env.ecstore.clone(), key.lock(), move |guard| async move {
                let mut claim = Claim::acquire(store_c, guard, key).await?;
                let session = claim.session_mut()?;
                session.cancellation = Some(Cancel {
                    etag: session.etag(),
                    request_id: Uuid::new_v4().to_string(),
                });
                session.state = State::CleanupPending;
                session.cleanup_cursor = 1;
                claim.save().await
            })
            .await
            .unwrap()
            .unwrap();

            // Let receive() fail; it must NOT remove part 1 from pending while session is not active.
            release.notify_one();
            let put_res = tokio::time::timeout(std::time::Duration::from_secs(10), put_task)
                .await
                .unwrap()
                .unwrap();
            assert!(put_res.is_err());

            let (after, _) = key.read(&env.ecstore).await.unwrap().unwrap();
            assert!(after.state == State::CleanupPending);
            assert_eq!(after.cleanup_cursor, 1);
            assert!(
                after.pending.contains_key(&1),
                "post-cancel receive failure must not shift pending under nonzero cleanup_cursor"
            );
        });
    }
}
