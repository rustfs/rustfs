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

//! Serving side of internode NIXL chunk reads and shard writes.
//!
//! A peer asks for one range of a shard file on a local disk and names a
//! buffer registered with its NIXL agent (signed query); this node reads the
//! range into its own registered staging memory and writes it into that buffer
//! with a NIXL WRITE before answering with the byte count. The request's
//! signature is checked by the internode dispatcher before it reaches here.

use crate::storage::storage_api::rpc_consumer::nixl_read::{
    Disk, DiskAPI as _, NIXL_BYTES_HEADER, NIXL_METADATA_HEADER, WRITE_FILE_NIXL_PATH, check_and_record_signed_rpc_nonce,
    find_local_disk_by_ref_for_rpc,
};
use futures::future::BoxFuture;
use http::{HeaderValue, Request, Response, StatusCode};
use hyper::body::Incoming;
use rustfs_io_metrics::internode_metrics::{INTERNODE_OPERATION_PUT_FILE_STREAM, INTERNODE_TRANSPORT_BACKEND_RDMA};
use rustfs_nixl::RdmaToken;
use rustfs_s3_types::Body;
use sha2::{Digest, Sha256};
use std::sync::{Arc, OnceLock};
use std::time::Duration;
use tokio::io::{AsyncWrite, AsyncWriteExt};
use tracing::warn;

/// This node's NIXL agent, installed by the S3-over-RDMA service once it runs.
/// It lives here, below the app layer, so these handlers can reach it.
static NIXL_SERVER: OnceLock<Arc<rustfs_nixl::NixlServer>> = OnceLock::new();

/// Records this node's NIXL agent; the first installation wins.
pub(crate) fn install_nixl_server(server: Arc<rustfs_nixl::NixlServer>) {
    let _ = NIXL_SERVER.set(server);
}

/// This node's NIXL agent, once the transport service is running.
pub(crate) fn nixl_server() -> Option<Arc<rustfs_nixl::NixlServer>> {
    NIXL_SERVER.get().cloned()
}

/// Finishes one segment's file. A flush is not enough: the direct-I/O disk
/// writer writes its trailing sub-alignment bytes only on shutdown, so a
/// segment closed with a flush loses its tail (as the TCP put-file path,
/// this shuts the writer down).
fn finish_segment_file<'a, W: AsyncWrite + Unpin + Send + 'a>(file: &'a mut W) -> BoxFuture<'a, std::io::Result<()>> {
    Box::pin(async move { file.shutdown().await })
}

const EVENT_NIXL_INTERNODE_READ: &str = "nixl_internode_read";
const LOG_COMPONENT_INTERNODE_RPC: &str = "internode_rpc";
const LOG_SUBSYSTEM_NIXL: &str = "nixl";
/// How long a request waits for a free staging chunk before it is refused.
const STAGING_WAIT: Duration = Duration::from_secs(30);

#[derive(Debug, serde::Deserialize)]
struct NixlReadQuery {
    disk: String,
    volume: String,
    path: String,
    offset: u64,
    length: usize,
    nixl_agent: String,
    nixl_buffer: String,
    nixl_md: String,
}

fn reply(status: StatusCode, message: impl Into<String>) -> Response<Body> {
    let mut response = Response::new(Body::from(message.into()));
    *response.status_mut() = status;
    response
}

fn refuse(status: StatusCode, reason: &'static str, detail: impl std::fmt::Display) -> Response<Body> {
    warn!(
        event = EVENT_NIXL_INTERNODE_READ,
        component = LOG_COMPONENT_INTERNODE_RPC,
        subsystem = LOG_SUBSYSTEM_NIXL,
        result = "refused",
        status_code = status.as_u16(),
        reason,
        detail = %detail,
        "nixl internode read refused"
    );
    reply(status, reason)
}

fn map_shard_read_error(error: std::io::Error) -> Response<Body> {
    match error.kind() {
        std::io::ErrorKind::NotFound => {
            let mut response = reply(StatusCode::NOT_FOUND, "file not found");
            response.headers_mut().insert(
                rustfs_rio::INTERNODE_DISK_ERROR_HEADER,
                HeaderValue::from_static(rustfs_rio::INTERNODE_FILE_NOT_FOUND),
            );
            response
        }
        std::io::ErrorKind::InvalidInput => refuse(StatusCode::BAD_REQUEST, "bad_path", error),
        std::io::ErrorKind::PermissionDenied => refuse(StatusCode::FORBIDDEN, "path_outside_volume", error),
        _ => refuse(StatusCode::INTERNAL_SERVER_ERROR, "read_failed", error),
    }
}

/// Lowercase hex SHA-256 of `bytes`.
pub(crate) fn sha256_hex(bytes: &[u8]) -> String {
    hex_simd::encode_to_string(Sha256::digest(bytes), hex_simd::AsciiCase::Lower)
}

fn decode_sha256_hex(hex: &str) -> Option<[u8; 32]> {
    let bytes = hex_simd::decode_to_vec(hex.trim().as_bytes()).ok()?;
    <[u8; 32]>::try_from(bytes).ok()
}

#[derive(Debug)]
struct MetadataRefusal {
    status: StatusCode,
    reason: &'static str,
    detail: String,
}

impl MetadataRefusal {
    fn into_response(self) -> Response<Body> {
        refuse(self.status, self.reason, self.detail)
    }
}

/// Validates that the request carries `x-rustfs-nixl-metadata` and that its raw
/// bytes hash to the signed `nixl_md` query digest.
fn extract_verified_metadata<'a>(
    headers: &'a http::HeaderMap,
    agent: &str,
    expected_md_hex: &str,
) -> Result<(&'a str, [u8; 32]), MetadataRefusal> {
    let expected_digest = decode_sha256_hex(expected_md_hex).ok_or_else(|| MetadataRefusal {
        status: StatusCode::BAD_REQUEST,
        reason: "bad_metadata_digest",
        detail: agent.to_owned(),
    })?;
    let encoded = match headers.get(NIXL_METADATA_HEADER).map(HeaderValue::to_str) {
        Some(Ok(value)) if !value.trim().is_empty() => value,
        Some(Ok(_)) | None => {
            return Err(MetadataRefusal {
                status: StatusCode::BAD_REQUEST,
                reason: "missing_metadata_header",
                detail: agent.to_owned(),
            });
        }
        Some(Err(_)) => {
            return Err(MetadataRefusal {
                status: StatusCode::BAD_REQUEST,
                reason: "bad_metadata_header",
                detail: "not ascii".to_owned(),
            });
        }
    };
    let raw = base64_simd::STANDARD
        .decode_to_vec(encoded.trim())
        .map_err(|error| MetadataRefusal {
            status: StatusCode::BAD_REQUEST,
            reason: "bad_metadata_encoding",
            detail: error.to_string(),
        })?;
    let actual_digest: [u8; 32] = Sha256::digest(&raw).into();
    if actual_digest != expected_digest {
        return Err(MetadataRefusal {
            status: StatusCode::FORBIDDEN,
            reason: "metadata_digest_mismatch",
            detail: agent.to_owned(),
        });
    }
    Ok((encoded, expected_digest))
}

fn validate_segment_offset(append: bool, nixl_offset: Option<u64>) -> Result<(), u64> {
    if let Some(offset) = nixl_offset
        && ((!append && offset != 0) || (append && offset == 0))
    {
        return Err(offset);
    }
    Ok(())
}

fn validate_final_write_size(
    append: bool,
    last: bool,
    declared_size: i64,
    nixl_offset: Option<u64>,
    written: u64,
) -> Result<(), String> {
    let Ok(expected) = u64::try_from(declared_size) else {
        return Ok(());
    };
    let total_written = match nixl_offset {
        Some(offset) => offset
            .checked_add(written)
            .ok_or_else(|| format!("write offset {offset} + {written} overflowed"))?,
        None if !append => written,
        None => return Ok(()),
    };
    if last && total_written != expected {
        return Err(format!("expected {expected} bytes, received {total_written}"));
    }
    if !last && total_written > expected {
        return Err(format!("segment end {total_written} exceeds declared {expected} bytes"));
    }
    Ok(())
}

pub(crate) fn handle_read_file_nixl(req: Request<Incoming>) -> BoxFuture<'static, Response<Body>> {
    Box::pin(async move {
        let query: NixlReadQuery = match serde_urlencoded::from_str(req.uri().query().unwrap_or_default()) {
            Ok(query) => query,
            Err(error) => return refuse(StatusCode::BAD_REQUEST, "bad_query", error),
        };
        let Some(server) = nixl_server() else {
            return reply(StatusCode::SERVICE_UNAVAILABLE, "nixl transport is not running on this node");
        };

        // The metadata travels unsigned in a header; require it and bind it to the
        // signed digest so neither a replayed request nor a stripped header can
        // redirect the transfer to another endpoint or an S3 client registration.
        let (metadata, expected_digest) = match extract_verified_metadata(req.headers(), &query.nixl_agent, &query.nixl_md) {
            Ok(verified) => verified,
            Err(refusal) => return refusal.into_response(),
        };
        let token = match RdmaToken::for_internode(&query.nixl_agent, metadata, expected_digest, &query.nixl_buffer) {
            Ok(token) => token,
            Err(error) => return refuse(StatusCode::BAD_REQUEST, "bad_nixl_token", error),
        };
        if query.length == 0 || query.length as u64 > token.buffer_len || query.length > server.chunk_bytes() {
            return refuse(StatusCode::BAD_REQUEST, "bad_length", query.length);
        }

        let disk = match find_local_disk_by_ref_for_rpc(&query.disk).await {
            Ok(Some(disk)) => disk,
            Ok(None) => return refuse(StatusCode::BAD_REQUEST, "disk_not_found", &query.disk),
            Err(_) => return reply(StatusCode::SERVICE_UNAVAILABLE, "background storage admission deferred"),
        };
        let Disk::Local(local) = disk.as_ref() else {
            return refuse(StatusCode::BAD_REQUEST, "disk_not_local", &query.disk);
        };
        let local = local.get_disk();
        if let Err(error) = local.validate_shard_for_read(&query.volume, &query.path) {
            return refuse(StatusCode::BAD_REQUEST, "bad_path", error);
        }

        let chunk = match server.reserve(STAGING_WAIT).await {
            Ok(chunk) => chunk,
            Err(error) => return refuse(StatusCode::SERVICE_UNAVAILABLE, "staging_exhausted", error),
        };
        let (offset, length) = (query.offset, query.length);
        let path = query.path.clone();
        let read = tokio::task::spawn_blocking(move || -> std::io::Result<rustfs_nixl::StagingChunk> {
            use std::os::unix::fs::FileExt;
            let mut chunk = chunk;
            let file = local.open_shard_for_read(&query.volume, &path)?;
            let spare = chunk.spare_mut().map_err(std::io::Error::other)?;
            let dst = &mut spare[..length];
            let mut filled = 0;
            while filled < dst.len() {
                let n = file.read_at(&mut dst[filled..], offset + filled as u64)?;
                if n == 0 {
                    break;
                }
                filled += n;
            }
            chunk.advance(filled).map_err(std::io::Error::other)?;
            Ok(chunk)
        })
        .await;
        let chunk = match read {
            Ok(Ok(chunk)) => chunk,
            Ok(Err(error)) => return map_shard_read_error(error),
            Err(error) => return refuse(StatusCode::INTERNAL_SERVER_ERROR, "read_task_failed", error),
        };

        let landed = chunk.len();
        if landed > 0
            && let Err(error) = server.write_to_client_owned(&query.path, &token, 0, chunk).await
        {
            return refuse(StatusCode::BAD_GATEWAY, "nixl_write_failed", error);
        }
        let mut response = reply(StatusCode::OK, "");
        response
            .headers_mut()
            .insert(NIXL_BYTES_HEADER, HeaderValue::from(landed as u64));
        response
    })
}

#[derive(Debug, serde::Deserialize)]
struct NixlWriteQuery {
    disk: String,
    volume: String,
    path: String,
    append: bool,
    size: i64,
    last: bool,
    #[serde(default)]
    nixl_offset: Option<u64>,
    nixl_nonce: uuid::Uuid,
    nixl_agent: String,
    nixl_buffers: String,
    nixl_md: String,
}

/// A segment of a shard write: pull every named buffer from the writer's
/// agent (NIXL READ) and write it at the end of the file through the same
/// disk writer the TCP path uses. The nonce is recorded so a replayed request
/// is refused; the signature covers the buffers and the metadata digest.
pub(crate) fn handle_write_file_nixl(req: Request<Incoming>) -> BoxFuture<'static, Response<Body>> {
    Box::pin(async move {
        let query: NixlWriteQuery = match serde_urlencoded::from_str(req.uri().query().unwrap_or_default()) {
            Ok(query) => query,
            Err(error) => return refuse(StatusCode::BAD_REQUEST, "bad_query", error),
        };
        if let Err(offset) = validate_segment_offset(query.append, query.nixl_offset) {
            return refuse(StatusCode::BAD_REQUEST, "bad_offset", offset);
        }
        if let Err(error) = check_and_record_signed_rpc_nonce(
            req.headers(),
            query.nixl_nonce,
            WRITE_FILE_NIXL_PATH,
            INTERNODE_OPERATION_PUT_FILE_STREAM,
            INTERNODE_TRANSPORT_BACKEND_RDMA,
        ) {
            return refuse(StatusCode::FORBIDDEN, "nonce_rejected", error);
        }
        let Some(server) = nixl_server() else {
            return reply(StatusCode::SERVICE_UNAVAILABLE, "nixl transport is not running on this node");
        };
        let (metadata, expected_digest) = match extract_verified_metadata(req.headers(), &query.nixl_agent, &query.nixl_md) {
            Ok(verified) => verified,
            Err(refusal) => return refusal.into_response(),
        };
        let mut tokens = Vec::new();
        for descriptor in query.nixl_buffers.split(',').filter(|descriptor| !descriptor.is_empty()) {
            match RdmaToken::for_internode(&query.nixl_agent, metadata, expected_digest, descriptor) {
                Ok(token) if token.buffer_len as usize <= server.chunk_bytes() => tokens.push(token),
                Ok(token) => return refuse(StatusCode::BAD_REQUEST, "buffer_too_large", token.buffer_len),
                Err(error) => return refuse(StatusCode::BAD_REQUEST, "bad_nixl_token", error),
            }
        }

        let disk = match find_local_disk_by_ref_for_rpc(&query.disk).await {
            Ok(Some(disk)) => disk,
            Ok(None) => return refuse(StatusCode::BAD_REQUEST, "disk_not_found", &query.disk),
            Err(_) => return reply(StatusCode::SERVICE_UNAVAILABLE, "background storage admission deferred"),
        };
        let opened = if query.append {
            disk.append_file(&query.volume, &query.path).await
        } else {
            disk.create_file("", &query.volume, &query.path, query.size).await
        };
        let mut file = match opened {
            Ok(file) => file,
            Err(error) => return refuse(StatusCode::INTERNAL_SERVER_ERROR, "open_failed", error),
        };

        let mut written: u64 = 0;
        for token in &tokens {
            let len = token.buffer_len as usize;
            let chunk = match server.reserve(STAGING_WAIT).await {
                Ok(chunk) => chunk,
                Err(error) => return refuse(StatusCode::SERVICE_UNAVAILABLE, "staging_exhausted", error),
            };
            let read_started = rustfs_io_metrics::put_stage_timer();
            let chunk = match server.read_from_client_owned(&query.path, token, 0, len, chunk).await {
                Ok(chunk) => chunk,
                Err(error) => return refuse(StatusCode::BAD_GATEWAY, "nixl_read_failed", error),
            };
            rustfs_io_metrics::record_put_object_stage_duration_from("nixl_write_file_read", read_started);
            let staged = match chunk.staged() {
                Ok(staged) => staged,
                Err(error) => return refuse(StatusCode::INTERNAL_SERVER_ERROR, "staging_view_failed", error),
            };
            let write_started = rustfs_io_metrics::put_stage_timer();
            if let Err(error) = file.write_all(staged).await {
                return refuse(StatusCode::INTERNAL_SERVER_ERROR, "write_failed", error);
            }
            rustfs_io_metrics::record_put_object_stage_duration_from("nixl_write_file_write", write_started);
            written += len as u64;
        }
        if let Err(detail) = validate_final_write_size(query.append, query.last, query.size, query.nixl_offset, written) {
            return refuse(StatusCode::INTERNAL_SERVER_ERROR, "size_mismatch", detail);
        }
        let finish_started = rustfs_io_metrics::put_stage_timer();
        if let Err(error) = finish_segment_file(&mut file).await {
            return refuse(StatusCode::INTERNAL_SERVER_ERROR, "finish_failed", error);
        }
        rustfs_io_metrics::record_put_object_stage_duration_from("nixl_write_file_finish", finish_started);
        let mut response = reply(StatusCode::OK, "");
        response.headers_mut().insert(NIXL_BYTES_HEADER, HeaderValue::from(written));
        response
    })
}

#[cfg(test)]
mod tests {
    use super::{
        NIXL_METADATA_HEADER, extract_verified_metadata, finish_segment_file, map_shard_read_error, sha256_hex,
        validate_final_write_size, validate_segment_offset,
    };
    use http::{HeaderMap, HeaderValue, StatusCode};
    use std::pin::Pin;
    use std::task::{Context, Poll};
    use tokio::io::{AsyncWrite, AsyncWriteExt};

    /// Writes whole 4 KiB blocks as they fill and the remainder only on
    /// shutdown, like the direct-I/O disk writer.
    #[derive(Default)]
    struct TailOnShutdown {
        written: Vec<u8>,
        staged: Vec<u8>,
    }

    impl AsyncWrite for TailOnShutdown {
        fn poll_write(mut self: Pin<&mut Self>, _cx: &mut Context<'_>, buf: &[u8]) -> Poll<std::io::Result<usize>> {
            self.staged.extend_from_slice(buf);
            let whole = self.staged.len() / 4096 * 4096;
            let block: Vec<u8> = self.staged.drain(..whole).collect();
            self.written.extend_from_slice(&block);
            Poll::Ready(Ok(buf.len()))
        }

        fn poll_flush(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<std::io::Result<()>> {
            Poll::Ready(Ok(()))
        }

        fn poll_shutdown(mut self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<std::io::Result<()>> {
            let tail = std::mem::take(&mut self.staged);
            self.written.extend_from_slice(&tail);
            Poll::Ready(Ok(()))
        }
    }

    #[tokio::test]
    async fn finishing_a_segment_writes_the_sub_alignment_tail() {
        let data: Vec<u8> = (0..10_000u32).map(|i| i as u8).collect();
        let mut file = TailOnShutdown::default();
        file.write_all(&data).await.expect("write");
        file.flush().await.expect("flush");
        assert_eq!(file.written.len(), 8192, "a flush leaves the tail staged");

        finish_segment_file(&mut file).await.expect("finish");
        assert_eq!(file.written, data, "finishing the segment must write every byte");
    }

    #[test]
    fn metadata_verification_rejects_stripped_or_mismatched_headers() {
        let raw = b"rustfs-peer-2:mlx5_0";
        let encoded = base64_simd::STANDARD.encode_to_string(raw);
        let valid_md = sha256_hex(raw);
        let other_md = sha256_hex(b"rustfs-peer-2:attacker");

        let empty_headers = HeaderMap::new();
        let stripped = extract_verified_metadata(&empty_headers, "rustfs-peer-2", &valid_md)
            .expect_err("stripped metadata header must be rejected");
        assert_eq!(stripped.status, StatusCode::BAD_REQUEST);
        assert_eq!(stripped.reason, "missing_metadata_header");

        let mut headers = HeaderMap::new();
        headers.insert(NIXL_METADATA_HEADER, HeaderValue::from_str(&encoded).expect("header"));
        let bad_hex =
            extract_verified_metadata(&headers, "rustfs-peer-2", "not-sha256").expect_err("malformed digest must be rejected");
        assert_eq!(bad_hex.status, StatusCode::BAD_REQUEST);
        assert_eq!(bad_hex.reason, "bad_metadata_digest");

        let mismatch =
            extract_verified_metadata(&headers, "rustfs-peer-2", &other_md).expect_err("digest mismatch must be forbidden");
        assert_eq!(mismatch.status, StatusCode::FORBIDDEN);
        assert_eq!(mismatch.reason, "metadata_digest_mismatch");

        let (verified_header, digest) =
            extract_verified_metadata(&headers, "rustfs-peer-2", &valid_md).expect("matching metadata");
        assert_eq!(verified_header, encoded);
        assert_eq!(hex_simd::encode_to_string(digest, hex_simd::AsciiCase::Lower), valid_md);
    }

    #[test]
    fn shard_read_errors_map_to_http_responses() {
        let missing = map_shard_read_error(std::io::Error::new(std::io::ErrorKind::NotFound, "missing"));
        assert_eq!(missing.status(), StatusCode::NOT_FOUND);
        assert_eq!(
            missing
                .headers()
                .get(rustfs_rio::INTERNODE_DISK_ERROR_HEADER)
                .and_then(|value| value.to_str().ok()),
            Some(rustfs_rio::INTERNODE_FILE_NOT_FOUND)
        );
        let invalid = map_shard_read_error(std::io::Error::new(std::io::ErrorKind::InvalidInput, "noncanonical"));
        assert_eq!(invalid.status(), StatusCode::BAD_REQUEST);
        let denied = map_shard_read_error(std::io::Error::new(std::io::ErrorKind::PermissionDenied, "escape"));
        assert_eq!(denied.status(), StatusCode::FORBIDDEN);
        let other = map_shard_read_error(std::io::Error::other("io"));
        assert_eq!(other.status(), StatusCode::INTERNAL_SERVER_ERROR);
    }

    #[test]
    fn write_segment_bounds_verify_multi_segment_and_zero_byte_sizes() {
        assert!(validate_segment_offset(false, Some(0)).is_ok());
        assert!(validate_segment_offset(false, Some(8)).is_err());
        assert!(validate_segment_offset(true, Some(0)).is_err());
        assert!(validate_segment_offset(true, Some(32)).is_ok());

        // Multi-segment shard write: 32 bytes in segment 0, 8 bytes in final segment 1.
        assert!(validate_final_write_size(false, false, 40, Some(0), 32).is_ok());
        assert!(validate_final_write_size(true, true, 40, Some(32), 8).is_ok());
        assert!(validate_final_write_size(true, true, 40, Some(32), 4).is_err());
        assert!(validate_final_write_size(false, false, 40, Some(0), 48).is_err());

        // Zero-byte create must reject unexpected payload bytes.
        assert!(validate_final_write_size(false, true, 0, Some(0), 0).is_ok());
        assert!(validate_final_write_size(false, true, 0, Some(0), 4).is_err());
        assert!(validate_final_write_size(false, true, 0, None, 4).is_err());

        // Legacy rolling-upgrade peer without nixl_offset still passes append segments.
        assert!(validate_final_write_size(true, true, 40, None, 8).is_ok());
    }
}
