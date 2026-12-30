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
#![allow(unused_imports)]
#![allow(unused_variables)]
#![allow(unused_mut)]
#![allow(unused_assignments)]
#![allow(unused_must_use)]
#![allow(clippy::all)]

use crate::constants::{X_AMZ_BYPASS_GOVERNANCE_RETENTION, X_AMZ_DELETE_MARKER, X_AMZ_VERSION_ID};
use crate::remote_error_code::RemoteErrorCode;
use http::header::IF_MATCH;
use http::{HeaderMap, HeaderValue, Method, StatusCode};
use hyper::body::Body;
use hyper::body::Bytes;
use rustfs_gateway_types::dto::ReplicationStatus;
use rustfs_utils::HashAlgorithm;
use serde::Deserialize;
use std::fmt::Display;
use std::{
    collections::{HashMap, HashSet},
    sync::Arc,
};
use time::OffsetDateTime;
use tokio::sync::mpsc::{self, Receiver, Sender};
use tracing::Instrument;

use crate::transition_api::ObjectInfo;
use crate::utils::base64_encode;
use crate::{
    api_error_response::{ErrorResponse, http_resp_to_error_response, to_error_response},
    api_s3_datatypes::{DeleteMultiObjects, DeleteObject},
    transition_api::{ReaderImpl, RequestMetadata, TransitionClient},
};
use rustfs_utils::hash::EMPTY_STRING_SHA256_HASH;

pub struct RemoveBucketOptions {
    _forced_delete: bool,
}

const DELETE_RESPONSE_PREVIEW_LEN: usize = 1024;

#[derive(Debug)]
pub struct AdvancedRemoveOptions {
    pub replication_delete_marker: bool,
    pub replication_status: ReplicationStatus,
    pub replication_mtime: Option<OffsetDateTime>,
    pub replication_request: bool,
    pub replication_validity_check: bool,
}

impl Default for AdvancedRemoveOptions {
    fn default() -> Self {
        Self {
            replication_delete_marker: false,
            replication_status: ReplicationStatus::PENDING,
            replication_mtime: None,
            replication_request: false,
            replication_validity_check: false,
        }
    }
}

#[derive(Debug, Default)]
pub struct RemoveObjectOptions {
    pub force_delete: bool,
    pub governance_bypass: bool,
    pub version_id: String,
    pub internal: AdvancedRemoveOptions,
}

fn delete_if_match_header(etag: &str) -> Result<HeaderValue, std::io::Error> {
    if etag.is_empty()
        || etag.starts_with("W/")
        || etag.starts_with("w/")
        || etag
            .bytes()
            .any(|byte| !byte.is_ascii_graphic() || matches!(byte, b'"' | b'*' | b',' | b'\\'))
    {
        return Err(std::io::Error::new(
            std::io::ErrorKind::InvalidInput,
            "conditional delete requires one unquoted strong ETag",
        ));
    }
    HeaderValue::from_str(&format!("\"{etag}\"")).map_err(|err| std::io::Error::new(std::io::ErrorKind::InvalidInput, err))
}

impl<C: crate::transition_api::TransitionConnector> TransitionClient<C> {
    pub async fn remove_bucket_with_options(&self, bucket_name: &str, opts: &RemoveBucketOptions) -> Result<(), std::io::Error> {
        let headers = HeaderMap::new();

        let resp = self
            .execute_method(
                Method::DELETE,
                &mut RequestMetadata {
                    bucket_name: bucket_name.to_string(),
                    content_sha256_hex: EMPTY_STRING_SHA256_HASH.to_string(),
                    custom_header: headers,
                    object_name: "".to_string(),
                    query_values: Default::default(),
                    content_body: ReaderImpl::Body(Bytes::new()),
                    content_length: 0,
                    content_md5_base64: "".to_string(),
                    stream_sha256: false,
                    trailer: HeaderMap::new(),
                    pre_sign_url: Default::default(),
                    extra_pre_sign_header: Default::default(),
                    bucket_location: Default::default(),
                    expires: Default::default(),
                },
            )
            .await?;

        {
            if let Ok(mut bucket_loc_cache) = self.bucket_loc_cache.lock() {
                bucket_loc_cache.delete(bucket_name);
            }
        }
        Ok(())
    }

    pub async fn remove_bucket(&self, bucket_name: &str) -> Result<(), std::io::Error> {
        let resp = self
            .execute_method(
                http::Method::DELETE,
                &mut RequestMetadata {
                    bucket_name: bucket_name.to_string(),
                    content_sha256_hex: EMPTY_STRING_SHA256_HASH.to_string(),
                    custom_header: Default::default(),
                    object_name: "".to_string(),
                    query_values: Default::default(),
                    content_body: ReaderImpl::Body(Bytes::new()),
                    content_length: 0,
                    content_md5_base64: "".to_string(),
                    stream_sha256: false,
                    trailer: HeaderMap::new(),
                    pre_sign_url: Default::default(),
                    extra_pre_sign_header: Default::default(),
                    bucket_location: Default::default(),
                    expires: Default::default(),
                },
            )
            .await?;

        {
            if let Ok(mut bucket_loc_cache) = self.bucket_loc_cache.lock() {
                bucket_loc_cache.delete(bucket_name);
            }
        }

        Ok(())
    }

    pub async fn remove_object(&self, bucket_name: &str, object_name: &str, opts: RemoveObjectOptions) -> Option<std::io::Error> {
        self.remove_object_inner(bucket_name, object_name, opts).await.err()
    }

    pub async fn remove_object_inner(
        &self,
        bucket_name: &str,
        object_name: &str,
        opts: RemoveObjectOptions,
    ) -> Result<RemoveObjectResult, std::io::Error> {
        self.remove_object_with_condition(bucket_name, object_name, opts, None).await
    }

    /// Delete under a single strong `If-Match` condition. An empty version selects the current object.
    /// The client does not retry the DELETE. Cancellation or a lost response can leave its outcome unknown.
    ///
    /// # Errors
    /// Returns `InvalidInput` for an empty target or an invalid unquoted ETag. Remote errors,
    /// including a failed precondition, are propagated without an unconditional fallback.
    pub async fn remove_object_if_match(
        &self,
        bucket_name: &str,
        object_name: &str,
        version_id: &str,
        etag: &str,
    ) -> Result<RemoveObjectResult, std::io::Error> {
        if bucket_name.is_empty() || object_name.is_empty() {
            return Err(std::io::Error::new(
                std::io::ErrorKind::InvalidInput,
                "conditional delete requires a bucket and object name",
            ));
        }
        let condition = delete_if_match_header(etag)?;
        if !version_id.is_empty() {
            crate::provider_versions::validate_remote_version_id(version_id)?;
        }
        let opts = RemoveObjectOptions {
            version_id: version_id.to_owned(),
            ..Default::default()
        };
        self.remove_object_with_condition(bucket_name, object_name, opts, Some(condition))
            .await
    }

    async fn remove_object_with_condition(
        &self,
        bucket_name: &str,
        object_name: &str,
        opts: RemoveObjectOptions,
        if_match: Option<HeaderValue>,
    ) -> Result<RemoveObjectResult, std::io::Error> {
        let mut url_values = HashMap::new();

        if opts.version_id != "" {
            url_values.insert("versionId".to_string(), opts.version_id.clone());
        }

        let mut headers = HeaderMap::new();

        if let Some(etag) = if_match {
            headers.insert(IF_MATCH, etag);
        }
        if opts.governance_bypass {
            headers.insert(X_AMZ_BYPASS_GOVERNANCE_RETENTION, HeaderValue::from_static("true")); //amzBypassGovernance
        }

        let resp = self
            .execute_method(
                http::Method::DELETE,
                &mut RequestMetadata {
                    bucket_name: bucket_name.to_string(),
                    object_name: object_name.to_string(),
                    content_sha256_hex: EMPTY_STRING_SHA256_HASH.to_string(),
                    query_values: url_values,
                    custom_header: headers,
                    content_body: ReaderImpl::Body(Bytes::new()),
                    content_length: 0,
                    content_md5_base64: "".to_string(),
                    stream_sha256: false,
                    trailer: HeaderMap::new(),
                    pre_sign_url: Default::default(),
                    extra_pre_sign_header: Default::default(),
                    bucket_location: Default::default(),
                    expires: Default::default(),
                },
            )
            .await?;

        Ok(RemoveObjectResult {
            object_name: object_name.to_string(),
            object_version_id: opts.version_id,
            delete_marker: resp.headers().get(X_AMZ_DELETE_MARKER).map_or(false, |v| v == "true"),
            delete_marker_version_id: self.legacy_remote_version_id(resp.headers())?,
            ..Default::default()
        })
    }

    pub async fn remove_objects_with_result(
        self: Arc<Self>,
        bucket_name: &str,
        objects_rx: Receiver<ObjectInfo>,
        opts: RemoveObjectsOptions,
    ) -> Receiver<RemoveObjectResult> {
        let (result_tx, result_rx) = mpsc::channel(1);

        let self_clone = Arc::clone(&self);
        let bucket_name_owned = bucket_name.to_string();

        tokio::spawn(
            async move {
                self_clone
                    .remove_objects_inner(&bucket_name_owned, objects_rx, &result_tx, opts)
                    .await;
            }
            .instrument(tracing::Span::current()),
        );
        result_rx
    }

    pub async fn remove_objects(
        self: Arc<Self>,
        bucket_name: &str,
        objects_rx: Receiver<ObjectInfo>,
        opts: RemoveObjectsOptions,
    ) -> Receiver<RemoveObjectError> {
        let (error_tx, error_rx) = mpsc::channel(1);

        let self_clone = Arc::clone(&self);
        let bucket_name_owned = bucket_name.to_string();

        let (result_tx, mut result_rx) = mpsc::channel(1);
        tokio::spawn(
            async move {
                self_clone
                    .remove_objects_inner(&bucket_name_owned, objects_rx, &result_tx, opts)
                    .await;
            }
            .instrument(tracing::Span::current()),
        );
        tokio::spawn(
            async move {
                while let Some(res) = result_rx.recv().await {
                    if res.err.is_none() {
                        continue;
                    }
                    error_tx
                        .send(RemoveObjectError {
                            object_name: res.object_name,
                            version_id: res.object_version_id,
                            err: res.err,
                            ..Default::default()
                        })
                        .await;
                }
            }
            .instrument(tracing::Span::current()),
        );

        error_rx
    }

    pub async fn remove_objects_inner(
        &self,
        bucket_name: &str,
        mut objects_rx: Receiver<ObjectInfo>,
        result_tx: &Sender<RemoveObjectResult>,
        opts: RemoveObjectsOptions,
    ) -> Result<(), std::io::Error> {
        let max_entries = 1000;
        let mut finish = false;
        let mut url_values = HashMap::new();
        url_values.insert("delete".to_string(), "".to_string());

        loop {
            if finish {
                break;
            }
            let mut count = 0;
            let mut batch = Vec::<ObjectInfo>::new();

            while let Some(object) = objects_rx.recv().await {
                if has_invalid_xml_char(&object.name) {
                    let remove_result = self
                        .remove_object_inner(
                            bucket_name,
                            &object.name,
                            RemoveObjectOptions {
                                version_id: object.version_id.map(|id| id.to_string()).unwrap_or_default(),
                                governance_bypass: opts.governance_bypass,
                                ..Default::default()
                            },
                        )
                        .await?;
                    let remove_result_clone = remove_result.clone();
                    if let Some(err) = &remove_result.err {
                        match to_error_response(err).code {
                            RemoteErrorCode::INVALID_ARGUMENT | RemoteErrorCode::NO_SUCH_VERSION => {
                                continue;
                            }
                            _ => (),
                        }
                        result_tx.send(remove_result_clone.clone()).await;
                    }

                    result_tx.send(remove_result_clone).await;
                    continue;
                }

                batch.push(object);
                count += 1;
                if count >= max_entries {
                    break;
                }
            }
            if count == 0 {
                break;
            }
            if count < max_entries {
                finish = true;
            }

            let mut headers = HeaderMap::new();
            if opts.governance_bypass {
                headers.insert(X_AMZ_BYPASS_GOVERNANCE_RETENTION, HeaderValue::from_static("true"));
            }

            let remove_bytes = generate_remove_multi_objects_request(&batch);
            let resp = self
                .execute_method(
                    http::Method::POST,
                    &mut RequestMetadata {
                        bucket_name: bucket_name.to_string(),
                        query_values: url_values.clone(),
                        content_body: ReaderImpl::Body(Bytes::from(remove_bytes.clone())),
                        content_length: remove_bytes.len() as i64,
                        content_md5_base64: base64_encode(&HashAlgorithm::Md5.hash_encode(&remove_bytes).as_ref()),
                        content_sha256_hex: rustfs_utils::hex(HashAlgorithm::SHA256.hash_encode(&remove_bytes)),
                        custom_header: headers,
                        object_name: "".to_string(),
                        stream_sha256: false,
                        trailer: HeaderMap::new(),
                        pre_sign_url: Default::default(),
                        extra_pre_sign_header: Default::default(),
                        bucket_location: Default::default(),
                        expires: Default::default(),
                    },
                )
                .await?;

            let body_vec = self
                .collect_response_body(resp.into_body(), rustfs_config::MAX_S3_CLIENT_RESPONSE_SIZE)
                .await?;
            process_remove_multi_objects_response(
                ReaderImpl::Body(Bytes::from(body_vec)),
                bucket_name,
                &batch,
                result_tx.clone(),
            )
            .await;
        }
        Ok(())
    }

    pub async fn remove_incomplete_upload(&self, bucket_name: &str, object_name: &str) -> Result<(), std::io::Error> {
        let upload_ids = self.find_upload_ids(bucket_name, object_name)?;
        for upload_id in upload_ids {
            self.abort_multipart_upload(bucket_name, object_name, &upload_id).await?;
        }

        Ok(())
    }

    pub async fn abort_multipart_upload(
        &self,
        bucket_name: &str,
        object_name: &str,
        upload_id: &str,
    ) -> Result<(), std::io::Error> {
        let mut url_values = HashMap::new();
        url_values.insert("uploadId".to_string(), upload_id.to_string());

        let resp = self
            .execute_method(
                http::Method::DELETE,
                &mut RequestMetadata {
                    bucket_name: bucket_name.to_string(),
                    object_name: object_name.to_string(),
                    query_values: url_values,
                    content_sha256_hex: EMPTY_STRING_SHA256_HASH.to_string(),
                    custom_header: HeaderMap::new(),
                    content_body: ReaderImpl::Body(Bytes::new()),
                    content_length: 0,
                    content_md5_base64: "".to_string(),
                    stream_sha256: false,
                    trailer: HeaderMap::new(),
                    pre_sign_url: Default::default(),
                    extra_pre_sign_header: Default::default(),
                    bucket_location: Default::default(),
                    expires: Default::default(),
                },
            )
            .await?;

        let resp_status = resp.status();
        let h = resp.headers().clone();

        //if resp.is_some() {
        if resp.status() != StatusCode::NO_CONTENT {
            let error_response: ErrorResponse;
            match resp.status() {
                StatusCode::NOT_FOUND => {
                    error_response = ErrorResponse {
                        code: RemoteErrorCode::NO_SUCH_UPLOAD,
                        message: "The specified multipart upload does not exist.".to_string(),
                        bucket_name: bucket_name.to_string(),
                        key: object_name.to_string(),
                        request_id: resp
                            .headers()
                            .get("x-amz-request-id")
                            .and_then(|v| v.to_str().ok())
                            .unwrap_or_default()
                            .to_string(),
                        host_id: resp
                            .headers()
                            .get("x-amz-id-2")
                            .and_then(|v| v.to_str().ok())
                            .unwrap_or_default()
                            .to_string(),
                        region: resp
                            .headers()
                            .get("x-amz-bucket-region")
                            .and_then(|v| v.to_str().ok())
                            .unwrap_or_default()
                            .to_string(),
                        ..Default::default()
                    };
                }
                _ => {
                    return Err(std::io::Error::other(http_resp_to_error_response(
                        resp_status,
                        &h,
                        vec![],
                        bucket_name,
                        object_name,
                    )));
                }
            }
            return Err(std::io::Error::other(error_response));
        }
        //}
        Ok(())
    }
}

#[derive(Debug, Default)]
pub struct RemoveObjectError {
    #[allow(dead_code, reason = "written but never read back (backlog#1823)")]
    object_name: String,
    #[allow(dead_code, reason = "written but never read back (backlog#1823)")]
    version_id: String,
    err: Option<std::io::Error>,
}

impl Display for RemoveObjectError {
    fn fmt(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result {
        if let Some(err) = &self.err {
            write!(f, "{}", err.to_string())
        } else {
            write!(f, "unexpected remove object error result")
        }
    }
}

#[derive(Debug, Default)]
pub struct RemoveObjectResult {
    pub object_name: String,
    pub object_version_id: String,
    pub delete_marker: bool,
    pub delete_marker_version_id: String,
    pub err: Option<std::io::Error>,
}

impl Clone for RemoveObjectResult {
    fn clone(&self) -> Self {
        Self {
            object_name: self.object_name.clone(),
            object_version_id: self.object_version_id.clone(),
            delete_marker: self.delete_marker,
            delete_marker_version_id: self.delete_marker_version_id.clone(),
            err: None, //err
        }
    }
}

pub struct RemoveObjectsOptions {
    pub governance_bypass: bool,
}

pub fn generate_remove_multi_objects_request(objects: &[ObjectInfo]) -> Vec<u8> {
    let escape_xml = |value: &str| -> String {
        value
            .replace('&', "&amp;")
            .replace('<', "&lt;")
            .replace('>', "&gt;")
            .replace('\"', "&quot;")
            .replace('\'', "&apos;")
    };

    let request: DeleteMultiObjects = DeleteMultiObjects {
        quiet: false,
        objects: objects
            .iter()
            .map(|object| DeleteObject {
                key: object.name.clone(),
                version_id: object.version_id.map(|v| v.to_string()).unwrap_or_default(),
            })
            .collect(),
    };

    match request.marshal_msg() {
        Ok(body) => body.into_bytes(),
        Err(_) => {
            let mut body = String::new();
            body.push_str("<Delete><Quiet>false</Quiet>");
            for object in objects {
                body.push_str("<Object>");
                body.push_str("<Key>");
                body.push_str(&escape_xml(&object.name));
                body.push_str("</Key>");
                if object.version_id.is_some() {
                    body.push_str("<VersionId>");
                    body.push_str(&escape_xml(&object.version_id.as_ref().map(|v| v.to_string()).unwrap_or_default()));
                    body.push_str("</VersionId>");
                }
                body.push_str("</Object>");
            }
            body.push_str("</Delete>");
            body.into_bytes()
        }
    }
}

pub async fn process_remove_multi_objects_response(
    body: ReaderImpl,
    bucket_name: &str,
    objects: &[ObjectInfo],
    result_tx: Sender<RemoveObjectResult>,
) {
    let mut body_vec = Vec::new();
    match body {
        ReaderImpl::Body(content_body) => {
            body_vec = content_body.to_vec();
        }
        ReaderImpl::ObjectBody(mut object_body) => match object_body.read_all().await {
            Ok(content) => {
                body_vec = content;
            }
            Err(err) => {
                for object in objects {
                    let version_id = object.version_id.as_ref().map(|v| v.to_string()).unwrap_or_default();
                    let _ = result_tx
                        .send(RemoveObjectResult {
                            object_name: object.name.clone(),
                            object_version_id: version_id,
                            err: Some(std::io::Error::other(ErrorResponse {
                                code: RemoteErrorCode::custom("ReadDeleteResponseFailed"),
                                message: format!("read multi remove response failed: {err}"),
                                bucket_name: bucket_name.to_string(),
                                key: object.name.clone(),
                                resource: "".to_string(),
                                request_id: "".to_string(),
                                host_id: "".to_string(),
                                region: "".to_string(),
                                server: "".to_string(),
                                status_code: StatusCode::OK,
                            })),
                            ..Default::default()
                        })
                        .await;
                }
                return;
            }
        },
    }

    #[derive(Debug, Deserialize)]
    #[serde(rename = "DeleteResult")]
    struct Deleted {
        #[serde(rename = "Deleted", default)]
        deleted: Vec<DeleteResultDeleted>,
        #[serde(rename = "Error", default)]
        error: Vec<DeleteResultError>,
    }

    #[derive(Debug, Deserialize)]
    struct DeleteResultDeleted {
        #[serde(rename = "Key")]
        key: String,
        #[serde(rename = "VersionId", default)]
        version_id: String,
        #[serde(rename = "DeleteMarker")]
        deletemarker: bool,
        #[serde(rename = "DeleteMarkerVersionId", default)]
        deletemarker_version_id: String,
    }

    #[derive(Debug, Deserialize)]
    struct DeleteResultError {
        #[serde(rename = "Key")]
        key: String,
        #[serde(rename = "VersionId", default)]
        version_id: String,
        #[serde(rename = "Code")]
        code: String,
        #[serde(rename = "Message")]
        message: String,
    }

    let mut pending = HashSet::with_capacity(objects.len());
    for object in objects {
        pending.insert((object.name.clone(), object.version_id.as_ref().map(|v| v.to_string()).unwrap_or_default()));
    }

    let body = String::from_utf8_lossy(&body_vec).into_owned();
    let parsed: Deleted = match quick_xml::de::from_str(&body) {
        Ok(parsed) => parsed,
        Err(err) => {
            for object in objects {
                let version_id = object.version_id.as_ref().map(|v| v.to_string()).unwrap_or_default();
                let _ = result_tx
                    .send(RemoveObjectResult {
                        object_name: object.name.clone(),
                        object_version_id: version_id,
                        err: Some(std::io::Error::other(ErrorResponse {
                            code: RemoteErrorCode::custom("UnmarshalDeleteResponseFailed"),
                            message: format!(
                                "unmarshal multi remove response failed: {err}; response_body={}",
                                body.chars().take(DELETE_RESPONSE_PREVIEW_LEN).collect::<String>()
                            ),
                            bucket_name: bucket_name.to_string(),
                            key: object.name.clone(),
                            resource: "".to_string(),
                            request_id: "".to_string(),
                            host_id: "".to_string(),
                            region: "".to_string(),
                            server: "".to_string(),
                            status_code: StatusCode::OK,
                        })),
                        ..Default::default()
                    })
                    .await;
            }
            return;
        }
    };

    for deleted in parsed.deleted {
        if !pending.remove(&(deleted.key.clone(), deleted.version_id.clone())) {
            continue;
        }

        let _ = result_tx
            .send(RemoveObjectResult {
                object_name: deleted.key,
                object_version_id: deleted.version_id,
                delete_marker: deleted.deletemarker,
                delete_marker_version_id: deleted.deletemarker_version_id,
                err: None,
            })
            .await;
    }

    for removed in parsed.error {
        if !pending.remove(&(removed.key.clone(), removed.version_id.clone())) {
            continue;
        }

        let _ = result_tx
            .send(RemoveObjectResult {
                object_name: removed.key.clone(),
                object_version_id: removed.version_id,
                err: Some(std::io::Error::other(ErrorResponse {
                    code: RemoteErrorCode::custom(removed.code),
                    message: removed.message,
                    bucket_name: "".to_string(),
                    key: removed.key,
                    resource: "".to_string(),
                    request_id: "".to_string(),
                    host_id: "".to_string(),
                    region: "".to_string(),
                    server: "".to_string(),
                    status_code: StatusCode::OK,
                })),
                ..Default::default()
            })
            .await;
    }

    for (object_name, object_version_id) in pending {
        let bucket_name = bucket_name.to_string();
        let object_name = object_name;
        let object_version_id = object_version_id;
        let error_message = format!(
            "remove response did not contain an entry for object {} with version {}",
            object_name, object_version_id
        );

        let _ = result_tx
            .send(RemoveObjectResult {
                object_name: object_name.clone(),
                object_version_id: object_version_id.clone(),
                err: Some(std::io::Error::other(ErrorResponse {
                    code: RemoteErrorCode::custom("UnmatchedDeleteResponseEntry"),
                    message: error_message,
                    bucket_name,
                    key: object_name,
                    resource: "".to_string(),
                    request_id: "".to_string(),
                    host_id: "".to_string(),
                    region: "".to_string(),
                    server: "".to_string(),
                    status_code: StatusCode::OK,
                })),
                ..Default::default()
            })
            .await;
    }
}

fn has_invalid_xml_char(str: &str) -> bool {
    false
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        credentials::{Credentials, SignatureType, Static, Value},
        transition_api::{BucketLookupType, Options},
    };
    use tokio::{
        io::{AsyncReadExt, AsyncWriteExt},
        net::TcpListener,
    };

    proptest::proptest! {
        #[test]
        fn conditional_delete_quotes_one_strong_etag(etag in "[A-Za-z0-9_.+-]{1,64}", suffix in "[a-z0-9]{0,16}") {
            let header = delete_if_match_header(&etag).expect("valid unquoted ETag");
            let expected = format!("\"{etag}\"");
            proptest::prop_assert_eq!(header.as_bytes(), expected.as_bytes());
            for invalid in ['*', '"', ',', '\\', ' ', '\t', '\r', '\n', '\0', '\x7f', 'é'] {
                let malformed = format!("{etag}{invalid}{suffix}");
                let error = delete_if_match_header(&malformed).expect_err("unsafe ETag must be rejected");
                proptest::prop_assert_eq!(error.kind(), std::io::ErrorKind::InvalidInput);
            }
        }
    }

    async fn capture_delete_request(status: &str, body: &str) -> Option<(TransitionClient, tokio::task::JoinHandle<String>)> {
        let listener = match TcpListener::bind("127.0.0.1:0").await {
            Ok(listener) => listener,
            Err(err) if err.kind() == std::io::ErrorKind::PermissionDenied => return None,
            Err(err) => panic!("test listener should bind: {err}"),
        };
        let endpoint = listener
            .local_addr()
            .expect("listener local address should be available")
            .to_string();
        let response = format!("HTTP/1.1 {status}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}", body.len());
        let task = tokio::spawn(async move {
            let (mut stream, _) = listener.accept().await.expect("accept delete request");
            let mut request = Vec::new();
            let mut buffer = [0; 1024];
            loop {
                let read = stream.read(&mut buffer).await.expect("read delete request");
                assert_ne!(read, 0, "connection closed before request headers were received");
                request.extend_from_slice(&buffer[..read]);
                if request.windows(4).any(|window| window == b"\r\n\r\n") {
                    break;
                }
            }

            stream.write_all(response.as_bytes()).await.expect("send delete response");
            String::from_utf8(request).expect("request should contain ASCII headers")
        });
        let client = TransitionClient::new(
            &endpoint,
            Options {
                creds: Credentials::new(Static(Value {
                    access_key_id: "access-key".to_string(),
                    secret_access_key: "secret-key".to_string(),
                    signer_type: SignatureType::SignatureV4,
                    ..Default::default()
                })),
                region: "us-east-1".to_string(),
                bucket_lookup: BucketLookupType::BucketLookupPath,
                max_retries: 1,
                ..Default::default()
            },
            "",
        )
        .await
        .expect("delete fixture client should initialize");
        Some((client, task))
    }

    #[tokio::test]
    async fn conditional_delete_signs_if_match_and_propagates_a_failed_precondition() {
        let (client, task) = capture_delete_request("412 Precondition Failed", "<Error><Code>PreconditionFailed</Code></Error>")
            .await
            .expect("conditional delete fixture should bind");
        for (bucket, key, etag) in [
            ("", "key", "a"),
            ("bucket", "", "a"),
            ("bucket", "key", ""),
            ("bucket", "key", "*"),
            ("bucket", "key", "W/weak"),
            ("bucket", "key", "w/weak"),
            ("bucket", "key", "\"quoted\""),
            ("bucket", "key", "a,b"),
            ("bucket", "key", "a\r\nIf-Match: *"),
        ] {
            let err = client
                .remove_object_if_match(bucket, key, "", etag)
                .await
                .expect_err("invalid target or ETag");
            assert_eq!(err.kind(), std::io::ErrorKind::InvalidInput);
        }
        let err = client
            .remove_object_if_match("bucket", "prefix/key", "", "aBc-1")
            .await
            .expect_err("ETag mismatch");
        assert_eq!(to_error_response(&err).code, RemoteErrorCode::PRECONDITION_FAILED);
        let request = task.await.expect("fixture should receive the conditional DELETE");
        assert!(request.starts_with("DELETE /bucket/prefix/key HTTP/1.1\r\n"));
        let values: Vec<_> = request
            .lines()
            .filter_map(|line| {
                let (name, value) = line.split_once(':')?;
                name.eq_ignore_ascii_case("if-match").then(|| value.trim())
            })
            .collect();
        assert_eq!(values, ["\"aBc-1\""]);
        assert!(
            request
                .lines()
                .any(|line| line.contains("SignedHeaders=") && line.contains(";if-match"))
        );
    }

    #[tokio::test]
    async fn versioned_delete_preserves_version_without_if_match() {
        let (client, task) = capture_delete_request("204 No Content", "")
            .await
            .expect("versioned delete fixture should bind");
        let opts = RemoveObjectOptions {
            version_id: "v1".to_string(),
            ..Default::default()
        };
        let result = client
            .remove_object_inner("bucket", "key", opts)
            .await
            .expect("exact deletion");
        assert_eq!(result.object_version_id, "v1");
        let request = task.await.expect("fixture should receive the versioned DELETE");
        assert!(request.starts_with("DELETE /bucket/key?versionId=v1 HTTP/1.1\r\n"));
        assert!(!request.to_ascii_lowercase().contains("if-match"));
    }

    #[tokio::test]
    async fn multi_object_delete_request_uses_lowercase_hex_sha256_header() {
        let objects = vec![ObjectInfo {
            name: "object.txt".to_string(),
            ..Default::default()
        }];
        let body = generate_remove_multi_objects_request(&objects);
        let expected = rustfs_utils::hex(HashAlgorithm::SHA256.hash_encode(&body));
        let response_body = r#"<?xml version="1.0" encoding="UTF-8"?><DeleteResult xmlns="http://s3.amazonaws.com/doc/2006-03-01/"><Deleted><Key>object.txt</Key></Deleted></DeleteResult>"#;
        let Some((client, header_task)) = capture_delete_request("200 OK", response_body).await else {
            return;
        };
        let (objects_tx, objects_rx) = mpsc::channel(1);
        let (result_tx, mut result_rx) = mpsc::channel(1);

        objects_tx.send(objects[0].clone()).await.unwrap();
        drop(objects_tx);

        client
            .remove_objects_inner(
                "bucket",
                objects_rx,
                &result_tx,
                RemoveObjectsOptions {
                    governance_bypass: false,
                },
            )
            .await
            .unwrap();
        drop(result_tx);

        let request = header_task.await.expect("fixture should receive the multi-object DELETE");
        let header = request
            .lines()
            .find_map(|line| {
                let (name, value) = line.split_once(':')?;
                name.eq_ignore_ascii_case("x-amz-content-sha256").then(|| value.trim())
            })
            .expect("delete objects request should include X-Amz-Content-Sha256");

        assert_eq!(header, expected);
        assert_eq!(header.len(), 64);
        assert!(
            header
                .bytes()
                .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte))
        );
        assert_ne!(header, base64_encode(&HashAlgorithm::SHA256.hash_encode(&body).as_ref()));
        assert!(result_rx.recv().await.is_some());
    }
}
