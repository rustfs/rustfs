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

use bytes::Bytes;
use http::{HeaderMap, Method, Request, Response};
use http_body_util::{BodyExt, Full};
use hyper::body::Incoming;
use hyper_util::rt::TokioIo;
use rustfs_s3_client::{
    api_put_object::PutObjectOptions,
    credentials::{Credentials, SignatureType, Static, Value},
    transition_api::{BucketLookupType, ObjectReader, Options, ReaderImpl, TransitionClient, TransitionClientTimeouts},
};
use std::time::Duration;
use tokio::net::TcpListener;

struct UploadRequest {
    method: Method,
    query: String,
    headers: HeaderMap,
    body: Bytes,
}

async fn transition_upload(size: usize, requests: usize) -> Vec<UploadRequest> {
    let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind tier fixture");
    let endpoint = listener.local_addr().expect("fixture address").to_string();
    let (tx, mut rx) = tokio::sync::mpsc::channel(requests);
    let server = tokio::spawn(async move {
        for _ in 0..requests {
            let (socket, _) = listener.accept().await.expect("accept tier request");
            let handler = hyper::service::service_fn(|req: Request<Incoming>| async {
                let (head, body) = req.into_parts();
                let query = head.uri.query().unwrap_or_default().to_owned();
                let response = if query.starts_with("uploads") {
                    "<InitiateMultipartUploadResult><UploadId>tier-upload</UploadId></InitiateMultipartUploadResult>"
                } else if head.method == Method::POST {
                    "<CompleteMultipartUploadResult><ETag>complete</ETag></CompleteMultipartUploadResult>"
                } else {
                    ""
                };
                let body = body.collect().await?.to_bytes();
                tx.send(UploadRequest {
                    method: head.method,
                    query,
                    headers: head.headers,
                    body,
                })
                .await
                .expect("capture request");
                Ok::<_, hyper::Error>(
                    Response::builder()
                        .header("ETag", "\"fixture\"")
                        .body(Full::new(Bytes::from_static(response.as_bytes())))
                        .expect("tier response"),
                )
            });
            hyper::server::conn::http1::Builder::new()
                .keep_alive(false)
                .serve_connection(TokioIo::new(socket), handler)
                .await
                .expect("serve tier request");
        }
    });
    let client = TransitionClient::new_with_timeouts(
        &endpoint,
        Options {
            creds: Credentials::new(Static(Value {
                access_key_id: "access-key".into(),
                secret_access_key: "secret-key".into(),
                signer_type: SignatureType::SignatureV4,
                ..Default::default()
            })),
            region: "us-east-1".into(),
            bucket_lookup: BucketLookupType::BucketLookupPath,
            max_retries: 1,
            secure: false,
            trailing_headers: false,
            custom_md5: None,
            custom_sha256: None,
        },
        "s3",
        TransitionClientTimeouts::new(Duration::from_secs(10), Duration::from_secs(10), Duration::from_secs(10)),
    )
    .await
    .expect("build real transition client");
    let opts = PutObjectOptions {
        storage_class: "STANDARD_IA".into(),
        user_metadata: [("project".to_owned(), "archive".to_owned())].into(),
        send_content_md5: true,
        ..Default::default()
    };
    let input = ReaderImpl::ObjectBody(ObjectReader::new(std::io::Cursor::new(vec![42; size])));
    let upload = std::sync::Arc::new(client).put_object("tier-bucket", "object", input, size as i64, &opts);
    tokio::time::timeout(Duration::from_secs(30), upload)
        .await
        .expect("bounded upload")
        .expect("upload succeeded");
    tokio::time::timeout(Duration::from_secs(5), server)
        .await
        .expect("bounded fixture")
        .expect("join tier fixture");
    let mut captured = Vec::new();
    while let Some(req) = rx.recv().await {
        assert!(req.headers.contains_key("authorization"));
        captured.push(req);
    }
    assert_eq!(captured.len(), requests);
    captured
}

#[tokio::test]
async fn empty_tier_put_declares_zero_length() {
    let put = transition_upload(0, 1).await.pop().expect("empty PUT");
    assert_eq!(put.method, Method::PUT);
    assert!(put.body.is_empty());
    assert_eq!(put.headers.get("content-length").expect("explicit empty length"), "0");
    assert!(!put.headers.contains_key("transfer-encoding"));
    assert_eq!(put.headers["x-amz-meta-project"], "archive");
}

#[tokio::test]
async fn multipart_tier_metadata_only_travels_on_initiation() {
    let part_size = 16 * 1024 * 1024;
    let requests = transition_upload(part_size + 1, 4).await;
    let create = &requests[0];
    assert_eq!(create.method, Method::POST);
    assert!(create.query.starts_with("uploads"));
    assert_eq!(create.headers["x-amz-meta-project"], "archive");
    assert_eq!(create.headers["x-amz-storage-class"], "STANDARD_IA");
    for (index, req) in requests[1..].iter().enumerate() {
        assert!(req.query.contains("uploadId=tier-upload"));
        assert!(!req.headers.contains_key("x-amz-meta-project"), "object metadata on request {index}");
        assert!(!req.headers.contains_key("x-amz-storage-class"));
        if index < 2 {
            assert_eq!(req.method, Method::PUT);
            assert!(req.query.contains(&format!("partNumber={}", index + 1)));
            assert!(req.headers.contains_key("content-md5"));
            assert_eq!(req.body.len(), if index == 0 { part_size } else { 1 });
            assert!(req.body.iter().all(|&b| b == 42));
        } else {
            assert_eq!(req.method, Method::POST);
            assert_eq!(req.headers["content-length"], req.body.len().to_string());
            let xml = std::str::from_utf8(&req.body).expect("completion XML");
            assert!(xml.contains("<PartNumber>1</PartNumber>"));
            assert!(xml.contains("<PartNumber>2</PartNumber>"));
        }
    }
}
