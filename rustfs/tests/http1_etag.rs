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

use std::{convert::Infallible, time::Duration};

use bytes::Bytes;
use http::{Request, Response, header};
use http_body_util::{BodyExt, Full};
use hyper::{body::Incoming, service::service_fn};
use hyper_util::{
    rt::{TokioExecutor, TokioIo},
    server::conn::auto::Builder,
};
use tokio::io::{AsyncReadExt, AsyncWriteExt};

#[tokio::test]
async fn http1_server_preserves_canonical_etag() {
    let upload_part = ("PUT", "/bucket/object?partNumber=1&uploadId=test", "part", "");
    let get_object = ("GET", "/bucket/object", "", "test");
    for (version, (method, path, upload, download)) in [
        ("HTTP/1.0", upload_part),
        ("HTTP/1.1", upload_part),
        ("HTTP/1.0", get_object),
        ("HTTP/1.1", get_object),
    ] {
        let (mut client, server) = tokio::io::duplex(4096);
        let service = service_fn(move |request: Request<Incoming>| async move {
            assert_eq!(request.method().as_str(), method);
            assert_eq!(request.uri().path_and_query().expect("request target").as_str(), path);
            let body = request.into_body().collect().await.expect("read request body").to_bytes();
            assert_eq!(body.as_ref(), upload.as_bytes());
            Ok::<_, Infallible>(
                Response::builder()
                    .header(header::ETAG, "\"part-tag\"")
                    .header("x-test-marker", "etag: unchanged")
                    .body(Full::new(Bytes::from_static(download.as_bytes())))
                    .expect("valid fixture response"),
            )
        });
        let request = format!(
            "{method} {path} {version}\r\nHost: localhost\r\nConnection: close\r\nContent-Length: {}\r\n\r\n{upload}",
            upload.len()
        );
        let read = async {
            client.write_all(request.as_bytes()).await.expect("send request");
            let mut wire = String::new();
            client.read_to_string(&mut wire).await.expect("read response");
            wire
        };
        let builder = Builder::new(TokioExecutor::new());
        let serve = builder.serve_connection(TokioIo::new(server), service);
        let (wire, served) = tokio::time::timeout(Duration::from_secs(5), async { tokio::join!(read, serve) })
            .await
            .expect("HTTP/1 exchange completed");
        served.expect("serve response");

        let (head, body) = wire.split_once("\r\n\r\n").expect("response header boundary");
        assert!(head.starts_with(&format!("{version} 200 ")), "{head}");
        let tags: Vec<_> = head
            .split("\r\n")
            .filter(|line| {
                line.split_once(':')
                    .is_some_and(|(name, _)| name.eq_ignore_ascii_case("etag"))
            })
            .collect();
        assert_eq!(tags, ["ETag: \"part-tag\""], "{method} {version}");
        assert!(head.split("\r\n").any(|line| line == "x-test-marker: etag: unchanged"));
        let content_length = format!("content-length: {}", download.len());
        assert!(head.split("\r\n").any(|line| line == content_length), "{head}");
        assert_eq!(body, download);
    }
}
