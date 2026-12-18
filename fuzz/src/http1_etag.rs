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

use std::{convert::Infallible, future};

use bytes::Bytes;
use http::{HeaderValue, Response, header};
use http_body_util::Empty;
use hyper::service::service_fn;
use hyper_util::{
    rt::{TokioExecutor, TokioIo},
    server::conn::auto::Builder,
};
use tokio::io::{AsyncReadExt, AsyncWriteExt};

/// Exercise the default HTTP/1 encoder with zero, one, or two ETag fields.
pub fn fuzz_http1_etag(input: &[u8]) {
    let Some((&mode, data)) = input.split_first() else {
        return;
    };
    let version = if mode & 1 == 0 { "HTTP/1.0" } else { "HTTP/1.1" };
    let copies = usize::from((mode >> 1) % 3);
    let value: String = data.iter().take(256).map(|byte| char::from(b'!' + byte % 94)).collect();
    let values = [value.as_str(), "\"second-tag\""];
    let expected = &values[..copies];

    super::shared_runtime().block_on(async {
        let (mut client, server) = tokio::io::duplex(4096);
        let service = service_fn(|_| {
            let mut response = Response::new(Empty::<Bytes>::new());
            response
                .headers_mut()
                .insert("x-test-marker", HeaderValue::from_static("etag: untouched"));
            for value in expected {
                response
                    .headers_mut()
                    .append(header::ETAG, HeaderValue::from_str(value).expect("visible ASCII"));
            }
            future::ready(Ok::<_, Infallible>(response))
        });
        let request = format!("GET / {version}\r\nHost: localhost\r\nConnection: close\r\n\r\n");
        let read = async {
            client.write_all(request.as_bytes()).await.expect("send request");
            let mut wire = String::new();
            client.read_to_string(&mut wire).await.expect("read response");
            wire
        };
        let builder = Builder::new(TokioExecutor::new());
        let serve = builder.serve_connection(TokioIo::new(server), service);
        let (wire, served) = tokio::join!(read, serve);
        served.expect("serve response");

        let (head, body) = wire.split_once("\r\n\r\n").expect("response header boundary");
        assert!(head.starts_with(&format!("{version} 200 ")));
        assert!(head.split("\r\n").any(|line| line == "x-test-marker: etag: untouched"));
        assert!(body.is_empty());
        let tags: Vec<_> = head
            .split("\r\n")
            .filter_map(|line| {
                let (name, value) = line.split_once(": ")?;
                if !name.eq_ignore_ascii_case("etag") {
                    return None;
                }
                assert_eq!(name, "ETag");
                Some(value)
            })
            .collect();
        assert_eq!(tags, expected);
    });
}

#[cfg(test)]
mod tests {
    use super::fuzz_http1_etag;

    #[test]
    fn smoke_fuzz_http1_etag() {
        for seed in [
            include_bytes!("../corpus/fuzz_http1_etag/no-tag").as_slice(),
            include_bytes!("../corpus/fuzz_http1_etag/single-tag").as_slice(),
            include_bytes!("../corpus/fuzz_http1_etag/repeated-tag").as_slice(),
        ] {
            fuzz_http1_etag(seed);
        }
    }
}
