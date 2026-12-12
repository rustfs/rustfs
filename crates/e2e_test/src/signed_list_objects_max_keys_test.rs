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

//! Signed wire test for `ListObjectsV2` `max-keys` above the page ceiling.
//!
//! Requires the gateway 0.70 pin that carries rustfs/gateway#1718 (accept and echo
//! `max-keys` above the page ceiling). On the earlier 0.70 pin RustFS refuses or
//! clamps the value, so the echoed `MaxKeys` assertion fails by design.

#[cfg(test)]
mod tests {
    use crate::common::{RustFSTestEnvironment, init_logging, signed_s3_request};
    use aws_sdk_s3::primitives::ByteStream;
    use futures::{StreamExt, stream};
    use std::collections::HashSet;

    const BUCKET: &str = "signed-max-keys-page";
    const OBJECT_COUNT: usize = 1005;
    const PAGE_CAP: usize = 1000;
    const PUT_CONCURRENCY: usize = 8;

    fn element(body: &str, name: &str) -> Option<String> {
        let open = format!("<{name}>");
        let close = format!("</{name}>");
        let start = body.find(&open)? + open.len();
        let end = body[start..].find(&close)? + start;
        Some(body[start..end].to_owned())
    }

    fn contents_keys(body: &str) -> Vec<String> {
        body.match_indices("<Contents>")
            .map(|(start, _)| {
                let contents = &body[start..];
                let key_open = contents.find("<Key>").expect("a Contents entry names a Key") + "<Key>".len();
                let key_close = contents[key_open..].find("</Key>").expect("each Key element closes") + key_open;
                contents[key_open..key_close].to_owned()
            })
            .collect()
    }

    async fn list_page(
        env: &RustFSTestEnvironment,
        max_keys: i32,
        continuation_token: Option<&str>,
    ) -> (reqwest::StatusCode, String) {
        let mut url = url::Url::parse(&format!("{}/{BUCKET}", env.url)).expect("bucket URL");
        {
            let mut query = url.query_pairs_mut();
            query.append_pair("list-type", "2");
            let max_keys = max_keys.to_string();
            query.append_pair("max-keys", &max_keys);
            if let Some(token) = continuation_token {
                query.append_pair("continuation-token", token);
            }
        }
        let response = signed_s3_request(http::Method::GET, url.as_str(), None, None, &env.access_key, &env.secret_key)
            .await
            .expect("signed ListObjectsV2 request");
        let status = response.status();
        (status, response.text().await.expect("listing body"))
    }

    #[tokio::test]
    async fn signed_list_objects_v2_echoes_max_keys_and_pages_without_gaps()
    -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
        init_logging();
        let mut env = RustFSTestEnvironment::new().await?;
        env.start_rustfs_server(vec![]).await?;

        let client = env.create_s3_client();
        client.create_bucket().bucket(BUCKET).send().await?;
        let puts: Vec<_> = stream::iter(0..OBJECT_COUNT)
            .map(|index| {
                let client = client.clone();
                async move {
                    let key = format!("key-{index:04}");
                    client
                        .put_object()
                        .bucket(BUCKET)
                        .key(key)
                        .body(ByteStream::from_static(b"x"))
                        .send()
                        .await
                }
            })
            .buffer_unordered(PUT_CONCURRENCY)
            .collect()
            .await;
        for result in puts {
            result?;
        }

        let expected: HashSet<String> = (0..OBJECT_COUNT).map(|index| format!("key-{index:04}")).collect();

        for max_keys in [1001_i32, 5000] {
            let echoed = max_keys.to_string();
            let (status, body) = list_page(&env, max_keys, None).await;
            assert_eq!(status, reqwest::StatusCode::OK, "max-keys={max_keys}: {body}");
            assert_eq!(element(&body, "MaxKeys").as_deref(), Some(echoed.as_str()), "the request is echoed");
            assert_eq!(
                element(&body, "KeyCount").as_deref(),
                Some(PAGE_CAP.to_string().as_str()),
                "the page is capped at {PAGE_CAP} entries"
            );
            assert_eq!(element(&body, "IsTruncated").as_deref(), Some("true"));
            let first = contents_keys(&body);
            assert_eq!(first.len(), PAGE_CAP);

            let token = element(&body, "NextContinuationToken").expect("a truncated page carries a continuation token");
            let (status, body) = list_page(&env, max_keys, Some(&token)).await;
            assert_eq!(status, reqwest::StatusCode::OK, "continuation for max-keys={max_keys}: {body}");
            assert_eq!(element(&body, "MaxKeys").as_deref(), Some(echoed.as_str()));
            assert_eq!(
                element(&body, "KeyCount").as_deref(),
                Some((OBJECT_COUNT - PAGE_CAP).to_string().as_str())
            );
            assert_eq!(element(&body, "IsTruncated").as_deref(), Some("false"));
            let second = contents_keys(&body);
            assert_eq!(second.len(), OBJECT_COUNT - PAGE_CAP);

            let mut seen = first.clone();
            seen.extend(second.iter().cloned());
            let unique: HashSet<String> = seen.iter().cloned().collect();
            assert_eq!(unique, expected, "continuation has no gaps or duplicates");
            assert_eq!(seen.len(), OBJECT_COUNT, "every object appears exactly once");

            let mut first_sorted = first;
            first_sorted.sort();
            assert_eq!(first_sorted.len(), PAGE_CAP);
            let mut second_sorted = second;
            second_sorted.sort();
            assert_eq!(second_sorted.len(), OBJECT_COUNT - PAGE_CAP);
        }

        Ok(())
    }
}
