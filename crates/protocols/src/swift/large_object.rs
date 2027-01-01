// Copyright 2024 RustFS Team
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//      http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

//! Streaming reads shared by static and dynamic large objects.

use super::storage_api::large_object::HTTPRangeSpec;
use super::{object, sse};
use futures::stream::{self, StreamExt, TryStreamExt};
use rustfs_credentials::Credentials;
use rustfs_s3_types::Body;
use std::io;

pub(super) fn generate_trans_id() -> String {
    format!("tx{}", uuid::Uuid::new_v4().as_simple())
}

pub(super) struct Segment {
    pub container: String,
    pub name: String,
    pub size: u64,
}

/// Resolve each selected segment only when its turn arrives. The body can
/// outlive the handler, so every read must re-enter the original KMS scope.
pub(super) fn segment_body<S: Send + 'static>(
    account: &str,
    creds: &Credentials,
    segments: Vec<(usize, u64, u64, S)>,
    resolve: impl Fn(S) -> io::Result<Segment> + Send + 'static,
) -> Body {
    let account = account.to_owned();
    let creds = creds.clone();
    let kms_facts = sse::current_request_facts();
    let stream = stream::iter(segments)
        .then(move |(_, start, end, segment)| {
            let account = account.clone();
            let creds = creds.clone();
            let kms_facts = std::sync::Arc::clone(&kms_facts);
            let segment = resolve(segment);

            async move {
                let segment = segment?;
                let range = (start > 0 || end < segment.size.saturating_sub(1)).then_some(HTTPRangeSpec {
                    is_suffix_length: false,
                    start: start as i64,
                    end: end as i64,
                });
                let reader = sse::scope_request_facts(
                    kms_facts,
                    object::get_object(&account, &segment.container, &segment.name, &creds, range),
                )
                .await
                .map_err(|e| io::Error::other(e.to_string()))?;

                Ok::<_, io::Error>(tokio_util::io::ReaderStream::new(reader.stream))
            }
        })
        .try_flatten();

    Body::from_stream(sync_wrapper::SyncStream::new(stream))
}
