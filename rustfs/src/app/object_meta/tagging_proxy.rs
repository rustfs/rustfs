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

//! Object tagging for an object missing locally, served by a replication target that already has
//! it (MinIO `proxyGetTaggingToRepTarget` / `proxyTaggingToRepTarget`, backlog#1675 P1-5).
//!
//! Responsible for: re-sending the tagging read, write or delete to each eligible replication
//! target through the AWS SDK until one has the object, and the proxy metrics. A change goes to a
//! target only while all targets have the same version of the object, and names that version.
//! NOT responsible for: deciding whether proxying is allowed for the request (the caller checks
//! that no tag-conditioned authorization ran), or any local tagging.
//! Upstream: the tagging use cases.
//! Downstream: the replication target clients.

use crate::app::object::shared::{
    ReplicationProxyBlocked, replication_proxy_targets_for_miss, replication_proxy_write_targets_for_miss,
};
use crate::app::storage_api::object_usecase::bucket::replication::{
    ProxyTargetClient, proxied_request, record_replication_proxy,
};
use crate::app::storage_api::object_usecase::options::get_opts;
use crate::app::storage_api::object_usecase::{ECStore, StorageObjectOptions as ObjectOptions};
use aws_sdk_s3::error::SdkError;
use http::HeaderMap;
use rustfs_gateway_types::dto::{GetObjectTaggingOutput, Tag};
use rustfs_s3_types::s3_error;
use std::sync::Arc;
use tracing::{debug, warn};

/// A raw 404 covers NoSuchKey and NoSuchVersion alike; a read then tries the next target.
fn is_not_found<E>(err: &SdkError<E>) -> bool {
    err.raw_response().is_some_and(|resp| resp.status().as_u16() == 404)
}

/// Whether a target may have applied the change that failed with `err`. That is open without an
/// answer and also after a 5xx, which can come from a gateway whose target died after the change or
/// from a retry after an applied attempt. A 501 is a refusal: a target without object tagging gives
/// it to every change.
fn may_be_applied<E>(err: &SdkError<E>) -> bool {
    match err {
        SdkError::ConstructionFailure(_) => false,
        SdkError::ServiceError(answer) => {
            let status = answer.raw().status();
            status.is_server_error() && status.as_u16() != 501
        }
        _ => true,
    }
}

/// What the client gets for a change that a target may have applied. Sending it to another target
/// could write it twice, and the 404 of this site could deny a change that replicates from there.
fn unconfirmed_change() -> ReplicationProxyBlocked {
    ReplicationProxyBlocked::Unconfirmed(s3_error!(ServiceUnavailable, "the tag change could not be confirmed, please retry"))
}

/// Whether all targets answered for the same version of an object. Several targets that do not name
/// the version leave that open.
fn is_same_version(answered: &[Option<String>]) -> bool {
    match answered {
        [] | [_] => true,
        [first, others @ ..] => first.is_some() && others.iter().all(|version| version == first),
    }
}

/// The current version of `object` on a target whose tagging answer names none. MinIO names it there
/// only if the request did.
async fn current_version(target: &Arc<ProxyTargetClient>, object: &str) -> Option<String> {
    let head = target.head_object_for_proxy(&target.bucket, object, None, None, None, HeaderMap::new());
    proxied_request(target, head).await?.ok()?.version_id
}

/// A tag change that may be proxied: every one of the `targets` has the version to change.
struct TagChange {
    targets: Vec<Arc<ProxyTargetClient>>,
    version_id: Option<String>,
}

/// Where to send a tag change, or `None` unless every target has the version to change: one that
/// does not may already have applied the deletion that the others are still waiting for. A request
/// without a version means the current one, which the targets have to agree on.
async fn tag_change_for_miss(
    store: &ECStore,
    bucket: &str,
    object: &str,
    opts: &ObjectOptions,
) -> Result<Option<TagChange>, ReplicationProxyBlocked> {
    let targets = replication_proxy_write_targets_for_miss(store, bucket, object, opts).await?;
    if targets.is_empty() {
        return Ok(None);
    }
    let must_agree = opts.version_id.is_none() && targets.len() > 1;
    let mut answered = Vec::with_capacity(targets.len());
    for target in &targets {
        let answer = proxied_request(target, target.get_object_tagging(&target.bucket, object, opts.version_id.clone())).await;
        let Some(Ok(remote)) = answer else {
            debug!(bucket, object, arn = %target.arn, "tagging proxy: not every target has the object");
            return Ok(None);
        };
        answered.push(match remote.version_id {
            None if must_agree => current_version(target, object).await,
            named => named,
        });
    }
    let version_id = match &opts.version_id {
        Some(requested) => Some(requested.clone()),
        None if is_same_version(&answered) => answered.pop().flatten(),
        None => {
            debug!(bucket, object, "tagging proxy: the targets do not name one current version of the object");
            return Ok(None);
        }
    };
    Ok(Some(TagChange { targets, version_id }))
}

/// The tag set of `object` from the first replication target that has it; `None` when none does.
pub(crate) async fn proxy_get_object_tagging(
    store: &ECStore,
    bucket: &str,
    object: &str,
    version_id: Option<String>,
    headers: &HeaderMap,
) -> Result<Option<GetObjectTaggingOutput>, ReplicationProxyBlocked> {
    // Apply the same anti-loop and version-suspension options as GET and HEAD.
    let Ok(opts) = get_opts(bucket, object, version_id, None, headers).await else {
        return Ok(None);
    };
    let targets = replication_proxy_targets_for_miss(store, bucket, object, &opts).await?;
    if targets.is_empty() {
        return Ok(None);
    }
    for target in targets {
        let Some(answer) =
            proxied_request(&target, target.get_object_tagging(&target.bucket, object, opts.version_id.clone())).await
        else {
            debug!(bucket, object, arn = %target.arn, "read proxy: target went offline before it answered");
            continue;
        };
        match answer {
            Ok(remote) => {
                // MinIO-aligned accounting: one total per proxy attempt, one failed when no target
                // served it.
                record_replication_proxy(bucket, "GetObjectTagging", false).await;
                return Ok(Some(GetObjectTaggingOutput {
                    tag_set: remote
                        .tag_set
                        .into_iter()
                        .map(|tag| Tag {
                            key: Some(tag.key),
                            value: Some(tag.value),
                        })
                        .collect(),
                    version_id: remote.version_id,
                }));
            }
            Err(err) if is_not_found(&err) => {
                debug!(bucket, object, arn = %target.arn, "tagging proxy: target does not have the object");
            }
            Err(err) => {
                warn!(bucket, object, arn = %target.arn, error = %err, "tagging proxy: GetObjectTagging against replication target failed");
            }
        }
    }
    record_replication_proxy(bucket, "GetObjectTagging", true).await;
    Ok(None)
}

/// Applies `tag_set` to `object` on a replication target if all of them have the same version of it.
pub(crate) async fn proxy_put_object_tagging(
    store: &ECStore,
    bucket: &str,
    object: &str,
    opts: &ObjectOptions,
    tag_set: &[Tag],
) -> Result<Option<()>, ReplicationProxyBlocked> {
    let Some(TagChange { targets, version_id }) = tag_change_for_miss(store, bucket, object, opts).await? else {
        return Ok(None);
    };
    let mut tagging = aws_sdk_s3::types::Tagging::builder();
    for tag in tag_set {
        let Ok(sdk_tag) = aws_sdk_s3::types::Tag::builder()
            .key(tag.key.clone().unwrap_or_default())
            .value(tag.value.clone().unwrap_or_default())
            .build()
        else {
            return Ok(None);
        };
        tagging = tagging.tag_set(sdk_tag);
    }
    let Ok(tagging) = tagging.build() else {
        return Ok(None);
    };
    for target in targets {
        // Not given up when the target goes offline meanwhile, as a read is: it may have applied
        // the change already.
        match target
            .put_object_tagging(&target.bucket, object, version_id.clone(), tagging.clone())
            .await
        {
            Ok(_) => {
                record_replication_proxy(bucket, "PutObjectTagging", false).await;
                return Ok(Some(()));
            }
            Err(err) if is_not_found(&err) => {
                // The version was deleted there since the lookup, and the other targets may not
                // know of that deletion yet.
                debug!(bucket, object, arn = %target.arn, "tagging proxy: target no longer has the object");
                break;
            }
            Err(err) if may_be_applied(&err) => {
                warn!(bucket, object, arn = %target.arn, error = %err, "tagging proxy: replication target did not confirm PutObjectTagging");
                record_replication_proxy(bucket, "PutObjectTagging", true).await;
                return Err(unconfirmed_change());
            }
            Err(err) => {
                warn!(bucket, object, arn = %target.arn, error = %err, "tagging proxy: PutObjectTagging against replication target failed");
            }
        }
    }
    record_replication_proxy(bucket, "PutObjectTagging", true).await;
    Ok(None)
}

/// Deletes the tags of `object` on a replication target if all of them have the same version of it.
pub(crate) async fn proxy_delete_object_tagging(
    store: &ECStore,
    bucket: &str,
    object: &str,
    opts: &ObjectOptions,
) -> Result<Option<()>, ReplicationProxyBlocked> {
    let Some(TagChange { targets, version_id }) = tag_change_for_miss(store, bucket, object, opts).await? else {
        return Ok(None);
    };
    for target in targets {
        // Waited for like the answer to a tag write.
        match target.delete_object_tagging(&target.bucket, object, version_id.clone()).await {
            Ok(_) => {
                record_replication_proxy(bucket, "DeleteObjectTagging", false).await;
                return Ok(Some(()));
            }
            Err(err) if is_not_found(&err) => {
                // As for a tag write, the other targets are not asked.
                debug!(bucket, object, arn = %target.arn, "tagging proxy: target no longer has the object");
                break;
            }
            Err(err) if may_be_applied(&err) => {
                warn!(bucket, object, arn = %target.arn, error = %err, "tagging proxy: replication target did not confirm DeleteObjectTagging");
                record_replication_proxy(bucket, "DeleteObjectTagging", true).await;
                return Err(unconfirmed_change());
            }
            Err(err) => {
                warn!(bucket, object, arn = %target.arn, error = %err, "tagging proxy: DeleteObjectTagging against replication target failed");
            }
        }
    }
    record_replication_proxy(bucket, "DeleteObjectTagging", true).await;
    Ok(None)
}

#[cfg(test)]
mod tests {
    use super::{is_same_version, may_be_applied};
    use aws_sdk_s3::error::SdkError;
    use aws_smithy_runtime_api::http::{Response, StatusCode};
    use aws_smithy_types::body::SdkBody;

    /// A change goes to another target, or ends in the 404 of this site, only after a failure that
    /// rules out that it was applied.
    #[test]
    fn only_a_refused_tag_change_is_known_not_to_be_applied() {
        let answered = |status: u16| {
            let status = StatusCode::try_from(status).expect("valid status");
            SdkError::service_error((), Response::new(status, SdkBody::empty()))
        };
        for status in [500, 502, 503, 504] {
            assert!(may_be_applied(&answered(status)), "{status}");
        }
        for status in [400, 403, 404, 501] {
            assert!(!may_be_applied(&answered(status)), "{status}");
        }
        assert!(may_be_applied(&SdkError::<()>::timeout_error("no answer")));
        assert!(!may_be_applied(&SdkError::<()>::construction_failure("never sent")));
    }

    /// Each target answers a request without a version for its own current one.
    #[test]
    fn a_tag_change_needs_one_version_on_all_targets() {
        let version = |id: &str| Some(id.to_owned());
        assert!(is_same_version(&[version("v1"), version("v1")]));
        assert!(!is_same_version(&[version("v2"), version("v1")]));
        assert!(!is_same_version(&[version("v1"), version("v1"), version("v2")]));

        assert!(!is_same_version(&[version("v1"), None]));
        assert!(!is_same_version(&[None, version("v1")]));
        assert!(!is_same_version(&[None, None]));

        assert!(is_same_version(&[version("v1")]));
        assert!(is_same_version(&[None]));
    }
}
