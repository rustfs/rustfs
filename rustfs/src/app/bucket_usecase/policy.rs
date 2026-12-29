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

//! Bucket policy and policy status use-case operations.

use super::*;
use rustfs_policy::policy::{Validator, resource::Resource, statement::BPStatement};
use rustfs_s3_types::s3_error;

const EVENT_SITE_REPLICATION_BUCKET_POLICY_HOOK_FAILED: &str = "site_replication_bucket_policy_hook_failed";

struct PreparedBucketPolicy {
    data: Vec<u8>,
    document: serde_json::Value,
    is_public: bool,
}

fn prepare_bucket_policy(policy: &str) -> S3Result<PreparedBucketPolicy> {
    let cfg: BucketPolicy = serde_json::from_str(policy).map_err(|_| s3_error!(MalformedPolicy))?;
    if cfg.is_valid().is_err() {
        return Err(s3_error!(MalformedPolicy));
    }
    if cfg.statements.iter().any(|statement| statement.principal.has_iam_arn()) {
        return Err(s3_error!(
            MalformedPolicy,
            "Use a local access key instead of an IAM ARN in Principal.AWS"
        ));
    }
    let is_public = cfg
        .statements
        .iter()
        .any(|statement| matches!(statement.effect, Effect::Allow) && statement.principal.is_public());
    let mut document = serde_json::from_str(policy)
        .map(serde_json::Value::Object)
        .map_err(|_| s3_error!(MalformedPolicy))?;
    let data = if BucketPolicy::normalize_cors_actions(&mut document) {
        serde_json::to_vec(&document).map_err(to_internal_error)?
    } else {
        policy.as_bytes().to_vec()
    };
    Ok(PreparedBucketPolicy {
        data,
        document,
        is_public,
    })
}

pub(crate) async fn replace_bucket_policy(
    envelope: &RequestEnvelope,
    bucket: &str,
    snapshot: &metadata_sys::BucketSettingsSnapshot,
    policy: Option<&str>,
) -> S3Result<time::OffsetDateTime> {
    let (data, document) = if let Some(policy) = policy {
        let policy = prepare_bucket_policy(policy)?;
        if policy.is_public && snapshot.blocks_public_policy().map_err(ApiError::from)? {
            return Err(s3_error!(AccessDenied, "Access Denied"));
        }
        (policy.data, Some(policy.document))
    } else {
        (Vec::new(), None)
    };
    let updated = snapshot.replace_policy(data).await.map_err(|error| match error {
        StorageError::PreconditionFailed | StorageError::BucketNotFound(_) => {
            let mut error = S3Error::new(S3ErrorCode::Custom("EtagMismatch".into()));
            error.set_status_code(StatusCode::CONFLICT);
            error
        }
        _ => s3_error!(ServiceUnavailable, "bucket policy update could not be confirmed"),
    })?;
    publish_bucket_policy(bucket, document, Some(updated), envelope.request_context().cloned()).await;
    Ok(updated)
}

async fn publish_bucket_policy(
    bucket: &str,
    document: Option<serde_json::Value>,
    updated: Option<time::OffsetDateTime>,
    request_context: Option<request_context::RequestContext>,
) {
    let operation = if document.is_some() {
        "put bucket policy"
    } else {
        "delete bucket policy"
    };
    notify_bucket_metadata_reload(bucket.to_owned(), operation, request_context, false).await;
    let mut item = sr_bucket_meta_item(bucket.to_owned(), "policy");
    item.policy = document;
    if let Some(updated) = updated {
        item.updated_at = Some(updated);
    }
    if site_replication_bucket_meta_hook(item).await.is_err() {
        warn!(
            event = EVENT_SITE_REPLICATION_BUCKET_POLICY_HOOK_FAILED,
            component = LOG_COMPONENT_APP,
            subsystem = LOG_SUBSYSTEM_BUCKET,
            bucket = %bucket,
            "Site replication bucket policy hook failed"
        );
    }
}

fn wildcard_match(pattern: &str, text: &str) -> bool {
    let pattern = pattern.as_bytes();
    let text = text.as_bytes();
    let (mut p, mut t) = (0, 0);
    let mut star = None;
    while t < text.len() {
        match pattern.get(p).copied() {
            Some(b'*') => {
                star = Some((p, t));
                p += 1;
            }
            Some(b'?') => {
                p += 1;
                t += 1;
            }
            Some(byte) if byte == text[t] => {
                p += 1;
                t += 1;
            }
            _ => {
                let Some((star_p, star_t)) = star else {
                    return false;
                };
                t = star_t + 1;
                p = star_p + 1;
                star = Some((star_p, t));
            }
        }
    }
    pattern[p..].iter().all(|&byte| byte == b'*')
}

fn is_unconditional_public_deny(statement: &BPStatement) -> bool {
    matches!(statement.effect, Effect::Deny)
        && statement.principal.is_match("*")
        && statement.principal.is_match("")
        && statement.principal.is_match("**")
        && statement.conditions.is_empty()
        && statement.not_actions.is_empty()
        && statement.not_resources.is_empty()
}

fn deny_covers_all_s3_actions(deny: &BPStatement) -> bool {
    deny.actions
        .iter()
        .any(|action| matches!(action, Action::All | Action::S3Action(S3Action::AllActions)))
}

fn deny_covers_action(deny: &BPStatement, action: &Action) -> bool {
    if deny_covers_all_s3_actions(deny) {
        return true;
    }
    match action {
        Action::All | Action::S3Action(S3Action::AllActions) => false,
        Action::S3Action(_) => deny.actions.is_match_for_effect(action, true),
        _ => false,
    }
}

fn is_matching_unconditional_public_deny(deny: &BPStatement, action: Option<&Action>) -> bool {
    is_unconditional_public_deny(deny)
        && action.map_or_else(|| deny_covers_all_s3_actions(deny), |act| deny_covers_action(deny, act))
}

fn deny_resource_covers_bucket(resource: &Resource, bucket: &str) -> bool {
    match resource {
        Resource::All => true,
        Resource::S3(pattern) if !pattern.contains("${") => wildcard_match(pattern, bucket),
        _ => false,
    }
}

fn deny_resource_covers_all_objects(resource: &Resource, bucket: &str) -> bool {
    match resource {
        Resource::All => true,
        Resource::S3(pattern) if !pattern.contains("${") => {
            let Some(prefix) = pattern.strip_suffix('*') else {
                return false;
            };
            let prefix = prefix.trim_end_matches('*');
            if prefix.is_empty() {
                return true;
            }
            if let Some(bucket_pat) = prefix.strip_suffix('/') {
                return !bucket_pat.contains('/') && wildcard_match(bucket_pat, bucket);
            }
            !prefix.contains('/') && wildcard_match(pattern, bucket)
        }
        _ => false,
    }
}

fn deny_resource_covers_s3_object_pattern(deny_resource: &Resource, allow_pattern: &str, bucket: &str) -> bool {
    if deny_resource_covers_all_objects(deny_resource, bucket) {
        return true;
    }
    let Resource::S3(deny_pattern) = deny_resource else {
        return false;
    };
    if deny_pattern.contains("${") {
        return false;
    }
    if deny_pattern == allow_pattern {
        return true;
    }
    if let Some(prefix) = deny_pattern.strip_suffix('*') {
        let prefix = prefix.trim_end_matches('*');
        if !prefix.contains(['*', '?']) && allow_pattern.starts_with(prefix) {
            return true;
        }
    }
    false
}

fn unconditional_denies_cover_resource(
    statements: &[BPStatement],
    allow_resource: &Resource,
    bucket: &str,
    action: Option<&Action>,
) -> bool {
    let bucket_covered = || {
        statements.iter().any(|deny| {
            is_matching_unconditional_public_deny(deny, action)
                && deny.resources.iter().any(|res| deny_resource_covers_bucket(res, bucket))
        })
    };
    let all_objects_covered = || {
        statements.iter().any(|deny| {
            is_matching_unconditional_public_deny(deny, action)
                && deny.resources.iter().any(|res| deny_resource_covers_all_objects(res, bucket))
        })
    };

    match allow_resource {
        Resource::All => bucket_covered() && all_objects_covered(),
        Resource::S3(pattern) if !pattern.contains("${") => {
            if pattern == bucket {
                bucket_covered()
            } else if pattern.starts_with(bucket) && pattern.as_bytes().get(bucket.len()) == Some(&b'/') {
                statements.iter().any(|deny| {
                    is_matching_unconditional_public_deny(deny, action)
                        && deny
                            .resources
                            .iter()
                            .any(|res| deny_resource_covers_s3_object_pattern(res, pattern, bucket))
                })
            } else {
                let touches_bucket = wildcard_match(pattern, bucket);
                let touches_objects = match pattern.split_once('/') {
                    Some((bucket_pat, _)) => wildcard_match(bucket_pat, bucket),
                    None => pattern.contains('*'),
                };
                (!touches_bucket || bucket_covered()) && (!touches_objects || all_objects_covered())
            }
        }
        Resource::S3(_) => bucket_covered() && all_objects_covered(),
        Resource::Kms(_) | Resource::S3Vectors(_) | Resource::S3Express(_) => true,
    }
}

fn unconditional_denies_cover_allow_resources(
    statements: &[BPStatement],
    allow: &BPStatement,
    bucket: &str,
    action: Option<&Action>,
) -> bool {
    if !allow.not_resources.is_empty() || allow.resources.is_empty() {
        let bucket_covered = statements.iter().any(|deny| {
            is_matching_unconditional_public_deny(deny, action)
                && deny.resources.iter().any(|res| deny_resource_covers_bucket(res, bucket))
        });
        let all_objects_covered = statements.iter().any(|deny| {
            is_matching_unconditional_public_deny(deny, action)
                && deny.resources.iter().any(|res| deny_resource_covers_all_objects(res, bucket))
        });
        return bucket_covered && all_objects_covered;
    }
    allow
        .resources
        .iter()
        .all(|allow_resource| unconditional_denies_cover_resource(statements, allow_resource, bucket, action))
}

fn public_allow_is_suppressed_by_denies(statements: &[BPStatement], allow: &BPStatement, bucket: &str) -> bool {
    if !allow.not_actions.is_empty() {
        return unconditional_denies_cover_allow_resources(statements, allow, bucket, None);
    }
    let mut saw_s3_action = false;
    for action in allow.actions.iter() {
        if matches!(action, Action::All | Action::S3Action(_)) {
            saw_s3_action = true;
            if !unconditional_denies_cover_allow_resources(statements, allow, bucket, Some(action)) {
                return false;
            }
        }
    }
    saw_s3_action
}

pub(crate) fn bucket_policy_has_unconditional_public_grant(cfg: &BucketPolicy, bucket: &str) -> bool {
    cfg.statements.iter().any(|statement| {
        // Object grants can apply only to a prefix, even when the bucket cannot be listed.
        let is_public_allow = matches!(statement.effect, Effect::Allow)
            && statement.principal.is_public()
            && statement.conditions.is_empty()
            && (!statement.not_actions.is_empty()
                || statement
                    .actions
                    .iter()
                    .any(|action| matches!(action, Action::All | Action::S3Action(_))));
        is_public_allow && !public_allow_is_suppressed_by_denies(&cfg.statements, statement, bucket)
    })
}

impl DefaultBucketUsecase {
    pub(crate) async fn execute_delete_bucket_policy(
        &self,
        envelope: RequestEnvelope,
        bucket: &str,
    ) -> rustfs_s3_types::S3Result<()> {
        async move {
            RequestEnvelope::audit_only_operation(envelope, S3Operation::DeleteBucketPolicy, StatusCode::OK, |envelope| {
                async move {
                    let expected_incarnation_id = bucket_config_mutation_incarnation(&envelope, bucket)?;
                    let request_context = envelope.request_context().cloned();

                    let Some(store) = self.object_store() else {
                        return Err(rustfs_s3_types::s3_error!(InternalError, "Not init"));
                    };

                    store
                        .get_bucket_info(bucket, &BucketOptions::default())
                        .await
                        .map_err(ApiError::from)?;

                    delete_bucket_config_for_incarnation(bucket, BUCKET_POLICY_CONFIG, expected_incarnation_id)
                        .await
                        .map_err(ApiError::from)?;

                    publish_bucket_policy(bucket, None, None, request_context).await;

                    Ok(())
                }
                .boxed()
            })
            .await
        }
        .boxed()
        .await
    }

    /// The stored policy document, verbatim.
    pub fn execute_get_bucket_policy<'a>(
        &'a self,
        input: gateway_dto::GetBucketPolicyInput,
    ) -> BoxFuture<'a, rustfs_s3_types::S3Result<gateway_dto::GetBucketPolicyOutput>> {
        async move {
            let Some(store) = self.object_store() else {
                return Err(rustfs_s3_types::s3_error!(InternalError, "Not init"));
            };

            store
                .get_bucket_info(input.bucket.as_str(), &BucketOptions::default())
                .await
                .map_err(ApiError::from)?;

            let (policy, _) = match metadata_sys::get_bucket_policy_raw(input.bucket.as_str()).await {
                Ok(stored) => stored,
                Err(StorageError::ConfigNotFound) => return Err(rustfs_s3_types::s3_error!(NoSuchBucketPolicy)),
                Err(err) => {
                    return Err(rustfs_s3_types::S3Error::with_message(
                        rustfs_s3_types::S3ErrorCode::InternalError,
                        err.to_string(),
                    ));
                }
            };

            Ok(gateway_dto::GetBucketPolicyOutput { policy: Some(policy) })
        }
        .boxed()
    }

    pub fn execute_get_bucket_policy_status<'a>(
        &'a self,
        envelope: RequestEnvelope,
        input: gateway_dto::GetBucketPolicyStatusInput,
    ) -> BoxFuture<'a, rustfs_s3_types::S3Result<gateway_dto::GetBucketPolicyStatusOutput>> {
        async move {
            let bucket = input.bucket.as_str();

            let Some(store) = self.object_store() else {
                return Err(rustfs_s3_types::s3_error!(InternalError, "Not init"));
            };

            store
                .get_bucket_info(bucket, &BucketOptions::default())
                .await
                .map_err(ApiError::from)?;

            let conditions = get_condition_values_with_client_info(
                envelope.headers(),
                &rustfs_credentials::Credentials::default(),
                None,
                None,
                envelope.remote_addr(),
                envelope.client_info(),
            );

            let read_allowed = PolicySys::try_is_allowed(&BucketPolicyArgs {
                bucket,
                action: Action::S3Action(S3Action::ListBucketAction),
                is_owner: false,
                account: "",
                groups: &None,
                conditions: &conditions,
                object: "",
            })
            .await
            .map_err(ApiError::from)?;

            let write_allowed = PolicySys::try_is_allowed(&BucketPolicyArgs {
                bucket,
                action: Action::S3Action(S3Action::PutObjectAction),
                is_owner: false,
                account: "",
                groups: &None,
                conditions: &conditions,
                object: "",
            })
            .await
            .map_err(ApiError::from)?;

            let get_object_allowed = PolicySys::try_is_allowed(&BucketPolicyArgs {
                bucket,
                action: Action::S3Action(S3Action::GetObjectAction),
                is_owner: false,
                account: "",
                groups: &None,
                conditions: &conditions,
                object: "*",
            })
            .await
            .map_err(ApiError::from)?;

            let policy_public = match metadata_sys::get_bucket_policy(bucket).await {
                Ok((cfg, _)) => bucket_policy_has_unconditional_public_grant(&cfg, bucket),
                Err(StorageError::ConfigNotFound) => return Err(rustfs_s3_types::s3_error!(NoSuchBucketPolicy)),
                Err(err) => return Err(ApiError::from(err).into()),
            };

            Ok(gateway_dto::GetBucketPolicyStatusOutput {
                policy_status: Some(gateway_dto::PolicyStatus {
                    is_public: Some(read_allowed || write_allowed || get_object_allowed || policy_public),
                }),
            })
        }
        .boxed()
    }

    pub(crate) async fn execute_put_bucket_policy(
        &self,
        envelope: RequestEnvelope,
        bucket: &str,
        policy: &str,
    ) -> rustfs_s3_types::S3Result<()> {
        async move {
            RequestEnvelope::audit_only_operation(envelope, S3Operation::PutBucketPolicy, StatusCode::NO_CONTENT, |envelope| {
                async move {
                    let expected_incarnation_id = bucket_config_mutation_incarnation(&envelope, bucket)?;
                    let request_context = envelope.request_context().cloned();

                    let Some(store) = self.object_store() else {
                        return Err(s3_error!(InternalError, "Not init"));
                    };

                    store
                        .get_bucket_info(bucket, &BucketOptions::default())
                        .await
                        .map_err(ApiError::from)?;

                    let policy = prepare_bucket_policy(policy)?;
                    if policy.is_public {
                        match metadata_sys::get_public_access_block_config(bucket).await {
                            Ok((config, _)) => {
                                if config.block_public_policy.unwrap_or(false) {
                                    return Err(s3_error!(AccessDenied, "Access Denied"));
                                }
                            }
                            Err(err) => {
                                if err != StorageError::ConfigNotFound {
                                    warn!(
                                        component = LOG_COMPONENT_APP,
                                        subsystem = LOG_SUBSYSTEM_BUCKET,
                                        event = "bucket_public_access_block_load_failed",
                                        bucket = %bucket,
                                        error = ?err,
                                        "Failed to load bucket public access block configuration"
                                    );
                                    return Err(ApiError::from(err).into());
                                }
                            }
                        }
                    }

                    update_bucket_config_for_incarnation(bucket, BUCKET_POLICY_CONFIG, policy.data, expected_incarnation_id)
                        .await
                        .map_err(ApiError::from)?;

                    publish_bucket_policy(bucket, Some(policy.document), None, request_context).await;

                    Ok(())
                }
                .boxed()
            })
            .await
        }
        .boxed()
        .await
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::app::bucket_usecase::test_support::owned_envelope;
    use http::Method;

    #[tokio::test]
    async fn execute_delete_bucket_policy_returns_internal_error_when_store_uninitialized() {
        let usecase = DefaultBucketUsecase::without_context();

        let err = usecase
            .execute_delete_bucket_policy(owned_envelope(Method::DELETE), "test-bucket")
            .await
            .unwrap_err();
        assert_eq!(err.code(), &rustfs_s3_types::S3ErrorCode::InternalError);
    }

    fn bucket(name: &str) -> rustfs_gateway_types::BucketName {
        rustfs_gateway_types::BucketName::new(name).expect("valid bucket name")
    }

    #[tokio::test]
    async fn execute_get_bucket_policy_returns_internal_error_when_store_uninitialized() {
        let input = gateway_dto::GetBucketPolicyInput {
            bucket: bucket("test-bucket"),
            ..Default::default()
        };
        let usecase = DefaultBucketUsecase::without_context();

        let err = usecase.execute_get_bucket_policy(input).await.unwrap_err();
        assert_eq!(err.code(), &rustfs_s3_types::S3ErrorCode::InternalError);
    }

    #[tokio::test]
    async fn execute_get_bucket_policy_status_returns_internal_error_when_store_uninitialized() {
        let input = gateway_dto::GetBucketPolicyStatusInput {
            bucket: bucket("test-bucket"),
            ..Default::default()
        };
        let usecase = DefaultBucketUsecase::without_context();

        let err = usecase
            .execute_get_bucket_policy_status(owned_envelope(Method::GET), input)
            .await
            .unwrap_err();
        assert_eq!(err.code(), &rustfs_s3_types::S3ErrorCode::InternalError);
    }

    #[tokio::test]
    async fn execute_put_bucket_policy_returns_internal_error_when_store_uninitialized() {
        let usecase = DefaultBucketUsecase::without_context();

        let err = usecase
            .execute_put_bucket_policy(owned_envelope(Method::PUT), "test-bucket", "{}")
            .await
            .unwrap_err();
        assert_eq!(err.code(), &rustfs_s3_types::S3ErrorCode::InternalError);
    }

    #[test]
    #[serial_test::serial]
    fn put_bucket_policy_stores_compatible_cors_actions_and_preserves_other_documents() {
        use crate::app::gating_test_env::{run_large_stack_test, shared_gating_ambient};

        run_large_stack_test("bucket-policy-cors", || async {
            let context = shared_gating_ambient().await;
            let name = format!("cors-policy-{}", uuid::Uuid::new_v4().simple());
            context
                .object_store()
                .make_bucket(&name, &MakeBucketOptions::default())
                .await
                .expect("create bucket");
            let usecase = DefaultBucketUsecase::with_context(Some(context));
            let resource = format!("arn:aws:s3:::{name}");
            let policy = serde_json::json!({
                "Version": "2012-10-17",
                "Statement": [
                    {"Effect": "Deny", "Principal": "*", "Action": "S3:pUtBucketCORS", "Resource": resource},
                    {"Effect": "Deny", "Principal": "*", "Action": "s3:DeleteBucketCORS", "Resource": resource}
                ]
            });
            let mut expected = policy.clone();
            expected["Statement"][0]["Action"] = serde_json::json!("s3:PutBucketCors");
            expected["Statement"][1]["Action"] = serde_json::json!("s3:DeleteBucketCors");
            let canonical = serde_json::to_string_pretty(&expected).expect("formatted policy");
            for input in [policy.to_string(), canonical.clone()] {
                usecase
                    .execute_put_bucket_policy(owned_envelope(Method::PUT), &name, &input)
                    .await
                    .expect("store CORS policy");
                let stored = metadata_sys::get_global_bucket_metadata_sys()
                    .expect("bucket metadata")
                    .read()
                    .await
                    .get_config_from_disk(&name)
                    .await
                    .expect("reload bucket metadata");
                assert_eq!(
                    serde_json::from_slice::<serde_json::Value>(&stored.policy_config_json).expect("policy JSON"),
                    expected
                );
                if input == canonical {
                    assert_eq!(stored.policy_config_json, canonical.as_bytes());
                }
            }
        });
    }

    #[test]
    #[serial_test::serial]
    fn malformed_bucket_policy_documents_are_reported_as_malformed_policy() {
        use crate::app::gating_test_env::{run_large_stack_test, shared_gating_ambient, shared_gating_ecstore};
        use crate::app::storage_api::test::contract::bucket::{BucketOperations as _, MakeBucketOptions};
        use rustfs_s3_types::S3ErrorCode;

        run_large_stack_test("put-bucket-policy-malformed", || async {
            let usecase = DefaultBucketUsecase::with_context(Some(shared_gating_ambient().await));
            let store = shared_gating_ecstore().await;
            let bucket = format!("policy-malformed-{}", uuid::Uuid::new_v4().simple());
            store
                .make_bucket(&bucket, &MakeBucketOptions::default())
                .await
                .expect("create the policy test bucket");

            // Invalid JSON, JSON that is not a policy object, and a policy with an
            // unsupported version must all report MalformedPolicy.
            for document in ["{", "[]", r#"{"Version":"2008-10-17","Statement":[]}"#] {
                let error = usecase
                    .execute_put_bucket_policy(owned_envelope(Method::PUT), &bucket, document)
                    .await
                    .expect_err("a malformed policy document must fail");
                assert_eq!(error.code(), &S3ErrorCode::MalformedPolicy, "document {document:?}");
            }

            assert!(
                matches!(metadata_sys::get_bucket_policy_raw(&bucket).await, Err(StorageError::ConfigNotFound)),
                "a rejected policy document must not be stored"
            );
        });
    }

    #[test]
    #[serial_test::serial]
    fn block_public_policy_rejects_anonymous_matching_principals() {
        use crate::app::gating_test_env::{run_large_stack_test, shared_gating_ambient};
        use crate::app::runtime_sources::ServerContextSlot;
        use crate::app::storage_api::owned_parity::authorize_bucket_config_mutation;
        use rustfs_credentials::Credentials;
        use rustfs_policy::policy::action::{Action, S3Action};

        run_large_stack_test("bucket-policy-block-public-principals", || async {
            let context = shared_gating_ambient().await;
            let store = context.object_store();
            let bucket_name = format!("block-public-policy-{}", uuid::Uuid::new_v4().simple());
            store
                .make_bucket(&bucket_name, &MakeBucketOptions::default())
                .await
                .expect("create bucket");

            metadata_sys::update(
                &bucket_name,
                BUCKET_PUBLIC_ACCESS_BLOCK_CONFIG,
                b"<PublicAccessBlockConfiguration><BlockPublicPolicy>true</BlockPublicPolicy></PublicAccessBlockConfiguration>"
                    .to_vec(),
            )
            .await
            .expect("seed public access block");

            let server = ServerContextSlot::new();
            assert!(server.install(Arc::clone(&context)));
            let usecase = DefaultBucketUsecase::with_context(Some(Arc::clone(&context)));

            let authorized_put_envelope = || async {
                let mut extensions = http::Extensions::new();
                extensions.insert(Arc::clone(&server));
                extensions.insert(ReqInfo {
                    cred: Some(Credentials {
                        access_key: "policy-test-owner".to_owned(),
                        ..Default::default()
                    }),
                    is_owner: true,
                    ..Default::default()
                });
                let mut envelope = RequestEnvelope::from_parts(
                    crate::app::RequestHead {
                        method: Method::PUT,
                        uri: format!("/{bucket_name}?policy").parse().expect("request URI"),
                        headers: http::HeaderMap::new(),
                        credentials: None,
                        region: None,
                        service: None,
                    },
                    extensions,
                );
                authorize_bucket_config_mutation(
                    &server,
                    &mut envelope,
                    &bucket_name,
                    Action::S3Action(S3Action::PutBucketPolicyAction),
                )
                .await
                .expect("owner authorization installs incarnation snapshot");
                envelope
            };

            for (label, principal_json) in [
                ("wildcard", r#"{"AWS":["*"]}"#),
                ("empty_array", r#"{"AWS":[""]}"#),
                ("empty_string", r#"{"AWS":""}"#),
                ("question_mark", r#"{"AWS":"?"}"#),
                ("leading_question_mark", r#"{"AWS":["?nobody"]}"#),
                ("mixed_named_and_empty", r#"{"AWS":["alice",""]}"#),
            ] {
                let policy = format!(
                    r#"{{"Version":"2012-10-17","Statement":[{{"Effect":"Allow","Principal":{principal_json},"Action":["s3:GetObject"],"Resource":["arn:aws:s3:::{bucket_name}/*"]}}]}}"#
                );
                let Err(err) = usecase
                    .execute_put_bucket_policy(authorized_put_envelope().await, &bucket_name, &policy)
                    .await
                else {
                    panic!("BlockPublicPolicy must reject {label} principal");
                };
                assert_eq!(
                    err.code(),
                    &rustfs_s3_types::S3ErrorCode::AccessDenied,
                    "expected AccessDenied for {label}"
                );
            }

            // A named principal Allow remains accepted under BlockPublicPolicy.
            let named_policy = format!(
                r#"{{"Version":"2012-10-17","Statement":[{{"Effect":"Allow","Principal":{{"AWS":["alice"]}},"Action":["s3:GetObject"],"Resource":["arn:aws:s3:::{bucket_name}/*"]}}]}}"#
            );
            usecase
                .execute_put_bucket_policy(authorized_put_envelope().await, &bucket_name, &named_policy)
                .await
                .expect("named principal policy should be accepted");

            // GHSA-c2r5-r25m-h37c: an unsupported identity must not replace a working policy.
            let previous = metadata_sys::get_bucket_policy_raw(&bucket_name)
                .await
                .expect("stored policy")
                .0;
            for principal in [
                r#"{"AWS":"arn:aws:iam::123456789012:user/alice"}"#,
                r#"{"AWS":["alice","arn:aws:iam::123456789012:root"]}"#,
                r#"{"AWS":"arn:aws:iam::*:user/alice"}"#,
            ] {
                for effect in ["Allow", "Deny"] {
                    let policy = format!(
                        r#"{{"Version":"2012-10-17","Statement":[{{"Effect":"{effect}","Principal":{principal},"Action":"s3:GetObject","Resource":"arn:aws:s3:::{bucket_name}/*"}}]}}"#
                    );
                    let error = usecase
                        .execute_put_bucket_policy(authorized_put_envelope().await, &bucket_name, &policy)
                        .await
                        .expect_err("IAM ARNs do not identify a local access key");
                    assert_eq!(error.code(), &rustfs_s3_types::S3ErrorCode::MalformedPolicy);
                }
            }
            assert_eq!(
                metadata_sys::get_bucket_policy_raw(&bucket_name)
                    .await
                    .expect("original policy")
                    .0,
                previous
            );

            // A Deny statement with an empty principal is not a public grant.
            let deny_policy = format!(
                r#"{{"Version":"2012-10-17","Statement":[{{"Effect":"Deny","Principal":{{"AWS":[""]}},"Action":["s3:GetObject"],"Resource":["arn:aws:s3:::{bucket_name}/*"]}}]}}"#
            );
            usecase
                .execute_put_bucket_policy(authorized_put_envelope().await, &bucket_name, &deny_policy)
                .await
                .expect("Deny statement should not be rejected as a public grant");

            let status_bucket = format!("policy-status-public-{}", uuid::Uuid::new_v4().simple());
            store
                .make_bucket(&status_bucket, &MakeBucketOptions::default())
                .await
                .expect("create status bucket");
            for (label, principal_json, effect, action, suffix, expected_public) in [
                ("empty_principal", r#"{"AWS":[""]}"#, "Allow", "s3:ListBucket", "", true),
                ("leading_question_mark", r#"{"AWS":["?nobody"]}"#, "Allow", "s3:ListBucket", "", true),
                ("named_principal", r#"{"AWS":["alice"]}"#, "Allow", "s3:ListBucket", "", false),
                ("public_object_read", r#""*""#, "Allow", "s3:GetObject", "/*", true),
                ("public_object_prefix", r#""*""#, "Allow", "s3:GetObjectTagging", "/public/*", true),
                ("private_object_read", r#"{"AWS":["alice"]}"#, "Allow", "s3:GetObject", "/*", false),
                ("object_deny_only", r#""*""#, "Deny", "s3:GetObject", "/*", false),
            ] {
                let policy = format!(
                    r#"{{"Version":"2012-10-17","Statement":[{{"Effect":"{effect}","Principal":{principal_json},"Action":"{action}","Resource":"arn:aws:s3:::{status_bucket}{suffix}"}}]}}"#
                );
                metadata_sys::update(&status_bucket, BUCKET_POLICY_CONFIG, policy.into_bytes())
                    .await
                    .expect("seed bucket policy");
                let output = usecase
                    .execute_get_bucket_policy_status(
                        owned_envelope(Method::GET),
                        gateway_dto::GetBucketPolicyStatusInput {
                            bucket: bucket(&status_bucket),
                            ..Default::default()
                        },
                    )
                    .await
                    .expect("get bucket policy status");
                assert_eq!(
                    output.policy_status.and_then(|status| status.is_public),
                    Some(expected_public),
                    "unexpected policy status for {label}"
                );
            }

            for (label, policy, expected_public) in [
                (
                    "public_get_object_with_unconditional_deny_star",
                    format!(
                        r#"{{"Version":"2012-10-17","Statement":[{{"Effect":"Allow","Principal":"*","Action":"s3:GetObject","Resource":"arn:aws:s3:::{status_bucket}/*"}},{{"Effect":"Deny","Principal":"*","Action":"*","Resource":"arn:aws:s3:::{status_bucket}/*"}}]}}"#
                    ),
                    false,
                ),
                (
                    "public_get_object_with_unconditional_deny_s3_star",
                    format!(
                        r#"{{"Version":"2012-10-17","Statement":[{{"Effect":"Allow","Principal":"*","Action":"s3:GetObject","Resource":"arn:aws:s3:::{status_bucket}/*"}},{{"Effect":"Deny","Principal":"*","Action":"s3:*","Resource":"arn:aws:s3:::{status_bucket}/*"}}]}}"#
                    ),
                    false,
                ),
                (
                    "public_get_object_with_narrow_prefix_deny",
                    format!(
                        r#"{{"Version":"2012-10-17","Statement":[{{"Effect":"Allow","Principal":"*","Action":"s3:GetObject","Resource":"arn:aws:s3:::{status_bucket}/*"}},{{"Effect":"Deny","Principal":"*","Action":"*","Resource":"arn:aws:s3:::{status_bucket}/private/*"}}]}}"#
                    ),
                    true,
                ),
                (
                    "public_prefix_tagging_with_disjoint_prefix_deny",
                    format!(
                        r#"{{"Version":"2012-10-17","Statement":[{{"Effect":"Allow","Principal":"*","Action":"s3:GetObjectTagging","Resource":"arn:aws:s3:::{status_bucket}/public/*"}},{{"Effect":"Deny","Principal":"*","Action":"*","Resource":"arn:aws:s3:::{status_bucket}/private/*"}}]}}"#
                    ),
                    true,
                ),
                (
                    "public_list_bucket_with_object_only_deny",
                    format!(
                        r#"{{"Version":"2012-10-17","Statement":[{{"Effect":"Allow","Principal":"*","Action":"s3:ListBucket","Resource":"arn:aws:s3:::{status_bucket}"}},{{"Effect":"Deny","Principal":"*","Action":"*","Resource":"arn:aws:s3:::{status_bucket}/*"}}]}}"#
                    ),
                    true,
                ),
                (
                    "public_list_bucket_with_bucket_deny",
                    format!(
                        r#"{{"Version":"2012-10-17","Statement":[{{"Effect":"Allow","Principal":"*","Action":"s3:ListBucket","Resource":"arn:aws:s3:::{status_bucket}"}},{{"Effect":"Deny","Principal":"*","Action":"*","Resource":"arn:aws:s3:::{status_bucket}"}}]}}"#
                    ),
                    false,
                ),
            ] {
                metadata_sys::update(&status_bucket, BUCKET_POLICY_CONFIG, policy.into_bytes())
                    .await
                    .expect("seed bucket policy");
                let output = usecase
                    .execute_get_bucket_policy_status(
                        owned_envelope(Method::GET),
                        gateway_dto::GetBucketPolicyStatusInput {
                            bucket: bucket(&status_bucket),
                            ..Default::default()
                        },
                    )
                    .await
                    .expect("get bucket policy status");
                assert_eq!(
                    output.policy_status.and_then(|status| status.is_public),
                    Some(expected_public),
                    "unexpected policy status for {label}"
                );
            }
        });
    }

    #[test]
    fn bucket_policy_unconditional_public_grant_respects_deny_action_and_resource_coverage() {
        for (label, policy_json, expected_public) in [
            (
                "public_get_object_denied_by_star_action_all_objects",
                r#"{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Principal":"*","Action":"s3:GetObject","Resource":"arn:aws:s3:::bucket/*"},{"Effect":"Deny","Principal":"*","Action":"*","Resource":"arn:aws:s3:::bucket/*"}]}"#,
                false,
            ),
            (
                "public_get_object_denied_by_s3_star_action_all_objects",
                r#"{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Principal":"*","Action":"s3:GetObject","Resource":"arn:aws:s3:::bucket/*"},{"Effect":"Deny","Principal":"*","Action":"s3:*","Resource":"arn:aws:s3:::bucket/*"}]}"#,
                false,
            ),
            (
                "public_get_object_denied_by_exact_action_all_objects",
                r#"{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Principal":"*","Action":"s3:GetObject","Resource":"arn:aws:s3:::bucket/*"},{"Effect":"Deny","Principal":"*","Action":"s3:GetObject","Resource":"arn:aws:s3:::bucket/*"}]}"#,
                false,
            ),
            (
                "public_get_object_with_narrow_private_prefix_deny_stays_public",
                r#"{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Principal":"*","Action":"s3:GetObject","Resource":"arn:aws:s3:::bucket/*"},{"Effect":"Deny","Principal":"*","Action":"*","Resource":"arn:aws:s3:::bucket/private/*"}]}"#,
                true,
            ),
            (
                "public_prefix_allow_with_disjoint_prefix_deny_stays_public",
                r#"{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Principal":"*","Action":"s3:GetObjectTagging","Resource":"arn:aws:s3:::bucket/public/*"},{"Effect":"Deny","Principal":"*","Action":"*","Resource":"arn:aws:s3:::bucket/private/*"}]}"#,
                true,
            ),
            (
                "public_list_bucket_with_object_only_deny_stays_public",
                r#"{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Principal":"*","Action":"s3:ListBucket","Resource":"arn:aws:s3:::bucket"},{"Effect":"Deny","Principal":"*","Action":"*","Resource":"arn:aws:s3:::bucket/*"}]}"#,
                true,
            ),
            (
                "public_list_bucket_denied_on_bucket_resource",
                r#"{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Principal":"*","Action":"s3:ListBucket","Resource":"arn:aws:s3:::bucket"},{"Effect":"Deny","Principal":"*","Action":"*","Resource":"arn:aws:s3:::bucket"}]}"#,
                false,
            ),
            (
                "public_multi_action_with_partial_action_deny_stays_public",
                r#"{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Principal":"*","Action":["s3:GetObject","s3:PutObject"],"Resource":"arn:aws:s3:::bucket/*"},{"Effect":"Deny","Principal":"*","Action":"s3:GetObject","Resource":"arn:aws:s3:::bucket/*"}]}"#,
                true,
            ),
            (
                "public_allow_with_conditional_deny_stays_public",
                r#"{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Principal":"*","Action":"s3:GetObject","Resource":"arn:aws:s3:::bucket/*"},{"Effect":"Deny","Principal":"*","Action":"*","Resource":"arn:aws:s3:::bucket/*","Condition":{"Bool":{"aws:SecureTransport":"false"}}}]}"#,
                true,
            ),
        ] {
            let cfg: BucketPolicy = serde_json::from_str(policy_json).expect("valid policy fixture");
            assert_eq!(
                bucket_policy_has_unconditional_public_grant(&cfg, "bucket"),
                expected_public,
                "unexpected policy public grant verdict for {label}"
            );
        }
    }
}
