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

//! Systematic HTTP e2e for the admin IAM management surface (backlog#1154
//! peri-2, first batch): the full user / canned-policy / service-account CRUD
//! lifecycle over real signed HTTP against a real binary, plus a non-admin
//! denial probe for every management endpoint (reusing the sec-4 assertion
//! pattern — the authorization gate itself is pinned by `admin_auth_test`).
//!
//! Before this suite the ~40 admin handler modules only had helper-level unit
//! tests; no test proved that `mc admin user add` style flows work end to end
//! (create -> attach policy -> the credential actually gains S3 access ->
//! service account inherits it -> deletion revokes it).
//!
//! Later batches tracked on backlog#1154: config get/set, info, pools status,
//! group lifecycle, import/export IAM.

use crate::common::{
    RustFSTestEnvironment, admin_ok, admin_request, admin_request_with_session_token, build_test_sts_client, init_logging,
    set_user_policies,
};
use aws_sdk_s3::config::{Credentials, Region};
use aws_sdk_s3::error::ProvideErrorMetadata;
use aws_sdk_s3::primitives::ByteStream;
use aws_sdk_s3::{Client, Config};
use reqwest::StatusCode;
use serde_json::{Value, json};
use std::error::Error;
use tokio::time::{Duration, sleep};

type TestResult = Result<(), Box<dyn Error + Send + Sync>>;

fn build_s3_client(url: &str, access_key: &str, secret_key: &str) -> Client {
    let config = Config::builder()
        .credentials_provider(Credentials::new(access_key, secret_key, None, None, "e2e-admin-crud"))
        .region(Region::new("us-east-1"))
        .endpoint_url(url)
        .force_path_style(true)
        .behavior_version_latest()
        .build();
    Client::from_conf(config)
}

/// Retries an S3 PUT until IAM propagation makes it succeed (bounded).
async fn wait_for_s3_put(client: &Client, bucket: &str, key: &str, within: Duration) -> TestResult {
    let deadline = tokio::time::Instant::now() + within;
    loop {
        match client
            .put_object()
            .bucket(bucket)
            .key(key)
            .body(ByteStream::from_static(b"peri-2 probe"))
            .send()
            .await
        {
            Ok(_) => return Ok(()),
            Err(err) => {
                if tokio::time::Instant::now() >= deadline {
                    return Err(format!("PUT {bucket}/{key} never succeeded: {err:?}").into());
                }
            }
        }
        sleep(Duration::from_millis(500)).await;
    }
}

/// A canned policy granting full S3 access to one bucket.
fn bucket_rw_policy(bucket: &str) -> String {
    serde_json::json!({
        "Version": "2012-10-17",
        "Statement": [{
            "Effect": "Allow",
            "Action": ["s3:*"],
            "Resource": [
                format!("arn:aws:s3:::{bucket}"),
                format!("arn:aws:s3:::{bucket}/*")
            ]
        }]
    })
    .to_string()
}

async fn create_user(env: &RustFSTestEnvironment, user: &str, secret: &str) -> TestResult {
    let response = admin_ok(
        env,
        http::Method::POST,
        &format!("/rustfs/admin/v5/users?userId={user}"),
        Some(json!({"secretKey":secret}).to_string()),
    )
    .await?;
    assert_eq!(serde_json::from_str::<Value>(&response)?["name"], format!("users/{user}"));
    Ok(())
}

async fn create_policy(env: &RustFSTestEnvironment, name: &str, document: Value) -> TestResult {
    let body = admin_ok(
        env,
        http::Method::POST,
        &format!("/rustfs/admin/v5/policies?policyId={name}"),
        Some(json!({"document":document}).to_string()),
    )
    .await?;
    assert_eq!(serde_json::from_str::<Value>(&body)?["name"], format!("policies/{name}"));
    Ok(())
}

async fn resource(env: &RustFSTestEnvironment, name: &str) -> Result<Value, Box<dyn Error + Send + Sync>> {
    let body = admin_ok(env, http::Method::GET, &format!("/rustfs/admin/v5/{name}"), None).await?;
    let current: Value = serde_json::from_str(&body)?;
    assert_eq!(current["name"], name.split('?').next().unwrap());
    Ok(current)
}

fn etag(current: &Value) -> Result<&str, Box<dyn Error + Send + Sync>> {
    current["etag"]
        .as_str()
        .filter(|v| !v.is_empty())
        .ok_or_else(|| "missing resource revision".into())
}

async fn delete(env: &RustFSTestEnvironment, current: &Value) -> TestResult {
    let name = current["name"].as_str().ok_or("missing resource name")?;
    admin_ok(
        env,
        http::Method::DELETE,
        &format!("/rustfs/admin/v5/{name}?etag={}", urlencoding::encode(etag(current)?)),
        None,
    )
    .await?;
    Ok(())
}

async fn create_user_with_service_account_update_policy(
    env: &RustFSTestEnvironment,
    user: &str,
    secret: &str,
    policy: &str,
) -> TestResult {
    create_user(env, user, secret).await?;
    create_policy(
        env,
        policy,
        json!({
            "Version":"2012-10-17",
            "Statement":[
                {"Effect":"Allow","Action":["admin:UpdateServiceAccount"]},
                {"Effect":"Allow","Action":["sts:AssumeRole"],"Resource":["arn:aws:s3:::*"]}
            ]
        }),
    )
    .await?;
    set_user_policies(env, user, &[policy]).await
}

async fn create_service_account_for(
    env: &RustFSTestEnvironment,
    parent: &str,
) -> Result<(String, String), Box<dyn Error + Send + Sync>> {
    let response = admin_ok(
        env,
        http::Method::POST,
        "/rustfs/admin/v5/serviceAccounts:issue",
        Some(json!({"parent":format!("users/{parent}")}).to_string()),
    )
    .await?;
    service_account_keys(&response)
}

fn service_account_keys(response: &str) -> Result<(String, String), Box<dyn Error + Send + Sync>> {
    let response: serde_json::Value = serde_json::from_str(response)?;
    let access_key = response["serviceAccount"]["accessKey"]
        .as_str()
        .ok_or("service account response should contain serviceAccount.accessKey")?
        .to_owned();
    let secret_key = response["secretKey"]
        .as_str()
        .ok_or("service account response should contain secretKey")?
        .to_owned();
    Ok((access_key, secret_key))
}

async fn assert_admin_status(
    env: &RustFSTestEnvironment,
    credentials: (&str, &str, Option<&str>),
    target: &str,
    change: Value,
    expected: StatusCode,
    context: &str,
) -> TestResult {
    let name = format!("serviceAccounts/{target}");
    let current = resource(env, &name).await?;
    let (method, path, body) = if let Some(secret) = change.get("newSecretKey") {
        (
            http::Method::POST,
            format!("/rustfs/admin/v5/{name}:rotateSecret"),
            json!({"etag":etag(&current)?,"newSecretKey":secret}),
        )
    } else {
        let mask = change
            .as_object()
            .ok_or("expected update")?
            .keys()
            .cloned()
            .collect::<Vec<_>>()
            .join(",");
        let mut body = change;
        body["name"] = json!(name);
        body["etag"] = json!(etag(&current)?);
        (http::Method::PATCH, format!("/rustfs/admin/v5/{name}?updateMask={mask}"), body)
    };
    let (access_key, secret_key, session_token) = credentials;
    let (status, response) = admin_request_with_session_token(
        &env.management_url()?,
        method,
        &path,
        Some(body.to_string()),
        access_key,
        secret_key,
        session_token,
    )
    .await?;
    assert_eq!(status, expected, "{context}");
    if expected == StatusCode::FORBIDDEN {
        assert_eq!(
            serde_json::from_str::<Value>(&response)?["error"]["status"],
            "PERMISSION_DENIED",
            "{context}"
        );
        assert_eq!(resource(env, &name).await?, current, "denied mutation changed account");
    }
    Ok(())
}

#[tokio::test]
async fn test_update_service_account_enforces_owner_and_parent_scope() -> TestResult {
    init_logging();

    let mut env = RustFSTestEnvironment::new_with_management().await?;
    env.start_rustfs_server(vec![]).await?;

    let parent = "updateparent";
    let parent_secret = "updateparentsecret";
    let outsider = "updateoutsider";
    let outsider_secret = "updateoutsidersecret";
    let ordinary = "updateordinary";
    let ordinary_secret = "updateordinarysecret";
    create_user_with_service_account_update_policy(&env, parent, parent_secret, "update-parent-policy").await?;
    create_user_with_service_account_update_policy(&env, outsider, outsider_secret, "update-outsider-policy").await?;
    set_user_policies(&env, outsider, &["consoleAdmin", "update-outsider-policy"]).await?;
    create_user(&env, ordinary, ordinary_secret).await?;

    let (target_access_key, _) = create_service_account_for(&env, parent).await?;
    assert_admin_status(
        &env,
        (&env.access_key, &env.secret_key, None),
        &target_access_key,
        json!({"enabled":true}),
        StatusCode::OK,
        "root no-op update across parents must succeed",
    )
    .await?;

    let custom_policy = serde_json::json!({
        "Version": "2012-10-17",
        "Statement": [{
            "Effect": "Allow",
            "Action": ["s3:GetObject"],
            "Resource": ["arn:aws:s3:::update-scope/*"]
        }]
    });
    assert_admin_status(
        &env,
        (&env.access_key, &env.secret_key, None),
        &target_access_key,
        json!({"policy":custom_policy}),
        StatusCode::OK,
        "root implied-to-custom update across parents must succeed",
    )
    .await?;

    assert_admin_status(
        &env,
        (parent, parent_secret, None),
        &target_access_key,
        json!({"description":"updated by parent"}),
        StatusCode::OK,
        "parent with UpdateServiceAccount may update its own service account",
    )
    .await?;

    let (derived_access_key, derived_secret_key) = create_service_account_for(&env, outsider).await?;
    let assumed = build_test_sts_client(&env.url, outsider, outsider_secret, None, "e2e-admin-update-service-account")
        .assume_role()
        .role_arn("arn:aws:iam::123456789012:role/update-service-account")
        .role_session_name("update-service-account-scope")
        .send()
        .await?;
    let temporary = assumed
        .credentials()
        .ok_or("AssumeRole response should contain credentials")?;
    for credentials in [
        (ordinary, ordinary_secret, None),
        (outsider, outsider_secret, None),
        (&derived_access_key, &derived_secret_key, None),
        (temporary.access_key_id(), temporary.secret_access_key(), Some(temporary.session_token())),
    ] {
        for change in [
            json!({"newSecretKey":"cross-parent-takeover-secret"}),
            json!({"description":"cross-parent takeover"}),
        ] {
            assert_admin_status(
                &env,
                credentials,
                &target_access_key,
                change,
                StatusCode::FORBIDDEN,
                "cross-parent update must fail",
            )
            .await?;
        }
    }
    let info = resource(&env, &format!("serviceAccounts/{target_access_key}")).await?;
    assert_eq!(
        info["impliedPolicy"].as_bool(),
        Some(false),
        "root update must replace the implied policy with a custom policy"
    );
    assert!(
        info["policy"]["Statement"].to_string().contains("s3:GetObject"),
        "custom policy must round-trip through the handler: {info}"
    );
    assert_eq!(
        info["description"].as_str(),
        Some("updated by parent"),
        "denied takeover attempts must not mutate target"
    );

    let (missing_status, missing_body) = admin_request(
        &env.management_url()?,
        http::Method::PATCH,
        "/rustfs/admin/v5/serviceAccounts/missing-service-account?updateMask=enabled",
        Some(json!({"name":"serviceAccounts/missing-service-account","enabled":true,"etag":etag(&info)?}).to_string()),
        &env.access_key,
        &env.secret_key,
    )
    .await?;
    assert_eq!(missing_status, StatusCode::NOT_FOUND, "missing target must fail closed: {missing_body}");
    assert!(
        serde_json::from_str::<Value>(&missing_body)?["error"]["status"] == "NOT_FOUND",
        "missing target must preserve the lookup error: {missing_body}"
    );

    env.stop_server();
    Ok(())
}

#[tokio::test]
async fn test_delegated_service_account_creation_through_console_sessions() -> TestResult {
    init_logging();
    let mut env = RustFSTestEnvironment::new_with_management().await?;
    env.start_rustfs_server_without_cleanup(vec![]).await?;
    let bucket = "delegated-backups";
    let target = "backup-user";
    let operator = "backup-operator";
    let operator_secret = "operatorSecret123";
    let wildcard_admin = "backup-admin";
    let wildcard_secret = "adminSecret123";
    let s3 = env.create_s3_client();
    s3.create_bucket().bucket(bucket).send().await?;
    let management_url = env.management_url()?;
    for (name, secret) in [
        (target, "backupSecret123"),
        (operator, operator_secret),
        (wildcard_admin, wildcard_secret),
        ("other-user", "otherUserSecret123"),
    ] {
        create_user(&env, name, secret).await?;
    }
    let delegation = serde_json::json!({
        "Version":"2012-10-17",
        "Statement":[
            {"Effect":"Allow","Action":"admin:CreateServiceAccount"},
            {"Effect":"Allow","Action":"sts:AssumeRole","Resource":"arn:aws:s3:::*"},
            {"Effect":"Allow","Action":"admin:CreateServiceAccountForUser","Condition":{"StringEquals":{"svc:TargetUser":target}}}
        ]
    });
    let wildcard = serde_json::json!({
        "Version":"2012-10-17",
        "Statement":[
            {"Effect":"Allow","Action":"admin:*"},
            {"Effect":"Allow","Action":"sts:AssumeRole","Resource":"arn:aws:s3:::*"}
        ]
    });
    for (user, name, policy) in [
        (wildcard_admin, "backup-admin-wildcard", wildcard),
        (target, "backup-writer", serde_json::from_str(&bucket_rw_policy(bucket))?),
        (operator, "backup-key-manager", delegation),
    ] {
        create_policy(&env, name, policy).await?;
        set_user_policies(&env, user, &[name]).await?;
    }
    for (name, secret) in [
        (operator, operator_secret),
        (wildcard_admin, wildcard_secret),
        (env.access_key.as_str(), env.secret_key.as_str()),
    ] {
        let session = build_test_sts_client(&env.url, name, secret, None, "delegated-create")
            .assume_role()
            .role_arn("arn:aws:iam::123456789012:role/console")
            .role_session_name("console")
            .send()
            .await?;
        let caller = session.credentials().ok_or("missing console session")?;
        let create = |user: &str| {
            admin_request_with_session_token(
                &management_url,
                http::Method::POST,
                "/rustfs/admin/v5/serviceAccounts:issue",
                Some(json!({"parent":format!("users/{user}")}).to_string()),
                caller.access_key_id(),
                caller.secret_access_key(),
                Some(caller.session_token()),
            )
        };
        let (status, response) = create(target).await?;
        assert_eq!(status, StatusCode::OK, "create for target as {name}");
        let (key, secret) = service_account_keys(&response)?;
        let client = build_s3_client(&env.url, &key, &secret);
        wait_for_s3_put(&client, bucket, "backup", Duration::from_secs(10)).await?;
        let denied = client
            .create_bucket()
            .bucket("outside-backup-policy")
            .send()
            .await
            .expect_err("target cannot create unrelated buckets");
        assert_eq!(denied.as_service_error().and_then(|e| e.code()), Some("AccessDenied"));
        if name != env.access_key {
            let (status, _) = create(&env.access_key).await?;
            assert_eq!(status, StatusCode::FORBIDDEN, "delegated targets exclude root");
        }
        if name == operator {
            let (status, _) = create("other-user").await?;
            assert_eq!(status, StatusCode::FORBIDDEN, "outside delegated target");
        }
    }
    let restricted = build_test_sts_client(&env.url, &env.access_key, &env.secret_key, None, "restricted-root")
        .assume_role()
        .role_arn("arn:aws:iam::123456789012:role/console")
        .role_session_name("restricted-console")
        .policy(r#"{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":"admin:CreateServiceAccount"}]}"#)
        .send()
        .await?;
    let caller = restricted.credentials().ok_or("missing restricted root session")?;
    let (status, _) = admin_request_with_session_token(
        &management_url,
        http::Method::POST,
        "/rustfs/admin/v5/serviceAccounts:issue",
        Some(json!({"parent":format!("users/{target}")}).to_string()),
        caller.access_key_id(),
        caller.secret_access_key(),
        Some(caller.session_token()),
    )
    .await?;
    assert_eq!(status, StatusCode::FORBIDDEN, "restricted root session requires delegated permission");
    Ok(())
}

/// Full user -> policy -> service-account lifecycle, proving each management
/// call takes effect on the data plane, not just that the endpoint answers 200.
#[tokio::test]
async fn test_admin_user_policy_service_account_crud_lifecycle() -> TestResult {
    init_logging();

    let mut env = RustFSTestEnvironment::new_with_management().await?;
    env.start_rustfs_server(vec![]).await?;

    let bucket = "peri2-crud";
    let user = "peri2user";
    let user_secret = "peri2usersecret";
    let policy = "peri2-rw";

    let root_client = env.create_s3_client();
    root_client.create_bucket().bucket(bucket).send().await?;

    create_policy(&env, policy, serde_json::from_str(&bucket_rw_policy(bucket))?).await?;
    let info = resource(&env, &format!("policies/{policy}")).await?;
    assert!(info["document"]["Statement"].to_string().contains("s3:*"), "policy must round-trip");
    let listed = admin_ok(&env, http::Method::GET, "/rustfs/admin/v5/policies", None).await?;
    let listed: Value = serde_json::from_str(&listed)?;
    assert!(
        listed["policies"]
            .as_array()
            .ok_or("expected policies")?
            .iter()
            .any(|p| p["name"] == format!("policies/{policy}"))
    );
    create_user(&env, user, user_secret).await?;
    let users = admin_ok(&env, http::Method::GET, "/rustfs/admin/v5/users", None).await?;
    let users: Value = serde_json::from_str(&users)?;
    assert!(
        users["users"]
            .as_array()
            .ok_or("expected users")?
            .iter()
            .any(|u| u["accessKey"] == user)
    );
    let user_info = resource(&env, &format!("users/{user}")).await?;
    assert_eq!(user_info["status"], "ENABLED");

    // The fresh user is authenticatable but unauthorized for the bucket.
    let user_client = build_s3_client(&env.url, user, user_secret);
    let denied = user_client
        .put_object()
        .bucket(bucket)
        .key("before-attach")
        .body(ByteStream::from_static(b"x"))
        .send()
        .await
        .expect_err("user without a policy must not be able to write to the bucket");
    assert_eq!(
        denied.as_service_error().and_then(ProvideErrorMetadata::code),
        Some("AccessDenied"),
        "user without a policy must receive AccessDenied: {denied:?}"
    );

    // --- attach policy: the credential actually gains S3 access -----------------
    set_user_policies(&env, user, &[policy]).await?;
    wait_for_s3_put(&user_client, bucket, "after-attach.txt", Duration::from_secs(10)).await?;
    let user_info = resource(&env, &format!("users/{user}?view=DETAIL")).await?;
    assert_eq!(user_info["policies"], json!([format!("policies/{policy}")]));
    let (sa_ak, sa_sk) = create_service_account_for(&env, user).await?;
    let sa_client = build_s3_client(&env.url, &sa_ak, &sa_sk);
    wait_for_s3_put(&sa_client, bucket, "via-service-account.txt", Duration::from_secs(10)).await?;

    let sa_info = resource(&env, &format!("serviceAccounts/{sa_ak}")).await?;
    assert_eq!(sa_info["parent"], format!("users/{user}"));
    let listed = admin_ok(
        &env,
        http::Method::GET,
        &format!("/rustfs/admin/v5/serviceAccounts?parent=users%2F{user}"),
        None,
    )
    .await?;
    let listed: Value = serde_json::from_str(&listed)?;
    assert!(
        listed["serviceAccounts"]
            .as_array()
            .ok_or("expected service accounts")?
            .iter()
            .any(|v| v["accessKey"] == sa_ak)
    );
    delete(&env, &sa_info).await?;
    let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
    loop {
        let revoked = sa_client
            .put_object()
            .bucket(bucket)
            .key("after-sa-delete")
            .body(ByteStream::from_static(b"x"))
            .send()
            .await;
        match revoked {
            Ok(_) if tokio::time::Instant::now() >= deadline => {
                return Err("deleted service account credential still works".into());
            }
            Ok(_) => sleep(Duration::from_millis(500)).await,
            Err(error) => {
                let code = error.as_service_error().and_then(ProvideErrorMetadata::code);
                if matches!(code, Some("AccessDenied" | "InvalidAccessKeyId")) {
                    break;
                }
                return Err(format!("deleted service account must fail with an authorization error, got {error:?}").into());
            }
        }
    }

    // Disable then remove the user; the credential must stop working.
    let current = resource(&env, &format!("users/{user}")).await?;
    admin_ok(
        &env,
        http::Method::POST,
        &format!("/rustfs/admin/v5/users/{user}:disable"),
        Some(json!({"etag":etag(&current)?}).to_string()),
    )
    .await?;
    let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
    loop {
        let disabled = user_client
            .put_object()
            .bucket(bucket)
            .key("after-disable")
            .body(ByteStream::from_static(b"x"))
            .send()
            .await;
        match disabled {
            Ok(_) if tokio::time::Instant::now() >= deadline => {
                return Err("disabled user credential still works".into());
            }
            Ok(_) => sleep(Duration::from_millis(500)).await,
            Err(error) => {
                let code = error.as_service_error().and_then(ProvideErrorMetadata::code);
                if matches!(code, Some("AccessDenied" | "InvalidAccessKeyId")) {
                    break;
                }
                return Err(format!("disabled user must fail with an authorization error, got {error:?}").into());
            }
        }
    }

    let disabled = resource(&env, &format!("users/{user}")).await?;
    assert_eq!(disabled["status"], "DISABLED");
    // V5 rejects deletion while policies are still attached.
    crate::common::set_user_policies(&env, user, &[]).await?;
    let unbound = resource(&env, &format!("users/{user}")).await?;
    assert_eq!(unbound["status"], "DISABLED");
    delete(&env, &unbound).await?;
    let users = admin_ok(&env, http::Method::GET, "/rustfs/admin/v5/users", None).await?;
    assert!(!users.contains(user), "deleted user must disappear");
    delete(&env, &info).await?;
    let (status, _) = admin_request(
        &env.management_url()?,
        http::Method::GET,
        &format!("/rustfs/admin/v5/policies/{policy}"),
        None,
        &env.access_key,
        &env.secret_key,
    )
    .await?;
    assert_eq!(status, StatusCode::NOT_FOUND);

    env.stop_server();
    Ok(())
}

/// Every management endpoint in the first batch must deny an authenticated but
/// non-admin credential with 403 PERMISSION_DENIED (sec-4 assertion pattern; the
/// gate implementation itself is owned by sec-4 / admin_auth_test).
#[tokio::test]
async fn test_admin_iam_endpoints_deny_non_admin_credential() -> TestResult {
    init_logging();

    let mut env = RustFSTestEnvironment::new_with_management().await?;
    env.start_rustfs_server(vec![]).await?;

    let limited = "peri2limited";
    let limited_secret = "peri2limitedsecret";
    let other = "peri2other";
    for (user, secret) in [(limited, limited_secret), (other, "peri2othersecret")] {
        create_user(&env, user, secret).await?;
    }

    // Use real revisions from the administrator so denial is independent of input validation.
    let other_user = resource(&env, &format!("users/{other}?view=DETAIL")).await?;
    let existing = "peri2fixture";
    let document: Value = serde_json::from_str(&bucket_rw_policy("peri2-probe"))?;
    create_policy(&env, existing, document.clone()).await?;
    let policy = resource(&env, &format!("policies/{existing}")).await?;
    let probes = vec![
        (
            http::Method::POST,
            "/rustfs/admin/v5/accessKeys:revokeSessions".into(),
            Some(json!({"provider":"builtin","parent":other}).to_string()),
        ),
        (
            http::Method::POST,
            "/rustfs/admin/v5/users?userId=peri2evil".into(),
            Some(json!({"secretKey":"evilsecret123"}).to_string()),
        ),
        (http::Method::GET, "/rustfs/admin/v5/users".into(), None),
        (http::Method::GET, format!("/rustfs/admin/v5/users/{other}"), None),
        (
            http::Method::POST,
            format!("/rustfs/admin/v5/users/{other}:disable"),
            Some(json!({"etag":etag(&other_user)?}).to_string()),
        ),
        (
            http::Method::DELETE,
            format!("/rustfs/admin/v5/users/{other}?etag={}", urlencoding::encode(etag(&other_user)?)),
            None,
        ),
        (
            http::Method::POST,
            "/rustfs/admin/v5/policies?policyId=peri2evilpolicy".into(),
            Some(json!({"document":document}).to_string()),
        ),
        (http::Method::GET, "/rustfs/admin/v5/policies".into(), None),
        (http::Method::GET, format!("/rustfs/admin/v5/policies/{existing}"), None),
        (
            http::Method::DELETE,
            format!("/rustfs/admin/v5/policies/{existing}?etag={}", urlencoding::encode(etag(&policy)?)),
            None,
        ),
        (
            http::Method::POST,
            format!("/rustfs/admin/v5/users/{other}:setAccess"),
            Some(json!({"policies":["policies/readwrite"],"etag":other_user["accessEtag"]}).to_string()),
        ),
    ];
    for (method, path, body) in probes {
        let (status, text) = admin_request(&env.management_url()?, method.clone(), &path, body, limited, limited_secret).await?;
        assert_eq!(
            status,
            StatusCode::FORBIDDEN,
            "non-admin credential must get 403 on {method} {path}, got {status}: {text}"
        );
        assert_eq!(
            serde_json::from_str::<Value>(&text)?["error"]["status"],
            "PERMISSION_DENIED",
            "{method} {path}"
        );
    }

    env.stop_server();
    Ok(())
}

/// Preserve the madmin wire contract independently of the V5 IAM lifecycle.
#[tokio::test]
async fn legacy_v3_user_info_decodes_policy_and_status() -> TestResult {
    init_logging();
    let mut env = RustFSTestEnvironment::new_with_management().await?;
    env.start_rustfs_server(vec![]).await?;
    let user = "policyreader";
    let policy = "wire-policy";
    create_policy(&env, policy, serde_json::from_str(&bucket_rw_policy("wire-bucket"))?).await?;
    create_user(&env, user, "policyreadersecret").await?;
    let user_info = admin_ok(&env, http::Method::GET, &format!("/rustfs/admin/v3/user-info?accessKey={user}"), None).await?;
    let user_info: rustfs_madmin::UserInfo = serde_json::from_str(&user_info)
        .map_err(|e| format!("user-info response must decode as rustfs_madmin::UserInfo: {e}"))?;
    assert_eq!(user_info.status, rustfs_madmin::AccountStatus::Enabled);

    set_user_policies(&env, user, &[policy]).await?;
    let user_info = admin_ok(&env, http::Method::GET, &format!("/rustfs/admin/v3/user-info?accessKey={user}"), None).await?;
    let user_info: rustfs_madmin::UserInfo = serde_json::from_str(&user_info)?;
    assert!(
        user_info.policy_name.as_deref().is_some_and(|p| p.contains(policy)),
        "user-info must reflect the attached policy, got {:?}",
        user_info.policy_name
    );

    Ok(())
}
