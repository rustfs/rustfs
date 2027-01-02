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

//! Object read wire checks and refusal-matrix rows for migration batch C (rustfs/backlog#2767).

pub(crate) const MATRIX: &[super::MatrixRow] = &[
    super::MatrixRow {
        operation: "HeadObject",
        metric: rustfs_s3_ops::S3Operation::HeadObject,
        has_error_body: false,
        call: head_object,
    },
    super::MatrixRow {
        operation: "GetObject",
        metric: rustfs_s3_ops::S3Operation::GetObject,
        has_error_body: true,
        call: get_object,
    },
    super::MatrixRow {
        operation: "GetObjectAttributes",
        metric: rustfs_s3_ops::S3Operation::GetObjectAttributes,
        has_error_body: true,
        call: get_object_attributes,
    },
];

fn get_object<'a>(client: &'a aws_sdk_s3::Client, _bucket: &'a str) -> futures::future::BoxFuture<'a, super::Outcome> {
    Box::pin(async move {
        super::put_object_in_the_store(MATRIX_BUCKET, "get-matrix").await;
        super::outcome(client.get_object().bucket(MATRIX_BUCKET).key("get-matrix").send().await)
    })
}

fn get_object_attributes<'a>(client: &'a aws_sdk_s3::Client, _bucket: &'a str) -> futures::future::BoxFuture<'a, super::Outcome> {
    Box::pin(async move {
        super::put_object_in_the_store(MATRIX_BUCKET, "attributes-matrix").await;
        super::outcome(
            client
                .get_object_attributes()
                .bucket(MATRIX_BUCKET)
                .key("attributes-matrix")
                .object_attributes(aws_sdk_s3::types::ObjectAttributes::ObjectSize)
                .send()
                .await,
        )
    })
}

pub(super) const MATRIX_BUCKET: &str = "object-read-matrix";

fn head_object<'a>(client: &'a aws_sdk_s3::Client, _bucket: &'a str) -> futures::future::BoxFuture<'a, super::Outcome> {
    Box::pin(async move {
        super::put_object_in_the_store(MATRIX_BUCKET, "head-matrix").await;
        super::outcome(client.head_object().bucket(MATRIX_BUCKET).key("head-matrix").send().await)
    })
}

#[test]
#[serial_test::serial]
fn gateway_head_object_reports_missing_bucket_without_a_body() {
    super::with_stack(super::GATEWAY, |server| async move {
        let client = super::s3_client(&server.endpoint(), server.access_key(), server.secret_key());
        let error = client
            .head_object()
            .bucket("head-missing-bucket")
            .key("missing")
            .send()
            .await
            .unwrap_err();
        assert_eq!(error.raw_response().unwrap().status().as_u16(), 404);
        assert!(
            error
                .raw_response()
                .unwrap()
                .body()
                .bytes()
                .expect("collected HEAD body")
                .is_empty()
        );
    });
}

async fn create_user_with_read_policy(user: &str, policy: &serde_json::Value) {
    super::create_user_without_a_policy(user).await;
    let iam = super::get_global_app_context()
        .expect("embedded server context")
        .iam()
        .handle();
    let policy = rustfs_policy::policy::Policy::parse_config(policy.to_string().as_bytes()).expect("parse IAM policy");
    iam.set_policy(user, policy).await.expect("store IAM policy");
    iam.policy_db_set(user, rustfs_iam::store::UserType::Reg, false, user)
        .await
        .expect("attach IAM policy");
}

async fn assert_object_read_permissions(client: &aws_sdk_s3::Client, bucket: &str, caller: &str, status: u16, code: &str) {
    let object = client
        .get_object()
        .bucket(bucket)
        .key("present")
        .send()
        .await
        .expect("read fixture object");
    assert_eq!(object.body.collect().await.expect("read response body").into_bytes().as_ref(), b"payload");
    let head = client
        .head_object()
        .bucket(bucket)
        .key("present")
        .send()
        .await
        .expect("head fixture object");
    assert_eq!(head.content_length(), Some(7));

    let get = client
        .get_object()
        .bucket(bucket)
        .key("missing")
        .send()
        .await
        .expect_err("GET missing object");
    assert_eq!(super::refusal(&get), (Some(code.to_owned()), Some(status)), "{caller} GET {bucket}");
    let head = client
        .head_object()
        .bucket(bucket)
        .key("missing")
        .send()
        .await
        .expect_err("HEAD missing object");
    let response = head.raw_response().expect("HEAD wire response");
    assert_eq!(response.status().as_u16(), status, "{caller} HEAD {bucket}");
    assert!(response.body().bytes().expect("collected HEAD body").is_empty(), "{caller} HEAD {bucket}");
}

#[test]
#[serial_test::serial]
fn missing_object_read_permissions_for_signed_and_anonymous_callers() {
    super::with_stack(super::GATEWAY, |server| async move {
        let endpoint = server.endpoint();
        let root = super::s3_client(&endpoint, server.access_key(), server.secret_key());
        let anonymous = super::anonymous_client(&endpoint).await;
        for (bucket, list_effects, list_prefix, status, code) in [
            ("read-without-list", &[][..], None, 403, "AccessDenied"),
            ("read-with-list", &["Allow"][..], None, 404, "NoSuchKey"),
            ("read-with-denied-list", &["Allow", "Deny"][..], None, 403, "AccessDenied"),
            ("read-with-prefix-list", &["Allow"][..], Some("reports/"), 403, "AccessDenied"),
        ] {
            super::create_bucket_in_the_store(bucket).await;
            super::put_object_in_the_store(bucket, "present").await;
            let mut statements = vec![serde_json::json!({
                "Effect": "Allow", "Action": "s3:GetObject", "Resource": format!("arn:aws:s3:::{bucket}/*")
            })];
            for effect in list_effects {
                let mut statement = serde_json::json!({
                    "Effect": effect, "Action": "s3:ListBucket", "Resource": format!("arn:aws:s3:::{bucket}")
                });
                if let Some(prefix) = list_prefix {
                    statement["Condition"] = serde_json::json!({"StringEquals": {"s3:prefix": prefix}});
                }
                statements.push(statement);
            }
            let mut policy = serde_json::json!({"Version": "2012-10-17", "Statement": statements});
            create_user_with_read_policy(bucket, &policy).await;
            let signed = super::s3_client(&endpoint, bucket, super::USER_SECRET_KEY);
            assert_object_read_permissions(&signed, bucket, "signed", status, code).await;

            // Install public grants only after testing the signed caller's identity policy in isolation.
            for statement in policy["Statement"].as_array_mut().expect("policy statements") {
                statement["Principal"] = serde_json::json!("*");
            }
            root.put_bucket_policy()
                .bucket(bucket)
                .policy(policy.to_string())
                .send()
                .await
                .expect("store bucket policy");
            assert_object_read_permissions(&anonymous, bucket, "anonymous", status, code).await;
        }
    });
}

#[test]
#[serial_test::serial]
fn missing_object_read_permissions_honor_iam_list_deny_with_bucket_grant() {
    super::with_stack(super::GATEWAY, |server| async move {
        let bucket = "read-list-bucket-grant";
        super::create_bucket_in_the_store(bucket).await;
        super::put_object_in_the_store(bucket, "present").await;
        let endpoint = server.endpoint();
        let root = super::s3_client(&endpoint, server.access_key(), server.secret_key());
        let bucket_arn = format!("arn:aws:s3:::{bucket}");
        let bucket_policy = serde_json::json!({
            "Version": "2012-10-17",
            "Statement": [{"Effect": "Allow", "Principal": "*", "Action": "s3:ListBucket", "Resource": bucket_arn}]
        });
        root.put_bucket_policy()
            .bucket(bucket)
            .policy(bucket_policy.to_string())
            .send()
            .await
            .expect("grant ListBucket through bucket policy");

        let read = serde_json::json!({"Effect": "Allow", "Action": "s3:GetObject", "Resource": format!("{bucket_arn}/*")});
        let deny_list = serde_json::json!({"Effect": "Deny", "Action": "s3:ListBucket", "Resource": bucket_arn});
        for (user, statements, status, code) in [
            ("bucket-grant-reader", vec![read.clone()], 404, "NoSuchKey"),
            ("deny-list-reader", vec![read, deny_list], 403, "AccessDenied"),
        ] {
            let policy = serde_json::json!({"Version": "2012-10-17", "Statement": statements});
            create_user_with_read_policy(user, &policy).await;
            let signed = super::s3_client(&endpoint, user, super::USER_SECRET_KEY);
            assert_object_read_permissions(&signed, bucket, user, status, code).await;
        }
    });
}

async fn head_answers(server: super::RustFSServer) {
    use rustfs::app::context::get_global_app_context;
    use rustfs_ecstore::api::object::{ObjectOptions, PutObjReader};
    use rustfs_storage_api::ObjectIO;
    use std::collections::HashMap;
    let client = super::s3_client(&server.endpoint(), server.access_key(), server.secret_key());
    for bucket in ["head-ordinary", "sthree-head", "head-s3alias"] {
        super::create_bucket_in_the_store(bucket).await;
        let store = get_global_app_context().unwrap().object_store();
        store
            .put_object(
                bucket,
                "object",
                &mut PutObjReader::from_vec(b"payload".to_vec()),
                &ObjectOptions {
                    user_defined: HashMap::from([
                        ("cache-control".to_owned(), "max-age=7".to_owned()),
                        ("x-amz-restore".to_owned(), "ongoing-request=\"true\"".to_owned()),
                    ]),
                    ..Default::default()
                },
            )
            .await
            .unwrap();
        let head = client
            .head_object()
            .bucket(bucket)
            .key("object")
            .send()
            .await
            .expect("stored object HEAD");
        assert_eq!(head.content_length(), Some(7));
        assert_eq!(head.cache_control(), Some("max-age=7"));
        assert_eq!(head.restore(), Some("ongoing-request=\"true\""));
        for (part, range, version, condition, status) in [
            (None, None, None, None, 404),
            (Some(0), None, None, None, 400),
            (Some(1), Some("bytes=0-1"), None, None, 400),
            (None, None, Some("not-a-version"), None, 400),
            (None, None, None, Some("*"), 304),
        ] {
            let key = if status == 404 { "missing" } else { "object" };
            let error = client
                .head_object()
                .bucket(bucket)
                .key(key)
                .set_part_number(part)
                .set_range(range.map(str::to_owned))
                .set_version_id(version.map(str::to_owned))
                .set_if_none_match(condition.map(str::to_owned))
                .send()
                .await
                .unwrap_err();
            assert_eq!(
                error.raw_response().expect("wire response").status().as_u16(),
                status,
                "{bucket} {part:?} {range:?} {version:?} {condition:?}"
            );
        }
    }
}

#[test]
#[serial_test::serial]
fn gateway_head_preserves_stored_headers_and_refusal_order() {
    super::with_stack(super::GATEWAY, head_answers);
}

#[test]
#[serial_test::serial]
fn gateway_get_and_head_preserve_stored_utf8_content_disposition() {
    super::with_stack(super::GATEWAY, |server| async move {
        const BUCKET: &str = "utf8-disposition";
        super::create_bucket_in_the_store(BUCKET).await;
        let endpoint = server.endpoint();
        let wire = super::object_write::WireClient {
            endpoint: &endpoint,
            access_key: server.access_key(),
            secret_key: server.secret_key(),
        };
        let path = format!("/{BUCKET}/object");
        let stored = "attachment; filename=\"café.txt\"";
        let put = wire
            .request("PUT", &path, b"payload", &[("content-disposition", stored)], Some(7))
            .await;
        assert_eq!(put.status, 200, "{}", put.body);

        for method in ["GET", "HEAD"] {
            for (query, expected) in [("", stored), ("?response-content-disposition=inline", "inline")] {
                let response = wire.request(method, &format!("{path}{query}"), b"", &[], Some(0)).await;
                assert_eq!(response.status, 200, "{method}{query}");
                assert_eq!(
                    response.headers.get("content-disposition").map(String::as_str),
                    Some(expected),
                    "{method}{query}"
                );
            }
        }
    });
}

#[test]
#[serial_test::serial]
fn gateway_conditional_reads_preserve_utf8_cache_control() {
    super::with_stack(super::GATEWAY, |server| async move {
        let bucket = "utf8-cache-control";
        super::create_bucket_in_the_store(bucket).await;
        let endpoint = server.endpoint();
        let wire = super::object_write::WireClient {
            endpoint: &endpoint,
            access_key: server.access_key(),
            secret_key: server.secret_key(),
        };
        let path = format!("/{bucket}/object");
        let stored = r#"max-age=60, ext="café""#;
        let put = wire
            .request("PUT", &path, b"payload", &[("cache-control", stored)], Some(7))
            .await;
        assert_eq!(put.status, 200, "{}", put.body);

        for method in ["GET", "HEAD"] {
            let response = wire.request(method, &path, b"", &[("if-none-match", "*")], Some(0)).await;
            assert_eq!(response.status, 304, "{method}");
            assert_eq!(response.headers["cache-control"], stored);
            assert!(response.body.is_empty());
        }
    });
}

pub(super) async fn assert_utf8_content_type(server: &super::RustFSServer, bucket: &str) {
    let endpoint = server.endpoint();
    let wire = super::object_write::WireClient {
        endpoint: &endpoint,
        access_key: server.access_key(),
        secret_key: server.secret_key(),
    };
    let path = format!("/{bucket}/object");
    let stored = "text/plain; title=café";
    let caption = "=?UTF-8?B?5Lit5paH?=";
    let headers = [
        ("content-type", stored),
        ("x-amz-meta-caption", caption),
        ("x-amz-meta-label", "example"),
    ];
    let put = wire.request("PUT", &path, b"payload", &headers, Some(7)).await;
    assert_eq!(put.status, 200, "{}", put.body);

    for method in ["GET", "HEAD"] {
        for (query, expected) in [("", stored), ("?response-content-type=text%2Fhtml", "text/html")] {
            let response = wire.request(method, &format!("{path}{query}"), b"", &[], Some(0)).await;
            assert_eq!(response.status, 200, "{method}{query}");
            assert_eq!(response.headers["x-amz-meta-caption"], caption);
            assert_eq!(response.headers["x-amz-meta-label"], "example");
            assert_eq!(
                response.headers.get("content-type").map(String::as_str),
                Some(expected),
                "{method}{query}"
            );
        }
        let range = wire.request(method, &path, b"", &[("range", "bytes=1-2")], Some(0)).await;
        assert_eq!(range.status, 206, "{method}");
        assert_eq!(range.headers["content-type"], stored);
    }
}

#[test]
#[serial_test::serial]
fn gateway_get_and_head_preserve_stored_utf8_content_type() {
    super::with_stack(super::GATEWAY, |server| async move {
        let bucket = "utf8-content-type";
        super::create_bucket_in_the_store(bucket).await;
        assert_utf8_content_type(&server, bucket).await;
    });
}

async fn put_legacy_metadata_object(bucket: &str, key: &str, metadata: &[(&str, &str)]) {
    use rustfs_storage_api::ObjectIO as _;

    let opts = rustfs_ecstore::api::object::ObjectOptions {
        user_defined: metadata
            .iter()
            .map(|(name, value)| ((*name).to_owned(), (*value).to_owned()))
            .collect(),
        ..Default::default()
    };
    let mut data = rustfs_ecstore::api::object::PutObjReader::from_vec(b"payload".to_vec());
    super::get_global_app_context()
        .expect("embedded server context")
        .object_store()
        .put_object(bucket, key, &mut data, &opts)
        .await
        .expect("put object with stored metadata");
}

#[test]
#[serial_test::serial]
fn gateway_reads_stored_encoded_word_metadata_once() {
    super::with_stack(super::GATEWAY, |server| async move {
        const BUCKET: &str = "legacy-encoded-metadata";
        super::create_bucket_in_the_store(BUCKET).await;

        let short_word = "=?UTF-8?B?w7xidW5nLnR4dA==?=";
        let long_name = "Überprüfung der Qualitätsdokumentation für 2026.pdf";
        let long_word = format!("=?UTF-8?B?{}?=", base64_simd::STANDARD.encode_to_string(long_name.as_bytes()));
        put_legacy_metadata_object(
            BUCKET,
            "legacy",
            &[
                ("name", short_word),
                ("long-name", long_word.as_str()),
                ("malformed", "=?malformed"),
            ],
        )
        .await;

        let endpoint = server.endpoint();
        let wire = super::object_write::WireClient {
            endpoint: &endpoint,
            access_key: server.access_key(),
            secret_key: server.secret_key(),
        };
        for method in ["GET", "HEAD"] {
            let response = wire.request(method, &format!("/{BUCKET}/legacy"), b"", &[], Some(0)).await;
            assert_eq!(response.status, 200, "{method}: {}", response.body);
            assert_eq!(response.headers["x-amz-meta-name"], short_word, "{method}");
            let emitted = &response.headers["x-amz-meta-long-name"];
            assert_ne!(emitted.as_str(), long_word.as_str(), "{method}: the response refolds the legacy word");
            assert!(emitted.split(' ').all(|word| word.len() <= 75), "{method}: {emitted}");
            assert_eq!(
                rustfs_gateway_http::decode_metadata_value(emitted)
                    .expect("bounded words decode")
                    .as_ref(),
                long_name,
                "{method}"
            );
            let malformed = &response.headers["x-amz-meta-malformed"];
            assert_eq!(
                rustfs_gateway_http::decode_metadata_value(malformed)
                    .expect("wrapped text decodes")
                    .as_ref(),
                "=?malformed",
                "{method}"
            );
        }

        let literal_wire = "=?UTF-8?Q?=3D=3FUTF-8=3FB=3F5Lit=3F=3D?=";
        let put = wire
            .request(
                "PUT",
                &format!("/{BUCKET}/literal"),
                b"payload",
                &[("x-amz-meta-literal", literal_wire)],
                Some(7),
            )
            .await;
        assert_eq!(put.status, 200, "{}", put.body);
        for method in ["GET", "HEAD"] {
            let response = wire.request(method, &format!("/{BUCKET}/literal"), b"", &[], Some(0)).await;
            assert_eq!(response.status, 200, "{method}");
            let emitted = &response.headers["x-amz-meta-literal"];
            assert_eq!(
                rustfs_gateway_http::decode_metadata_value(emitted)
                    .expect("literal decodes")
                    .as_ref(),
                "=?UTF-8?B?5Lit?=",
                "{method}"
            );
        }
    });
}

#[test]
#[serial_test::serial]
fn gateway_empty_object_ignores_only_positive_suffix_ranges() {
    super::with_stack(super::GATEWAY, |server| async move {
        const BUCKET: &str = "range-empty-object";
        super::create_bucket_in_the_store(BUCKET).await;
        let client = super::s3_client(&server.endpoint(), server.access_key(), server.secret_key());
        client
            .put_object()
            .bucket(BUCKET)
            .key("empty")
            .body(aws_sdk_s3::primitives::ByteStream::from_static(b""))
            .send()
            .await
            .expect("put empty object");
        let path = format!("/{BUCKET}/empty");
        let endpoint = server.endpoint();
        let wire = super::object_write::WireClient {
            endpoint: &endpoint,
            access_key: server.access_key(),
            secret_key: server.secret_key(),
        };
        for method in ["GET", "HEAD"] {
            for range in ["bytes=-1", "bytes=-5", "bytes=-64"] {
                let result = wire.request(method, &path, b"", &[("range", range)], Some(0)).await;
                assert_eq!(result.status, 200, "{method} {range}");
                assert_eq!(result.headers.get("content-length").map(String::as_str), Some("0"));
                assert!(!result.headers.contains_key("content-range"));
                assert!(result.body.is_empty());
            }
            for range in ["bytes=-0", "bytes=0-", "bytes=0-1"] {
                let result = wire.request(method, &path, b"", &[("range", range)], Some(0)).await;
                assert_eq!(result.status, 416, "{method} {range}");
            }
        }
    });
}

#[test]
#[serial_test::serial]
fn gateway_get_if_range_drops_the_range_for_a_stale_validator() {
    super::with_stack(super::GATEWAY, |server| async move {
        const BUCKET: &str = "if-range-parity";
        super::create_bucket_in_the_store(BUCKET).await;
        let client = super::s3_client(&server.endpoint(), server.access_key(), server.secret_key());
        let path = format!("/{BUCKET}/if-range");
        let first = client
            .put_object()
            .bucket(BUCKET)
            .key("if-range")
            .body(aws_sdk_s3::primitives::ByteStream::from_static(b"0123456789"))
            .send()
            .await
            .expect("put the first representation");
        let stale = first.e_tag().expect("first ETag").to_owned();

        let endpoint = server.endpoint();
        let wire = super::object_write::WireClient {
            endpoint: &endpoint,
            access_key: server.access_key(),
            secret_key: server.secret_key(),
        };
        let matching = wire
            .request("GET", &path, b"", &[("range", "bytes=0-4"), ("if-range", &stale)], Some(0))
            .await;
        assert_eq!(matching.status, 206);
        assert_eq!(matching.body, "01234");

        let current = client
            .put_object()
            .bucket(BUCKET)
            .key("if-range")
            .body(aws_sdk_s3::primitives::ByteStream::from_static(b"ABCDEFGHIJKL"))
            .send()
            .await
            .expect("overwrite the representation");
        let current_etag = current.e_tag().expect("current ETag");

        let stale_range = wire
            .request("GET", &path, b"", &[("range", "bytes=0-4"), ("if-range", &stale)], Some(0))
            .await;
        assert_eq!(stale_range.status, 200, "a stale validator drops the range");
        assert_eq!(stale_range.body, "ABCDEFGHIJKL");

        let weak = format!("W/{current_etag}");
        let weak_range = wire
            .request("GET", &path, b"", &[("range", "bytes=0-4"), ("if-range", &weak)], Some(0))
            .await;
        assert_eq!(weak_range.status, 206, "a weak tag is compared by its opaque value");
        assert_eq!(weak_range.body, "ABCDE");

        let malformed = wire
            .request("GET", &path, b"", &[("range", "bytes=0-4"), ("if-range", "not-a-validator")], Some(0))
            .await;
        assert_eq!(malformed.status, 200);
        assert_eq!(malformed.body, "ABCDEFGHIJKL");

        let older_date = wire
            .request(
                "GET",
                &path,
                b"",
                &[("range", "bytes=0-4"), ("if-range", "Tue, 14 Nov 2023 22:13:20 GMT")],
                Some(0),
            )
            .await;
        assert_eq!(older_date.status, 200);
        assert_eq!(older_date.body, "ABCDEFGHIJKL");
    });
}

#[test]
#[serial_test::serial]
fn gateway_head_range_and_if_range_match_get_semantics() {
    super::with_stack(super::GATEWAY, |server| async move {
        const BUCKET: &str = "head-range-parity";
        super::create_bucket_in_the_store(BUCKET).await;
        let client = super::s3_client(&server.endpoint(), server.access_key(), server.secret_key());
        let path = format!("/{BUCKET}/head-range");
        let first = client
            .put_object()
            .bucket(BUCKET)
            .key("head-range")
            .body(aws_sdk_s3::primitives::ByteStream::from_static(b"0123456789"))
            .send()
            .await
            .expect("put the first representation");
        let stale = first.e_tag().expect("first ETag").to_owned();

        let endpoint = server.endpoint();
        let wire = super::object_write::WireClient {
            endpoint: &endpoint,
            access_key: server.access_key(),
            secret_key: server.secret_key(),
        };
        let ranged = wire.request("HEAD", &path, b"", &[("range", "bytes=0-4")], Some(0)).await;
        assert_eq!(ranged.status, 206);
        assert_eq!(ranged.headers.get("content-range").map(String::as_str), Some("bytes 0-4/10"));
        assert_eq!(ranged.headers.get("content-length").map(String::as_str), Some("5"));
        let last_modified = ranged.headers.get("last-modified").cloned().expect("Last-Modified");

        let matching = wire
            .request("HEAD", &path, b"", &[("range", "bytes=0-4"), ("if-range", &stale)], Some(0))
            .await;
        assert_eq!(matching.status, 206, "a matching ETag keeps the range");

        let matching_date = wire
            .request("HEAD", &path, b"", &[("range", "bytes=0-4"), ("if-range", &last_modified)], Some(0))
            .await;
        assert_eq!(matching_date.status, 206, "an equal Last-Modified date keeps the range");

        let current = client
            .put_object()
            .bucket(BUCKET)
            .key("head-range")
            .body(aws_sdk_s3::primitives::ByteStream::from_static(b"ABCDEFGHIJKL"))
            .send()
            .await
            .expect("overwrite the representation");
        let current_etag = current.e_tag().expect("current ETag");

        let stale_range = wire
            .request("HEAD", &path, b"", &[("range", "bytes=0-4"), ("if-range", &stale)], Some(0))
            .await;
        assert_eq!(stale_range.status, 200, "a stale validator drops the range");
        assert_eq!(stale_range.headers.get("content-length").map(String::as_str), Some("12"));
        assert!(!stale_range.headers.contains_key("content-range"));

        let weak = format!("W/{current_etag}");
        let weak_range = wire
            .request("HEAD", &path, b"", &[("range", "bytes=0-4"), ("if-range", &weak)], Some(0))
            .await;
        assert_eq!(weak_range.status, 206, "a weak tag is compared by its opaque value");

        for method in ["HEAD", "GET"] {
            let unsatisfiable = wire.request(method, &path, b"", &[("range", "bytes=99-100")], Some(0)).await;
            assert_eq!(unsatisfiable.status, 416, "{method}");
            assert_eq!(
                unsatisfiable.headers.get("content-range").map(String::as_str),
                Some("bytes */12"),
                "{method}"
            );
        }
    });
}
