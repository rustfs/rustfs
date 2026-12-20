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

//! Regression coverage for policy enforcement at the protocol/backend boundary.

use crate::runtime_sources::{AppContext, IamInterface, KmsInterface, ServerContextSlot};
use crate::storage_api::protocols::client::{BucketOperations, ListObjectsV2Input, MakeBucketOptions};
use rustfs_credentials::Credentials;
use rustfs_gateway_types::BucketName;
use rustfs_iam::{
    store::{
        Store, UserType,
        object::{IAM_CONFIG_PREFIX, ObjectStore},
    },
    sys::IamSys,
};
use rustfs_kms::KmsServiceManager;
use rustfs_protocols::common::{
    client::s3::StorageBackend,
    gateway::{AuthorizationError, S3Action},
    session::{Protocol, ProtocolPrincipal, SessionContext},
};
use serde_json::json;
use std::sync::Arc;

struct TestIam(Arc<IamSys<ObjectStore>>);
impl IamInterface for TestIam {
    fn handle(&self) -> Arc<IamSys<ObjectStore>> {
        self.0.clone()
    }
    fn is_ready(&self) -> bool {
        true
    }
}
struct TestKms;
impl KmsInterface for TestKms {
    fn handle(&self) -> Arc<KmsServiceManager> {
        Arc::new(KmsServiceManager::new())
    }
}

fn decode_policy(value: serde_json::Value) -> Result<rustfs_policy::policy::Policy, serde_json::Error> {
    serde_json::from_str(&value.to_string())
}

pub(super) async fn protocol_test_context(root: Credentials) -> (tempfile::TempDir, Arc<AppContext>, Arc<IamSys<ObjectStore>>) {
    let (temp, _paths, store) = crate::app::gating_test_env::isolated_multi_pool_ecstore().await;
    ObjectStore::new(store.clone())
        .save_iam_config(json!({"version": 1}), format!("{}/format.json", *IAM_CONFIG_PREFIX))
        .await
        .expect("seed IAM format");
    let iam = rustfs_iam::init_iam_sys_for_context(store.clone())
        .await
        .expect("initialize IAM");
    let context = Arc::new(AppContext::new(store, Arc::new(TestIam(iam.clone())), Arc::new(TestKms)));
    assert!(context.publish_action_credentials(root));
    (temp, context, iam)
}

#[test]
#[serial_test::serial]
fn protocol_startup_backend_tracks_server_context_installation() {
    crate::app::gating_test_env::run_large_stack_test("protocol-startup-context", || async {
        let root = Credentials {
            access_key: "protocol-bound-root".into(),
            secret_key: "protocol-bound-root-secret".into(),
            status: "on".into(),
            ..Default::default()
        };
        let foreign_root = Credentials {
            access_key: "protocol-foreign-root".into(),
            secret_key: "protocol-foreign-root-secret".into(),
            status: "on".into(),
            ..Default::default()
        };
        let (_foreign_temp, foreign_context, _foreign_iam) = protocol_test_context(foreign_root.clone()).await;
        let ambient_context = crate::runtime_sources::publish_test_app_context(foreign_context.clone());
        assert!(
            ambient_context.iam().is_ready(),
            "ambient IAM must be ready for the uninstalled-slot probe"
        );
        let ambient_root = ambient_context.action_credentials().get().expect("ambient root credentials");
        assert_ne!(ambient_root.access_key, root.access_key, "server roots must differ");
        let (_temp, context, _iam) = protocol_test_context(root.clone()).await;
        let slot = ServerContextSlot::new();
        let backend = crate::init::protocol_storage_client_for_server(slot.clone());
        let bucket = "protocol-startup-context";
        for store in [context.object_store(), foreign_context.object_store()] {
            store
                .make_bucket(bucket, &MakeBucketOptions::default())
                .await
                .expect("create bucket");
        }
        let session = |credentials: Credentials, protocol| {
            SessionContext::new(
                ProtocolPrincipal::new(Arc::new(rustfs_policy::auth::UserIdentity {
                    credentials,
                    ..Default::default()
                })),
                protocol,
                "127.0.0.1".parse().expect("loopback"),
            )
        };
        for protocol in [Protocol::WebDav, Protocol::Ftps, Protocol::Sftp] {
            for credentials in [ambient_root.clone(), root.clone()] {
                let result = backend
                    .authorize_operation(&session(credentials, protocol), &S3Action::GetObject, bucket, Some("key"))
                    .await;
                assert!(
                    matches!(result, Err(AuthorizationError::IamUnavailable)),
                    "uninstalled server slot must reject before ambient credential lookup: {result:?}"
                );
            }
        }
        assert!(slot.install(context));
        let foreign_slot = ServerContextSlot::new();
        assert!(foreign_slot.install(foreign_context));
        let foreign_backend = crate::init::protocol_storage_client_for_server(foreign_slot);
        for protocol in [Protocol::WebDav, Protocol::Ftps, Protocol::Sftp] {
            foreign_backend
                .authorize_operation(&session(foreign_root.clone(), protocol), &S3Action::GetObject, bucket, Some("key"))
                .await
                .expect("foreign root uses its own installed server slot");
            backend
                .authorize_operation(&session(root.clone(), protocol), &S3Action::GetObject, bucket, Some("key"))
                .await
                .expect("backend constructed before installation uses the installed server slot");
            for (target, credentials) in [(&backend, foreign_root.clone()), (&foreign_backend, root.clone())] {
                assert!(
                    matches!(
                        target
                            .authorize_operation(&session(credentials, protocol), &S3Action::GetObject, bucket, Some("key"))
                            .await,
                        Err(AuthorizationError::AccessDenied)
                    ),
                    "another server's root is not this server's root"
                );
            }
        }
    });
}

#[test]
#[serial_test::serial]
fn protocol_policy_denials_and_request_conditions() {
    crate::app::gating_test_env::run_large_stack_test("protocol-policy-authorization", || async {
        let root = Credentials {
            access_key: "protocol-root".into(),
            secret_key: "protocol-root-secret".into(),
            status: "on".into(),
            ..Default::default()
        };
        let (_temp, context, iam) = protocol_test_context(root.clone()).await;
        let store = context.object_store();
        let slot = ServerContextSlot::new();
        assert!(slot.install(context));
        let backend = crate::init::protocol_storage_client_for_server(slot);
        let bucket = "protocol-policy-test";
        store
            .make_bucket(bucket, &MakeBucketOptions::default())
            .await
            .expect("create bucket");
        iam.create_user(
            "protocol-user",
            &rustfs_madmin::AddOrUpdateUserReq {
                secret_key: "protocol-user-secret".into(),
                policy: None,
                status: rustfs_madmin::AccountStatus::Enabled,
            },
        )
        .await
        .expect("create protocol user");
        let identity = iam
            .check_key("protocol-user")
            .await
            .expect("load user")
            .0
            .expect("user exists");
        let allow = json!({"Effect":"Allow","Action":["s3:GetObject","s3:PutObject","s3:DeleteObject","s3:ListBucket","s3:DeleteBucket","s3:DeleteBucket","s3:AbortMultipartUpload","s3:ListBucketMultipartUploads","s3:ListMultipartUploadParts"],
        "Resource":[format!("arn:aws:s3:::{bucket}"),format!("arn:aws:s3:::{bucket}/*")]});
        iam.set_policy(
            "protocol-policy",
            decode_policy(json!({"Version":"2012-10-17","Statement":[allow.clone()]})).expect("parse allow"),
        )
        .await
        .expect("save allow");
        iam.policy_db_set("protocol-user", UserType::Reg, false, "protocol-policy")
            .await
            .expect("attach policy");
        use crate::storage_api::protocols::client::{ObjectIO, StorageObjectOptions, StoragePutObjReader};
        let mut reader = StoragePutObjReader::from_vec(b"protected content".to_vec());
        store
            .put_object(bucket, "secret.txt", &mut reader, &StorageObjectOptions::default())
            .await
            .expect("seed protected object");
        let mut sessions: Vec<_> = [Protocol::WebDav, Protocol::Ftps, Protocol::Sftp]
            .into_iter()
            .map(|protocol| {
                SessionContext::new(
                    ProtocolPrincipal::new(Arc::new(identity.clone())),
                    protocol,
                    "127.0.0.1".parse().expect("loopback"),
                )
            })
            .collect();
        for session in &sessions {
            for action in [
                S3Action::GetObject,
                S3Action::CreateMultipartUpload,
                S3Action::UploadPart,
                S3Action::CompleteMultipartUpload,
                S3Action::AbortMultipartUpload,
            ] {
                backend
                    .authorize_operation(session, &action, bucket, Some("secret.txt"))
                    .await
                    .expect("IAM allow works, including WebDAV streamed multipart PUT");
            }
            for action in [S3Action::ListMultipartUploads, S3Action::ListParts] {
                assert!(
                    matches!(
                        backend
                            .authorize_operation(session, &action, bucket, Some("secret.txt"))
                            .await,
                        Err(AuthorizationError::AccessDenied)
                    ),
                    "unsupported multipart action {action:?} must be denied over {:?}",
                    session.protocol
                );
            }
            for action in [S3Action::HeadBucket, S3Action::DeleteBucket] {
                backend
                    .authorize_operation(session, &action, bucket, None)
                    .await
                    .expect("IAM bucket allow works");
            }
        }
        let bucket_policy = json!({"Version":"2012-10-17","Statement":[{
            "Effect":"Deny","Principal":{"AWS":"*"},"Action":["s3:GetObject","s3:PutObject","s3:DeleteObject","s3:ListBucket","s3:DeleteBucket","s3:DeleteBucket","s3:AbortMultipartUpload"],
            "Resource":[format!("arn:aws:s3:::{bucket}"),format!("arn:aws:s3:::{bucket}/*")],
            "Condition":{"StringLike":{"aws:username":"*"}}
        }]});
        store
            .update_bucket_metadata_config(bucket, "policy.json", serde_json::to_vec(&bucket_policy).expect("encode policy"))
            .await
            .expect("save bucket deny");
        for session in &sessions {
            let list_input = ListObjectsV2Input::builder()
                .bucket(BucketName::new(bucket.to_owned()).expect("valid bucket name"))
                .prefix("secret/".into())
                .build();
            assert!(
                matches!(
                    backend.authorize_list_objects(session, &list_input).await,
                    Err(AuthorizationError::AccessDenied)
                ),
                "bucket deny constrains listing"
            );
            for action in [
                S3Action::GetObject,
                S3Action::HeadObject,
                S3Action::PutObject,
                S3Action::DeleteObject,
                S3Action::CreateMultipartUpload,
                S3Action::UploadPart,
                S3Action::CompleteMultipartUpload,
                S3Action::AbortMultipartUpload,
                S3Action::HeadBucket,
                S3Action::DeleteBucket,
            ] {
                let object = if matches!(action, S3Action::HeadBucket | S3Action::DeleteBucket) {
                    None
                } else {
                    Some("secret.txt")
                };
                assert!(
                    matches!(
                        backend.authorize_operation(session, &action, bucket, object).await,
                        Err(AuthorizationError::AccessDenied)
                    ),
                    "bucket deny must constrain {action:?} over {:?}",
                    session.protocol
                );
            }
        }
        let root_session = SessionContext::new(
            ProtocolPrincipal::new(Arc::new(rustfs_policy::auth::UserIdentity {
                credentials: root,
                ..Default::default()
            })),
            Protocol::Sftp,
            "127.0.0.1".parse().expect("loopback"),
        );
        assert!(
            matches!(
                backend
                    .authorize_operation(&root_session, &S3Action::GetObject, bucket, Some("secret.txt"))
                    .await,
                Err(AuthorizationError::AccessDenied)
            ),
            "bucket deny constrains root object access"
        );
        store
            .update_bucket_metadata_config(
                bucket,
                "policy.json",
                serde_json::to_vec(&json!({"Version":"2012-10-17","Statement":[]})).expect("encode empty policy"),
            )
            .await
            .expect("clear bucket policy");
        for action in [S3Action::HeadBucket, S3Action::DeleteBucket] {
            backend
                .authorize_operation(&root_session, &action, bucket, None)
                .await
                .expect("root bucket access after clearing deny");
        }
        let list_input = ListObjectsV2Input::builder()
            .bucket(BucketName::new(bucket.to_owned()).expect("valid bucket name"))
            .prefix("private /+&=照片/".into())
            .delimiter("/".into())
            .max_keys(2)
            .build();
        // Request condition values must come from the same DTO as execution,
        // including percent-encoded prefixes, explicit empty strings and zero.
        for (key, operator, value, input) in [
            ("s3:prefix", "StringEquals", json!("private /+&=照片/"), list_input.clone()),
            (
                "s3:prefix",
                "StringEquals",
                json!(""),
                ListObjectsV2Input {
                    prefix: Some(String::new()),
                    ..list_input.clone()
                },
            ),
            ("s3:delimiter", "StringEquals", json!("/"), list_input.clone()),
            ("s3:max-keys", "NumericLessThanEquals", json!("2"), list_input.clone()),
            (
                "s3:max-keys",
                "NumericEquals",
                json!("0"),
                ListObjectsV2Input {
                    max_keys: Some(0),
                    ..list_input.clone()
                },
            ),
        ] {
            let mut non_matching = input.clone();
            let mut absent = input.clone();
            match key {
                "s3:prefix" => {
                    non_matching.prefix = Some("other/".into());
                    absent.prefix = None;
                }
                "s3:delimiter" => {
                    non_matching.delimiter = Some("|".into());
                    absent.delimiter = None;
                }
                "s3:max-keys" => {
                    non_matching.max_keys = Some(3);
                    absent.max_keys = None;
                }
                _ => unreachable!("known list condition"),
            }
            for source in ["iam-allow", "iam-deny", "bucket-deny"] {
                let conditional = json!({"Effect":if source == "iam-allow" { "Allow" } else { "Deny" },
                    "Action":"s3:ListBucket","Resource":format!("arn:aws:s3:::{bucket}"),
                    "Condition":{(operator):{(key):value.clone()}}});
                let iam_statements = match source {
                    "iam-allow" => json!([conditional.clone()]),
                    "iam-deny" => json!([allow.clone(), conditional.clone()]),
                    _ => json!([allow.clone()]),
                };
                iam.set_policy(
                    "protocol-policy",
                    decode_policy(json!({"Version":"2012-10-17","Statement":iam_statements})).expect("parse list policy"),
                )
                .await
                .expect("save list policy");
                let bucket_statements = if source == "bucket-deny" {
                    let mut statement = conditional;
                    statement["Principal"] = json!({"AWS":"*"});
                    json!([statement])
                } else {
                    json!([])
                };
                store
                    .update_bucket_metadata_config(
                        bucket,
                        "policy.json",
                        serde_json::to_vec(&json!({"Version":"2012-10-17","Statement":bucket_statements}))
                            .expect("encode list bucket policy"),
                    )
                    .await
                    .expect("save list bucket policy");
                for session in &sessions {
                    for (request, matches_condition) in [(&input, true), (&non_matching, false), (&absent, false)] {
                        let result = backend.authorize_list_objects(session, request).await;
                        let should_allow = if source == "iam-allow" {
                            matches_condition
                        } else {
                            !matches_condition
                        };
                        if should_allow {
                            result.unwrap_or_else(|error| panic!("{source} {key} should allow {:?}: {error}", session.protocol));
                        } else {
                            assert!(
                                matches!(result, Err(AuthorizationError::AccessDenied)),
                                "{source} {key} must deny {:?}",
                                session.protocol
                            );
                        }
                    }
                }
            }
        }
        store
            .update_bucket_metadata_config(
                bucket,
                "policy.json",
                serde_json::to_vec(&json!({"Version":"2012-10-17","Statement":[]})).expect("encode empty list policy"),
            )
            .await
            .expect("clear list bucket policy");
        for (condition, should_deny) in [
            (json!({"IpAddress":{"aws:SourceIp":"127.0.0.0/8"}}), true),
            (json!({"IpAddress":{"aws:SourceIp":"192.0.2.0/24"}}), false),
            (json!({"NotIpAddress":{"aws:SourceIp":"127.0.0.0/8"}}), false),
            (json!({"NotIpAddress":{"aws:SourceIp":"192.0.2.0/24"}}), true),
        ] {
            iam.set_policy(
                "protocol-policy",
                decode_policy(json!({"Version":"2012-10-17","Statement":[allow.clone(),{
                    "Effect":"Deny","Action":"s3:GetObject","Resource":format!("arn:aws:s3:::{bucket}/*"),"Condition":condition
                }]}))
                .expect("parse condition policy"),
            )
            .await
            .expect("save condition policy");
            for session in &mut sessions {
                session
                    .request_headers
                    .insert("x-forwarded-for", "192.0.2.1".parse().expect("forwarded IP"));
                let result = backend
                    .authorize_operation(session, &S3Action::GetObject, bucket, Some("secret.txt"))
                    .await;
                if should_deny {
                    assert!(matches!(result, Err(AuthorizationError::AccessDenied)), "matching IAM deny must apply");
                } else {
                    result.expect("non-matching deny must permit the request");
                }
            }
        }
        for (header, condition_key) in [("user-agent", "aws:UserAgent"), ("referer", "aws:Referer")] {
            iam.set_policy(
                "protocol-policy",
                decode_policy(json!({"Version":"2012-10-17","Statement":[allow.clone(),{
                    "Effect":"Deny","Action":"s3:GetObject","Resource":format!("arn:aws:s3:::{bucket}/*"),
                    "Condition":{"StringEquals":{(condition_key):"blocked-client"}}
                }]}))
                .expect("parse header condition"),
            )
            .await
            .expect("save header condition");
            let session = &mut sessions[0];
            session.request_headers.insert(
                http::header::HeaderName::from_static(header),
                "blocked-client".parse().expect("header value"),
            );
            assert!(
                matches!(
                    backend
                        .authorize_operation(session, &S3Action::GetObject, bucket, Some("secret.txt"))
                        .await,
                    Err(AuthorizationError::AccessDenied)
                ),
                "WebDAV header condition must be enforced"
            );
            session.request_headers.remove(header);
            backend
                .authorize_operation(session, &S3Action::GetObject, bucket, Some("secret.txt"))
                .await
                .expect("absent header follows condition semantics");
        }
        let conditional_allow = json!({"Version":"2012-10-17","Statement":[{
            "Effect":"Allow","Action":"s3:GetObject","Resource":format!("arn:aws:s3:::{bucket}/*"),
            "Condition":{"IpAddress":{"aws:SourceIp":"127.0.0.0/8"}}
        }]});
        iam.set_policy("protocol-policy", decode_policy(conditional_allow).expect("parse conditional allow"))
            .await
            .expect("save conditional allow");
        for session in &sessions {
            backend
                .authorize_operation(session, &S3Action::GetObject, bucket, Some("secret.txt"))
                .await
                .expect("matching conditional allow");
            assert!(
                matches!(
                    backend
                        .authorize_operation(session, &S3Action::PutObject, bucket, Some("secret.txt"))
                        .await,
                    Err(AuthorizationError::AccessDenied)
                ),
                "read-only user cannot write"
            );
        }
        #[cfg(feature = "ftps")]
        {
            // Drive libunftp's real authentication handoff: a lost peer address would
            // make this conditional Allow fail even though a manually built session works.
            let reservation = tokio::net::TcpListener::bind("127.0.0.1:0")
                .await
                .expect("reserve FTP address");
            let address = reservation.local_addr().expect("FTP address");
            drop(reservation);
            let server = rustfs_protocols::FtpsServer::new(
                rustfs_protocols::FtpsConfig {
                    bind_addr: address,
                    tls_enabled: false,
                    ftps_required: false,
                    ..Default::default()
                },
                backend.clone(),
            )
            .await
            .expect("create FTP server");
            let (shutdown, receiver) = tokio::sync::broadcast::channel(1);
            let server_task = tokio::spawn(async move { server.start(receiver).await });
            use tokio::io::{AsyncBufReadExt, AsyncWriteExt};
            let stream = tokio::time::timeout(std::time::Duration::from_secs(10), async {
                loop {
                    match tokio::net::TcpStream::connect(address).await {
                        Ok(stream) => break stream,
                        Err(_) => tokio::time::sleep(std::time::Duration::from_millis(20)).await,
                    }
                }
            })
            .await
            .expect("FTP listener ready");
            let (read, mut write) = stream.into_split();
            let mut read = tokio::io::BufReader::new(read);
            async fn reply(read: &mut tokio::io::BufReader<tokio::net::tcp::OwnedReadHalf>) -> String {
                let mut line = String::new();
                tokio::time::timeout(std::time::Duration::from_secs(10), read.read_line(&mut line))
                    .await
                    .expect("FTP response deadline")
                    .expect("read FTP response");
                line
            }
            assert!(reply(&mut read).await.starts_with("220"));
            for (command, status) in [
                ("USER protocol-user\r\n", "331"),
                ("PASS protocol-user-secret\r\n", "230"),
                ("TYPE I\r\n", "200"),
            ] {
                write.write_all(command.as_bytes()).await.expect("write FTP command");
                let response = reply(&mut read).await;
                assert!(response.starts_with(status), "unexpected FTP response: {response}");
            }
            let probe_listener = tokio::net::TcpListener::bind("127.0.0.1:0")
                .await
                .expect("bind loopback probe listener");
            let probe_port = probe_listener.local_addr().expect("probe addr").port();
            let port_cmd = format!("PORT 127,0,0,1,{},{}\r\n", probe_port >> 8, probe_port & 0xff);
            write.write_all(port_cmd.as_bytes()).await.expect("send PORT");
            let response = reply(&mut read).await;
            assert!(
                response.starts_with("502"),
                "PORT must be refused with 502 in passive-only mode: {response}"
            );
            assert!(
                tokio::time::timeout(std::time::Duration::from_millis(150), probe_listener.accept())
                    .await
                    .is_err(),
                "rejected PORT must not connect to the requested address"
            );
            write
                .write_all(format!("SIZE /{bucket}/secret.txt\r\n").as_bytes())
                .await
                .expect("send SIZE");
            let response = reply(&mut read).await;
            assert!(response.starts_with("213"), "real FTP peer must satisfy conditional Allow: {response}");
            iam.set_policy(
                "protocol-policy",
                decode_policy(json!({"Version":"2012-10-17","Statement":[allow,{
                    "Effect":"Deny","Action":"s3:GetObject","Resource":format!("arn:aws:s3:::{bucket}/*"),
                    "Condition":{"IpAddress":{"aws:SourceIp":"127.0.0.0/8"}}
                }]}))
                .expect("parse FTP deny"),
            )
            .await
            .expect("save FTP deny");
            write
                .write_all(format!("SIZE /{bucket}/secret.txt\r\n").as_bytes())
                .await
                .expect("send denied SIZE");
            let response = reply(&mut read).await;
            assert!(response.starts_with("550"), "real FTP peer must match conditional Deny: {response}");
            write.write_all(b"QUIT\r\n").await.expect("send QUIT");
            assert!(reply(&mut read).await.starts_with("221"));
            shutdown.send(()).expect("stop FTP server");
            server_task.await.expect("FTP server task").expect("FTP server shutdown");
        }
    });
}

#[test]
#[serial_test::serial]
fn protocol_object_creation_operation_preserves_multipart_staging() {
    crate::app::gating_test_env::run_large_stack_test("protocol-object-creation", || async {
        let root = Credentials {
            access_key: "creation-policy-root".into(),
            secret_key: "creation-policy-root-secret".into(),
            status: "on".into(),
            ..Default::default()
        };
        let (_temp, context, iam) = protocol_test_context(root).await;
        let store = context.object_store();
        let slot = ServerContextSlot::new();
        assert!(slot.install(context));
        let backend = crate::init::protocol_storage_client_for_server(slot);
        let bucket = "protocol-object-creation";
        store
            .make_bucket(bucket, &MakeBucketOptions::default())
            .await
            .expect("create bucket");
        iam.create_user(
            "creation-writer",
            &rustfs_madmin::AddOrUpdateUserReq {
                secret_key: "creation-writer-secret".into(),
                policy: None,
                status: rustfs_madmin::AccountStatus::Enabled,
            },
        )
        .await
        .expect("create protocol writer");
        let identity = iam
            .check_key("creation-writer")
            .await
            .expect("load writer")
            .0
            .expect("writer exists");
        let sessions: Vec<_> = [Protocol::Ftps, Protocol::WebDav, Protocol::Sftp]
            .into_iter()
            .map(|protocol| {
                SessionContext::new(
                    ProtocolPrincipal::new(Arc::new(identity.clone())),
                    protocol,
                    "127.0.0.1".parse().expect("loopback"),
                )
            })
            .collect();
        let resource = format!("arn:aws:s3:::{bucket}/*");
        let allow = json!({"Effect":"Allow", "Action":"s3:PutObject", "Resource": resource});
        iam.set_policy(
            "creation-policy",
            decode_policy(json!({"Version":"2012-10-17","Statement":[allow.clone()]})).expect("parse initial allow"),
        )
        .await
        .expect("save initial allow");
        iam.policy_db_set("creation-writer", UserType::Reg, false, "creation-policy")
            .await
            .expect("attach writer policy");
        for source in ["IAM", "bucket"] {
            for denied_creation in [false, true] {
                let deny = json!({"Effect":"Deny", "Action":"s3:PutObject", "Resource": resource,
                    "Condition":{"Bool":{"s3:ObjectCreationOperation":denied_creation.to_string()}}});
                let mut statements = vec![allow.clone()];
                let mut bucket_statements = Vec::new();
                if source == "IAM" {
                    statements.push(deny);
                } else {
                    let mut deny = deny;
                    deny["Principal"] = json!("*");
                    bucket_statements.push(deny);
                }
                iam.set_policy(
                    "creation-policy",
                    decode_policy(json!({"Version":"2012-10-17","Statement":statements})).expect("parse IAM policy"),
                )
                .await
                .expect("save IAM policy");
                store
                    .update_bucket_metadata_config(
                        bucket,
                        "policy.json",
                        serde_json::to_vec(&json!({"Version":"2012-10-17","Statement":bucket_statements}))
                            .expect("encode bucket policy"),
                    )
                    .await
                    .expect("save bucket policy");
                for session in &sessions {
                    for (action, creates_object) in [
                        (S3Action::CreateMultipartUpload, false),
                        (S3Action::UploadPart, false),
                        (S3Action::CompleteMultipartUpload, true),
                        (S3Action::PutObject, true),
                        (S3Action::CopyObject, true),
                    ] {
                        if matches!(session.protocol, Protocol::Ftps | Protocol::WebDav) && action == S3Action::CopyObject {
                            continue;
                        }
                        let result = backend.authorize_operation(session, &action, bucket, Some("key")).await;
                        if creates_object == denied_creation {
                            assert!(
                                matches!(result, Err(AuthorizationError::AccessDenied)),
                                "{source} deny={denied_creation}, {:?}, {action:?}: {result:?}",
                                session.protocol
                            );
                        } else {
                            result.unwrap_or_else(|error| {
                                panic!(
                                    "{source} deny={denied_creation}, {:?}, {action:?} should allow: {error}",
                                    session.protocol
                                )
                            });
                        }
                    }
                }
            }
        }
    });
}

#[cfg(any(feature = "webdav", feature = "sftp"))]
#[test]
#[serial_test::serial]
fn protocol_session_bucket_listing_revalidates_the_session_key() {
    use crate::storage_api::protocols::client::S3ErrorCode;

    crate::app::gating_test_env::run_large_stack_test("protocol-session-bucket-listing", || async {
        let root = Credentials {
            access_key: "listing-policy-root".into(),
            secret_key: "listing-policy-root-secret".into(),
            status: "on".into(),
            ..Default::default()
        };
        let foreign_root = Credentials {
            access_key: "listing-foreign-root".into(),
            secret_key: "listing-foreign-secret".into(),
            status: "on".into(),
            ..Default::default()
        };
        let (_foreign_temp, foreign_context, _foreign_iam) = protocol_test_context(foreign_root).await;
        crate::runtime_sources::publish_test_app_context(foreign_context);
        let (_temp, context, iam) = protocol_test_context(root).await;
        let store = context.object_store();
        let slot = ServerContextSlot::new();
        assert!(slot.install(context));
        let backend = crate::init::protocol_storage_client_for_server(slot);
        for bucket in ["listing-visible", "listing-hidden"] {
            store
                .make_bucket(bucket, &MakeBucketOptions::default())
                .await
                .expect("create bucket");
        }
        iam.create_user(
            "listing-parent",
            &rustfs_madmin::AddOrUpdateUserReq {
                secret_key: "listing-parent-secret".into(),
                policy: None,
                status: rustfs_madmin::AccountStatus::Enabled,
            },
        )
        .await
        .expect("create parent user");
        let mut allow = json!({
            "Effect":"Allow", "Action":["s3:ListBucket","s3:GetBucketLocation"],
            "Resource":"arn:aws:s3:::listing-visible",
            "Condition":{
                "IpAddress":{"aws:SourceIp":"127.0.0.0/8"},
                "Bool":{"aws:SecureTransport":"true"},
                "StringEquals":{"aws:UserAgent":"sftp-listing-test"}
            }
        });
        iam.set_policy(
            "listing-policy",
            decode_policy(json!({"Version":"2012-10-17","Statement":[allow.clone()]})).expect("parse listing policy"),
        )
        .await
        .expect("save listing policy");
        iam.policy_db_set("listing-parent", UserType::Reg, false, "listing-policy")
            .await
            .expect("attach listing policy");
        iam.new_service_account(
            "listing-parent",
            None,
            rustfs_iam::sys::NewServiceAccountOpts {
                access_key: "listing-service-account".into(),
                secret_key: "listing-service-account-secret".into(),
                ..Default::default()
            },
        )
        .await
        .expect("create service account");
        let identity = iam
            .check_key("listing-service-account")
            .await
            .expect("load service account")
            .0
            .expect("service account exists");
        // The identity is captured once, at login, like a protocol session does.
        let mut session = SessionContext::new(
            ProtocolPrincipal::new(Arc::new(identity)),
            Protocol::Sftp,
            "127.0.0.1".parse().expect("loopback"),
        );
        session
            .request_headers
            .insert("user-agent", "sftp-listing-test".parse().expect("user agent"));
        let list = || backend.list_buckets_for_session(&session, &session.request_headers, session.secure_transport);

        let count = || {
            rustfs_io_metrics::s3_op_metrics_snapshot()
                .into_iter()
                .find(|row| row.op == rustfs_s3_ops::S3Operation::ListBuckets.as_str())
                .map_or(0, |row| row.total)
        };
        let before = count();
        let visible: Vec<_> = list()
            .await
            .expect("bucket-scoped listing")
            .buckets
            .into_iter()
            .map(|b| b.name.as_str().to_owned())
            .collect();
        assert_eq!(visible, ["listing-visible"], "listing is filtered to buckets the principal may list");
        assert_eq!(count() - before, 1, "an accepted session listing is counted once");

        let mut insecure = session.clone();
        insecure.secure_transport = false;
        let mut foreign_ip = session.clone();
        foreign_ip.source_ip = "192.0.2.10".parse().expect("documentation address");
        let mut missing_header = session.clone();
        missing_header.request_headers.remove("user-agent");
        for denied_session in [insecure, foreign_ip, missing_header] {
            let result = backend
                .list_buckets_for_session(&denied_session, &denied_session.request_headers, denied_session.secure_transport)
                .await;
            assert!(
                matches!(&result, Err(e) if *e.code() == S3ErrorCode::AccessDenied),
                "bucket discovery must enforce the session's request conditions: {result:?}"
            );
        }

        allow["Resource"] = json!(["arn:aws:s3:::listing-visible", "arn:aws:s3:::listing-hidden"]);
        iam.set_policy(
            "listing-policy",
            decode_policy(json!({"Version":"2012-10-17","Statement":[allow]})).expect("parse parent policy"),
        )
        .await
        .expect("allow the parent to list both buckets");
        for bucket in ["listing-visible", "listing-hidden"] {
            let session_policy = decode_policy(json!({
                "Version":"2012-10-17",
                "Statement":[{
                    "Effect":"Allow", "Action":["s3:ListBucket","s3:GetBucketLocation"],
                    "Resource":format!("arn:aws:s3:::{bucket}")
                }]
            }))
            .expect("parse service-account policy");
            iam.update_service_account(
                "listing-service-account",
                rustfs_iam::sys::UpdateServiceAccountOpts {
                    session_policy: Some(session_policy),
                    secret_key: None,
                    name: None,
                    description: None,
                    expiration: None,
                    status: None,
                    parent_user: None,
                    allow_site_replicator_account: false,
                },
            )
            .await
            .expect("update the service-account policy after login");
            let visible: Vec<_> = list()
                .await
                .expect("listing with the refreshed session policy")
                .buckets
                .into_iter()
                .map(|b| b.name.as_str().to_owned())
                .collect();
            assert_eq!(visible, [bucket], "listing must use the current service-account claims");
        }

        iam.update_service_account(
            "listing-service-account",
            rustfs_iam::sys::UpdateServiceAccountOpts {
                session_policy: None,
                secret_key: None,
                name: None,
                description: None,
                expiration: None,
                status: Some("off".into()),
                parent_user: None,
                allow_site_replicator_account: false,
            },
        )
        .await
        .expect("disable service account");

        let before = count();
        let after_disable = list().await;
        assert!(
            matches!(&after_disable, Err(e) if *e.code() == S3ErrorCode::AccessDenied),
            "a key disabled after login must stop listing buckets: {after_disable:?}"
        );

        assert_eq!(count() - before, 0, "session-key refusal precedes operation dispatch");

        #[cfg(feature = "webdav")]
        {
            let mut webdav_session = session.clone();
            webdav_session.protocol = Protocol::WebDav;
            let capacity = backend
                .session_capacity_view(&webdav_session, &webdav_session.request_headers, webdav_session.secure_transport)
                .await;
            assert!(
                matches!(&capacity, Err(e) if *e.code() == S3ErrorCode::AccessDenied),
                "quota discovery must revalidate the session key before reading capacity: {capacity:?}"
            );
        }
    });
}

#[cfg(feature = "webdav")]
#[test]
#[serial_test::serial]
fn protocol_capacity_view_uses_server_context_for_empty_listing() {
    crate::app::gating_test_env::run_large_stack_test("protocol-capacity-listing-context", || async {
        let root = Credentials {
            access_key: "capacity-listing-root".into(),
            secret_key: "capacity-listing-root-secret".into(),
            status: "on".into(),
            ..Default::default()
        };
        let (_temp, context, _iam) = protocol_test_context(root.clone()).await;
        let slot = ServerContextSlot::new();
        assert!(slot.install(context));
        let backend = crate::init::protocol_storage_client_for_server(slot);
        let session = SessionContext::new(
            ProtocolPrincipal::new(Arc::new(rustfs_policy::auth::UserIdentity {
                credentials: root,
                ..Default::default()
            })),
            Protocol::WebDav,
            "127.0.0.1".parse().expect("loopback"),
        );

        let capacity = backend
            .session_capacity_view(&session, &session.request_headers, session.secure_transport)
            .await
            .expect("capacity discovery uses the server's IAM context")
            .expect("capacity view is supported");
        assert!(capacity.buckets.is_empty(), "a server with no user buckets has an empty capacity view");
    });
}
