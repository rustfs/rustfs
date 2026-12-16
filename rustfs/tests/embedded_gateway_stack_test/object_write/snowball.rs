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

use super::{WireAnswer, WireClient};
use crate::{GATEWAY, USER_SECRET_KEY, create_user_without_a_policy, get_global_app_context, s3_client, with_stack};
use aws_sdk_s3::primitives::ByteStream;
use rustfs_ecstore::api::bucket::quota::{BucketQuota, checker::QuotaChecker};
use rustfs_storage_api::NamespaceLocking;
use std::time::Duration;
use tokio_tar::{EntryType, Header};

const TAIL_SIZE: usize = 17 * 1024 * 1024;
const HEADERS: [(&str, &str); 2] = [
    ("x-amz-meta-snowball-auto-extract", "true"),
    ("x-amz-content-sha256", "UNSIGNED-PAYLOAD"),
];

fn archive_header(path: &str, size: usize) -> Header {
    let mut header = Header::new_ustar();
    header.set_path(path).expect("valid member path");
    header.set_entry_type(EntryType::Regular);
    header.set_size(size as u64);
    header.set_mode(0o600);
    header.set_cksum();
    header
}

fn assert_refusal(reply: &WireAnswer, status: u16, code: &str) {
    assert_eq!(reply.status, status, "{}", reply.body);
    assert!(reply.body.contains(&format!("<Code>{code}</Code>")), "{}", reply.body);
    assert_eq!(reply.headers.get("connection").map(String::as_str), Some("close"));
}

#[test]
fn snowball_large_unread_tail_preserves_application_refusals() {
    with_stack(GATEWAY, |server| async move {
        let bucket = "snowball-gateway-refusal";
        let user = "snowball-archive-only";
        let endpoint = server.endpoint();
        let archive = format!("/{bucket}/archive.tar");
        let client = s3_client(&endpoint, server.access_key(), server.secret_key());
        client.create_bucket().bucket(bucket).send().await.expect("create bucket");

        let context = get_global_app_context().expect("embedded server context");
        let root = WireClient {
            endpoint: &endpoint,
            access_key: server.access_key(),
            secret_key: server.secret_key(),
        };
        // Send only the first member. Skipping its quota error would leave the server waiting for
        // the next header instead of returning a refusal.
        let mut prefix = Vec::new();
        prefix.extend_from_slice(archive_header("first-member", 512).as_bytes());
        prefix.extend_from_slice(&[b'x'; 512]);
        let declared = prefix.len() + 512 + TAIL_SIZE + 1024;

        let store = context.object_store();
        let member_lock = store
            .new_ns_lock(bucket, "first-member")
            .await
            .expect("member namespace lock");
        let guard = member_lock
            .get_write_lock(Duration::from_secs(1))
            .await
            .expect("hold member namespace lock");
        let reply = root.put_prefix(&archive, &prefix, &HEADERS, declared).await;
        assert_refusal(&reply, 503, "ServiceUnavailable");
        assert_eq!(
            reply.headers.get("x-rustfs-error-cause").map(String::as_str),
            Some("namespace_lock_timeout")
        );
        drop(guard);

        let metadata = context.bucket_metadata().handle().expect("bucket metadata system");
        QuotaChecker::new(metadata)
            .set_quota_config(bucket, BucketQuota::new(Some(1024)))
            .await
            .expect("set durable quota before writing");
        rustfs_ecstore::api::set_disk::test_util::initialize_quota_ledger_for_test(store, bucket)
            .await
            .expect("initialize the quota ledger");
        client
            .put_object()
            .bucket(bucket)
            .key("retained")
            .body(ByteStream::from_static(&[b'a'; 768]))
            .send()
            .await
            .expect("charge space to the durable quota ledger");

        create_user_without_a_policy(user).await;
        let document = serde_json::json!({
            "Version": "2012-10-17",
            "Statement": [{
                "Effect": "Allow",
                "Action": ["s3:PutObject"],
                "Resource": [format!("arn:aws:s3:::{bucket}/archive.tar")],
            }],
        });
        let policy = rustfs_policy::policy::Policy::parse_config(document.to_string().as_bytes()).expect("archive-only policy");
        let iam = context.iam().handle();
        iam.set_policy(user, policy).await.expect("store policy");
        iam.policy_db_set(user, rustfs_iam::store::UserType::Reg, false, user)
            .await
            .expect("attach policy");

        let restricted = WireClient {
            endpoint: &endpoint,
            access_key: user,
            secret_key: USER_SECRET_KEY,
        };
        let reply = restricted.put_prefix(&archive, &prefix, &HEADERS, declared).await;
        assert_refusal(&reply, 403, "AccessDenied");

        let headers = [HEADERS[0], HEADERS[1], ("x-amz-meta-snowball-ignore-errors", "true")];
        // The first member fits an empty bucket. Its net growth exceeds the durable ledger's remaining space.
        let reply = root.put_prefix(&archive, &prefix, &headers, declared).await;
        assert_refusal(&reply, 400, "InvalidRequest");
        assert!(reply.body.contains("Bucket quota exceeded"), "{}", reply.body);

        let objects = client.list_objects_v2().bucket(bucket).send().await.expect("list bucket");
        let keys: Vec<_> = objects.contents().iter().filter_map(|object| object.key()).collect();
        assert_eq!(keys, ["retained"], "the rejected archive must not publish a member");
        server.shutdown().await;
    });
}
