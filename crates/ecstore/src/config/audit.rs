//  Copyright 2024 RustFS Team
//
//  Licensed under the Apache License, Version 2.0 (the "License");
//  you may not use this file except in compliance with the License.
//  You may obtain a copy of the License at
//
//      http://www.apache.org/licenses/LICENSE-2.0
//
//  Unless required by applicable law or agreed to in writing, software
//  distributed under the License is distributed on an "AS IS" BASIS,
//  WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
//  See the License for the specific language governing permissions and
//  limitations under the License.

use super::kv;
use super::target_defaults::{amqp_kvs, kafka_kvs, mysql_kvs, nats_kvs, postgres_kvs, pulsar_kvs, redis_kvs};
use rustfs_config::audit::AUDIT_REDIS_DEFAULT_CHANNEL;
use rustfs_config::server_config::KVS;
use rustfs_config::{
    COMMENT_KEY, DEFAULT_LIMIT, ENABLE_KEY, EVENT_DEFAULT_DIR, EnableState, MQTT_BROKER, MQTT_KEEP_ALIVE_INTERVAL, MQTT_PASSWORD,
    MQTT_QOS, MQTT_QUEUE_DIR, MQTT_QUEUE_LIMIT, MQTT_RECONNECT_INTERVAL, MQTT_TLS_CA, MQTT_TLS_CLIENT_CERT, MQTT_TLS_CLIENT_KEY,
    MQTT_TLS_POLICY, MQTT_TLS_TRUST_LEAF_AS_CA, MQTT_TOPIC, MQTT_USERNAME, MQTT_WS_PATH_ALLOWLIST, WEBHOOK_AUTH_TOKEN,
    WEBHOOK_BATCH_SIZE, WEBHOOK_CLIENT_CA, WEBHOOK_CLIENT_CERT, WEBHOOK_CLIENT_KEY, WEBHOOK_ENDPOINT, WEBHOOK_HTTP_TIMEOUT,
    WEBHOOK_MAX_RETRY, WEBHOOK_QUEUE_DIR, WEBHOOK_QUEUE_LIMIT, WEBHOOK_RETRY_INTERVAL, WEBHOOK_SKIP_TLS_VERIFY,
};
use std::sync::LazyLock;

#[allow(clippy::declare_interior_mutable_const)]
/// Default KVS for audit webhook settings.
///
/// `WEBHOOK_BATCH_SIZE`/`WEBHOOK_MAX_RETRY`/`WEBHOOK_RETRY_INTERVAL`/`WEBHOOK_HTTP_TIMEOUT`
/// are audit webhook settings. Bucket event webhooks use
/// [`crate::config::notify::DEFAULT_NOTIFY_WEBHOOK_KVS`], which omits these keys.
/// MinIO makes the same distinction between `DefaultAuditWebhookKVS` in
/// `internal/logger/config.go` and `DefaultWebhookKVS` in `internal/config/notify/parse.go`.
/// Its audit defaults are also `"1"`/`"0"`/`"3s"`/`"5s"` (backlog#2054).
pub static DEFAULT_AUDIT_WEBHOOK_KVS: LazyLock<KVS> = LazyLock::new(|| {
    KVS(vec![
        kv(ENABLE_KEY, EnableState::Off.to_string(), false),
        kv(WEBHOOK_ENDPOINT, "", false),
        kv(WEBHOOK_AUTH_TOKEN, "", true), // Sensitive field; matches notify's webhook auth_token (backlog#2054)
        kv(WEBHOOK_CLIENT_CERT, "", false),
        kv(WEBHOOK_CLIENT_KEY, "", false),
        kv(WEBHOOK_CLIENT_CA, "", false),
        kv(WEBHOOK_SKIP_TLS_VERIFY, EnableState::Off.to_string(), false),
        kv(WEBHOOK_BATCH_SIZE, "1", false),
        kv(WEBHOOK_QUEUE_LIMIT, DEFAULT_LIMIT.to_string(), false),
        kv(WEBHOOK_QUEUE_DIR, EVENT_DEFAULT_DIR, false),
        kv(WEBHOOK_MAX_RETRY, "0", false),
        kv(WEBHOOK_RETRY_INTERVAL, "3s", false),
        kv(WEBHOOK_HTTP_TIMEOUT, "5s", false),
        kv(COMMENT_KEY, "", false),
    ])
});

#[allow(clippy::declare_interior_mutable_const)]
/// Default KVS for audit MQTT settings.
///
/// `MQTT_QOS`/`MQTT_KEEP_ALIVE_INTERVAL`/`MQTT_RECONNECT_INTERVAL` default to a stronger
/// delivery posture here (`"1"`/`"60s"`/`"5s"`) than
/// [`crate::config::notify::DEFAULT_NOTIFY_MQTT_KVS`] (`"0"`/`"0s"`/`"0s"`, which matches
/// MinIO's own `DefaultMQTTKVS` in `internal/config/notify/parse.go` byte-for-byte). MinIO has
/// no MQTT audit target to compare against — audit-over-MQTT is a RustFS-original addition —
/// so this divergence cannot be checked against upstream; it is intentional (audit favors
/// at-least-once delivery and faster reconnect over notify's opt-in defaults), not a
/// copy/paste gap (backlog#2054).
pub static DEFAULT_AUDIT_MQTT_KVS: LazyLock<KVS> = LazyLock::new(|| {
    KVS(vec![
        kv(ENABLE_KEY, EnableState::Off.to_string(), false),
        kv(MQTT_BROKER, "", false),
        kv(MQTT_TOPIC, "", false),
        kv(MQTT_USERNAME, "", false),
        kv(MQTT_PASSWORD, "", true), // Sensitive field
        kv(MQTT_QOS, "1", false),
        kv(MQTT_KEEP_ALIVE_INTERVAL, "60s", false),
        kv(MQTT_RECONNECT_INTERVAL, "5s", false),
        kv(MQTT_QUEUE_DIR, EVENT_DEFAULT_DIR, false),
        kv(MQTT_QUEUE_LIMIT, DEFAULT_LIMIT.to_string(), false),
        kv(MQTT_TLS_POLICY, "", true),
        kv(MQTT_TLS_CA, "", true),
        kv(MQTT_TLS_CLIENT_CERT, "", true),
        kv(MQTT_TLS_CLIENT_KEY, "", true),
        kv(MQTT_TLS_TRUST_LEAF_AS_CA, "", true),
        kv(MQTT_WS_PATH_ALLOWLIST, "", true),
        kv(COMMENT_KEY, "", false),
    ])
});

// The remaining targets declare the same defaults as notify, so both sides build them from
// `target_defaults`. Redis and mysql pass in the single default that audit and notify disagree on.
pub static DEFAULT_AUDIT_AMQP_KVS: LazyLock<KVS> = LazyLock::new(amqp_kvs);

pub static DEFAULT_AUDIT_NATS_KVS: LazyLock<KVS> = LazyLock::new(nats_kvs);

pub static DEFAULT_AUDIT_PULSAR_KVS: LazyLock<KVS> = LazyLock::new(pulsar_kvs);

pub static DEFAULT_AUDIT_REDIS_KVS: LazyLock<KVS> = LazyLock::new(|| redis_kvs(AUDIT_REDIS_DEFAULT_CHANNEL));

pub static DEFAULT_AUDIT_POSTGRES_KVS: LazyLock<KVS> = LazyLock::new(postgres_kvs);

pub static DEFAULT_AUDIT_KAFKA_KVS: LazyLock<KVS> = LazyLock::new(kafka_kvs);

pub static DEFAULT_AUDIT_MYSQL_KVS: LazyLock<KVS> = LazyLock::new(|| mysql_kvs("rustfs_audit_logs"));
