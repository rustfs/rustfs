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

use super::kv;
use super::target_defaults::{amqp_kvs, kafka_kvs, mysql_kvs, nats_kvs, postgres_kvs, pulsar_kvs, redis_kvs};
use rustfs_config::notify::NOTIFY_REDIS_DEFAULT_CHANNEL;
use rustfs_config::server_config::KVS;
use rustfs_config::{
    COMMENT_KEY, DEFAULT_LIMIT, ENABLE_KEY, EVENT_DEFAULT_DIR, EnableState, MQTT_BROKER, MQTT_KEEP_ALIVE_INTERVAL, MQTT_PASSWORD,
    MQTT_QOS, MQTT_QUEUE_DIR, MQTT_QUEUE_LIMIT, MQTT_RECONNECT_INTERVAL, MQTT_TLS_CA, MQTT_TLS_CLIENT_CERT, MQTT_TLS_CLIENT_KEY,
    MQTT_TLS_POLICY, MQTT_TLS_TRUST_LEAF_AS_CA, MQTT_TOPIC, MQTT_USERNAME, MQTT_WS_PATH_ALLOWLIST, WEBHOOK_AUTH_TOKEN,
    WEBHOOK_CLIENT_CA, WEBHOOK_CLIENT_CERT, WEBHOOK_CLIENT_KEY, WEBHOOK_ENDPOINT, WEBHOOK_QUEUE_DIR, WEBHOOK_QUEUE_LIMIT,
    WEBHOOK_SKIP_TLS_VERIFY,
};
use std::sync::LazyLock;

/// The default configuration collection of webhooks，
/// Initialized only once during the program life cycle, enabling high-performance lazy loading.
///
/// This table has no `batch_size`/`max_retry`/`retry_interval`/`http_timeout` keys, unlike
/// [`crate::config::audit::DEFAULT_AUDIT_WEBHOOK_KVS`]. MinIO's
/// `DefaultWebhookKVS` in `internal/config/notify/parse.go` also
/// omits them while `internal/logger/config.go`'s `DefaultAuditWebhookKVS` carries them.
/// Intentional, not a copy/paste gap (backlog#2054).
pub static DEFAULT_NOTIFY_WEBHOOK_KVS: LazyLock<KVS> = LazyLock::new(|| {
    KVS(vec![
        kv(ENABLE_KEY, EnableState::Off.to_string(), false),
        kv(WEBHOOK_ENDPOINT, "", false),
        // Sensitive information such as authentication tokens is hidden when the value is empty, enhancing security
        kv(WEBHOOK_AUTH_TOKEN, "", true),
        kv(WEBHOOK_QUEUE_LIMIT, DEFAULT_LIMIT.to_string(), false),
        kv(WEBHOOK_QUEUE_DIR, EVENT_DEFAULT_DIR, false),
        kv(WEBHOOK_CLIENT_CERT, "", false),
        kv(WEBHOOK_CLIENT_KEY, "", false),
        kv(WEBHOOK_CLIENT_CA, "", false),
        kv(WEBHOOK_SKIP_TLS_VERIFY, EnableState::Off.to_string(), false),
        kv(COMMENT_KEY, "", false),
    ])
});

/// MQTT's default configuration collection
///
/// `MQTT_QOS`/`MQTT_KEEP_ALIVE_INTERVAL`/`MQTT_RECONNECT_INTERVAL` default to `"0"`/`"0s"`/`"0s"`
/// here, matching MinIO's `DefaultMQTTKVS` in `internal/config/notify/parse.go`.
/// [`crate::config::audit::DEFAULT_AUDIT_MQTT_KVS`] configures the separate audit target,
/// which has its own defaults and no MinIO equivalent (backlog#2054).
pub static DEFAULT_NOTIFY_MQTT_KVS: LazyLock<KVS> = LazyLock::new(|| {
    KVS(vec![
        kv(ENABLE_KEY, EnableState::Off.to_string(), false),
        kv(MQTT_BROKER, "", false),
        kv(MQTT_TOPIC, "", false),
        // Sensitive information such as passwords are hidden when the value is empty
        kv(MQTT_PASSWORD, "", true),
        kv(MQTT_USERNAME, "", false),
        kv(MQTT_QOS, "0", false),
        kv(MQTT_KEEP_ALIVE_INTERVAL, "0s", false),
        kv(MQTT_RECONNECT_INTERVAL, "0s", false),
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

pub static DEFAULT_NOTIFY_AMQP_KVS: LazyLock<KVS> = LazyLock::new(amqp_kvs);

pub static DEFAULT_NOTIFY_NATS_KVS: LazyLock<KVS> = LazyLock::new(nats_kvs);

pub static DEFAULT_NOTIFY_PULSAR_KVS: LazyLock<KVS> = LazyLock::new(pulsar_kvs);

pub static DEFAULT_NOTIFY_REDIS_KVS: LazyLock<KVS> = LazyLock::new(|| redis_kvs(NOTIFY_REDIS_DEFAULT_CHANNEL));

pub static DEFAULT_NOTIFY_POSTGRES_KVS: LazyLock<KVS> = LazyLock::new(postgres_kvs);

pub static DEFAULT_NOTIFY_KAFKA_KVS: LazyLock<KVS> = LazyLock::new(kafka_kvs);

/// MySQL notification target default configuration
pub static DEFAULT_NOTIFY_MYSQL_KVS: LazyLock<KVS> = LazyLock::new(|| mysql_kvs("rustfs_events"));
