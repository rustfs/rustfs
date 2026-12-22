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

//! Verifies that `RUSTFS_OUTBOUND_ALLOW_ORIGINS` can explicitly allow exact
//! private-network origins for every non-HTTP target configuration validator,
//! while non-overridable metadata destinations stay blocked.

use rustfs_config::server_config::KVS;
use rustfs_config::{
    AMQP_EXCHANGE, AMQP_ROUTING_KEY, AMQP_URL, KAFKA_BROKERS, KAFKA_TOPIC, MQTT_BROKER, MQTT_TLS_POLICY, MQTT_TOPIC,
    MYSQL_DSN_STRING, MYSQL_TABLE, NATS_ADDRESS, NATS_SUBJECT, POSTGRES_DSN_STRING, POSTGRES_TABLE, PULSAR_BROKER, PULSAR_TOPIC,
    REDIS_CHANNEL, REDIS_URL,
};
use rustfs_targets::config::{
    build_mqtt_args, build_nats_args, validate_amqp_config, validate_kafka_config, validate_mqtt_config, validate_mysql_config,
    validate_nats_config, validate_postgres_config, validate_pulsar_config, validate_redis_config,
};
use rustfs_targets::target::TargetType;
use rustfs_utils::egress::ENV_OUTBOUND_ALLOW_ORIGINS;

const ALLOWED_ORIGINS: &str = "mqtt://192.168.1.20:1883,amqp://192.168.1.20:5672,kafka://192.168.1.20:9092,redis://192.168.1.20:6379,postgres://192.168.1.20:5432,mysql://192.168.1.20:3306,nats://192.168.1.20:4222,pulsar://192.168.1.20:6650,mqtt://169.254.169.254:1883,tls://192.168.1.20:8883,tls://192.168.1.20:4222";

fn kvs(pairs: &[(&str, &str)]) -> KVS {
    let mut config = KVS::new();
    for (key, value) in pairs {
        config.insert((*key).to_string(), (*value).to_string());
    }
    config
}

#[test]
fn allowlisted_private_non_http_targets_validate() {
    const CHILD_ENV: &str = "RUSTFS_TEST_TARGET_ALLOWLIST_CHILD";
    if std::env::var_os(CHILD_ENV).is_none() {
        let output = std::process::Command::new(std::env::current_exe().expect("current test binary"))
            .args(["--exact", "allowlisted_private_non_http_targets_validate", "--nocapture"])
            .env(CHILD_ENV, "1")
            .env(ENV_OUTBOUND_ALLOW_ORIGINS, ALLOWED_ORIGINS)
            .output()
            .expect("run isolated target allowlist test");
        let stdout = String::from_utf8_lossy(&output.stdout);
        assert!(
            output.status.success() && stdout.contains("1 passed"),
            "{stdout}{}",
            String::from_utf8_lossy(&output.stderr)
        );
        return;
    }

    let amqp = kvs(&[
        (AMQP_URL, "amqp://192.168.1.20:5672/%2f"),
        (AMQP_EXCHANGE, "events"),
        (AMQP_ROUTING_KEY, "objects"),
    ]);
    validate_amqp_config(&amqp, "").expect("allowlisted private AMQP broker should validate");

    let kafka = kvs(&[(KAFKA_BROKERS, "192.168.1.20:9092"), (KAFKA_TOPIC, "events")]);
    validate_kafka_config(&kafka, "").expect("allowlisted private Kafka broker should validate");
    let kafka_decimal_alias = kvs(&[(KAFKA_BROKERS, "3232235796:9092"), (KAFKA_TOPIC, "events")]);
    validate_kafka_config(&kafka_decimal_alias, "").expect("canonical alternate IPv4 should match the exact origin");

    let mqtt = kvs(&[(MQTT_BROKER, "mqtt://192.168.1.20:1883"), (MQTT_TOPIC, "events")]);
    validate_mqtt_config(&mqtt).expect("allowlisted private MQTT broker should validate");
    build_mqtt_args(&mqtt, "", TargetType::NotifyEvent).expect("allowlisted private MQTT broker should build");
    let mqtt_tls = kvs(&[
        (MQTT_BROKER, "tls://192.168.1.20"),
        (MQTT_TLS_POLICY, "system_ca"),
        (MQTT_TOPIC, "events"),
    ]);
    validate_mqtt_config(&mqtt_tls).expect("portless MQTT tls:// uses the 8883 default origin");
    build_mqtt_args(&mqtt_tls, "", TargetType::NotifyEvent).expect("allowlisted MQTT tls broker should build");

    let nats = kvs(&[(NATS_ADDRESS, "nats://192.168.1.20:4222"), (NATS_SUBJECT, "events")]);
    validate_nats_config(&nats, "").expect("allowlisted private NATS server should validate");
    build_nats_args(&nats, "", TargetType::NotifyEvent).expect("allowlisted private NATS server should build");
    let nats_tls = kvs(&[(NATS_ADDRESS, "tls://192.168.1.20"), (NATS_SUBJECT, "events")]);
    validate_nats_config(&nats_tls, "").expect("portless NATS tls:// uses the 4222 default origin");
    build_nats_args(&nats_tls, "", TargetType::NotifyEvent).expect("allowlisted NATS tls server should build");

    let pulsar = kvs(&[(PULSAR_BROKER, "pulsar://192.168.1.20:6650"), (PULSAR_TOPIC, "events")]);
    validate_pulsar_config(&pulsar, "").expect("allowlisted private Pulsar broker should validate");

    let redis = kvs(&[
        (REDIS_URL, "redis://user:pass@192.168.1.20:6379/0"),
        (REDIS_CHANNEL, "events"),
    ]);
    validate_redis_config(&redis, "", "events").expect("allowlisted private Redis server should validate");
    #[cfg(unix)]
    for redis_unix_url in ["unix:///tmp/rustfs-redis.sock", "redis+unix:///tmp/rustfs-redis.sock"] {
        let redis_unix = kvs(&[(REDIS_URL, redis_unix_url), (REDIS_CHANNEL, "events")]);
        validate_redis_config(&redis_unix, "", "events")
            .unwrap_or_else(|err| panic!("local Redis unix socket should validate ({redis_unix_url}): {err}"));
    }

    let postgres = kvs(&[
        (POSTGRES_DSN_STRING, "postgres://user:pass@192.168.1.20:5432/db"),
        (POSTGRES_TABLE, "events"),
    ]);
    validate_postgres_config(&postgres, "").expect("allowlisted private PostgreSQL server should validate");

    let mysql = kvs(&[
        (MYSQL_DSN_STRING, "user:pass@tcp(192.168.1.20:3306)/db"),
        (MYSQL_TABLE, "events"),
    ]);
    validate_mysql_config(&mysql, "").expect("allowlisted private MySQL server should validate");

    for config in [
        kvs(&[(MQTT_BROKER, "mqtt://192.168.1.20:1884"), (MQTT_TOPIC, "events")]),
        kvs(&[(MQTT_BROKER, "mqtt://2852039166:1883"), (MQTT_TOPIC, "events")]),
        kvs(&[
            (MQTT_BROKER, "mqtt://[64:ff9b::169.254.169.254]:1883"),
            (MQTT_TOPIC, "events"),
        ]),
        kvs(&[(MQTT_BROKER, "mqtt://169.254.169.254%2e%2e:1883"), (MQTT_TOPIC, "events")]),
    ] {
        let err = validate_mqtt_config(&config).expect_err("mismatched or metadata destination must stay rejected");
        let message = err.to_string();
        assert!(message.contains("not allowed"), "unexpected rejection message: {message}");
    }

    for config in [
        kvs(&[
            (KAFKA_BROKERS, "192.168.1.20:9092,169.254.169.254:9092"),
            (KAFKA_TOPIC, "events"),
        ]),
        kvs(&[
            (KAFKA_BROKERS, "192.168.1.20:9092,192.168.1.21:9092"),
            (KAFKA_TOPIC, "events"),
        ]),
    ] {
        let err = validate_kafka_config(&config, "").expect_err("every broker in a mixed Kafka list must be checked");
        let message = err.to_string();
        assert!(message.contains("not allowed"), "unexpected Kafka rejection message: {message}");
    }
}
