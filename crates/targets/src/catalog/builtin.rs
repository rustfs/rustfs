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

use crate::plugin::PluginEvent;
use crate::plugin::{
    BuiltinTargetAdminDescriptor, BuiltinTargetDescriptor, TargetAdminMetadata, TargetPluginDescriptor, TargetRequestValidator,
    boxed_target,
};
use crate::target::{ChannelTargetType, TargetType};
use rustfs_config::audit::{
    AUDIT_AMQP_KEYS, AUDIT_KAFKA_KEYS, AUDIT_MQTT_KEYS, AUDIT_MYSQL_KEYS, AUDIT_NATS_KEYS, AUDIT_POSTGRES_KEYS,
    AUDIT_PULSAR_KEYS, AUDIT_REDIS_DEFAULT_CHANNEL, AUDIT_REDIS_KEYS, AUDIT_WEBHOOK_KEYS,
};
use rustfs_config::notify::{
    NOTIFY_AMQP_KEYS, NOTIFY_AMQP_SUB_SYS, NOTIFY_KAFKA_KEYS, NOTIFY_KAFKA_SUB_SYS, NOTIFY_MQTT_KEYS, NOTIFY_MQTT_SUB_SYS,
    NOTIFY_MYSQL_KEYS, NOTIFY_MYSQL_SUB_SYS, NOTIFY_NATS_KEYS, NOTIFY_NATS_SUB_SYS, NOTIFY_POSTGRES_KEYS,
    NOTIFY_POSTGRES_SUB_SYS, NOTIFY_PULSAR_KEYS, NOTIFY_PULSAR_SUB_SYS, NOTIFY_REDIS_DEFAULT_CHANNEL, NOTIFY_REDIS_KEYS,
    NOTIFY_REDIS_SUB_SYS, NOTIFY_WEBHOOK_KEYS, NOTIFY_WEBHOOK_SUB_SYS,
};
use rustfs_config::{
    AUDIT_DEFAULT_DIR, EVENT_DEFAULT_DIR,
    audit::{
        AUDIT_AMQP_SUB_SYS, AUDIT_KAFKA_SUB_SYS, AUDIT_MQTT_SUB_SYS, AUDIT_MYSQL_SUB_SYS, AUDIT_NATS_SUB_SYS,
        AUDIT_POSTGRES_SUB_SYS, AUDIT_PULSAR_SUB_SYS, AUDIT_REDIS_SUB_SYS, AUDIT_WEBHOOK_SUB_SYS,
    },
};

use crate::config::{
    build_amqp_args, build_kafka_args, build_mqtt_args, build_mysql_args, build_nats_args, build_postgres_args,
    build_pulsar_args, build_redis_args, build_webhook_args, validate_amqp_config, validate_kafka_config, validate_mqtt_config,
    validate_mysql_config, validate_nats_config, validate_postgres_config, validate_pulsar_config, validate_redis_config,
    validate_webhook_config,
};

// Registration order, accepted fields, and delivery defaults belong to the
// domain. Both admin discovery and runtime registration use these same rows.
struct BuiltinCatalog {
    target_type: TargetType,
    queue_dir: &'static str,
    redis_channel: &'static str,
    channels: &'static [(ChannelTargetType, &'static str, &'static [&'static str])],
}

static AUDIT: BuiltinCatalog = BuiltinCatalog {
    target_type: TargetType::AuditLog,
    queue_dir: AUDIT_DEFAULT_DIR,
    redis_channel: AUDIT_REDIS_DEFAULT_CHANNEL,
    channels: &[
        (ChannelTargetType::Amqp, AUDIT_AMQP_SUB_SYS, AUDIT_AMQP_KEYS),
        (ChannelTargetType::Webhook, AUDIT_WEBHOOK_SUB_SYS, AUDIT_WEBHOOK_KEYS),
        (ChannelTargetType::Mqtt, AUDIT_MQTT_SUB_SYS, AUDIT_MQTT_KEYS),
        (ChannelTargetType::Nats, AUDIT_NATS_SUB_SYS, AUDIT_NATS_KEYS),
        (ChannelTargetType::Pulsar, AUDIT_PULSAR_SUB_SYS, AUDIT_PULSAR_KEYS),
        (ChannelTargetType::Kafka, AUDIT_KAFKA_SUB_SYS, AUDIT_KAFKA_KEYS),
        (ChannelTargetType::Redis, AUDIT_REDIS_SUB_SYS, AUDIT_REDIS_KEYS),
        (ChannelTargetType::MySql, AUDIT_MYSQL_SUB_SYS, AUDIT_MYSQL_KEYS),
        (ChannelTargetType::Postgres, AUDIT_POSTGRES_SUB_SYS, AUDIT_POSTGRES_KEYS),
    ],
};

static NOTIFY: BuiltinCatalog = BuiltinCatalog {
    target_type: TargetType::NotifyEvent,
    queue_dir: EVENT_DEFAULT_DIR,
    redis_channel: NOTIFY_REDIS_DEFAULT_CHANNEL,
    channels: &[
        (ChannelTargetType::Webhook, NOTIFY_WEBHOOK_SUB_SYS, NOTIFY_WEBHOOK_KEYS),
        (ChannelTargetType::Amqp, NOTIFY_AMQP_SUB_SYS, NOTIFY_AMQP_KEYS),
        (ChannelTargetType::Kafka, NOTIFY_KAFKA_SUB_SYS, NOTIFY_KAFKA_KEYS),
        (ChannelTargetType::Mqtt, NOTIFY_MQTT_SUB_SYS, NOTIFY_MQTT_KEYS),
        (ChannelTargetType::MySql, NOTIFY_MYSQL_SUB_SYS, NOTIFY_MYSQL_KEYS),
        (ChannelTargetType::Nats, NOTIFY_NATS_SUB_SYS, NOTIFY_NATS_KEYS),
        (ChannelTargetType::Postgres, NOTIFY_POSTGRES_SUB_SYS, NOTIFY_POSTGRES_KEYS),
        (ChannelTargetType::Redis, NOTIFY_REDIS_SUB_SYS, NOTIFY_REDIS_KEYS),
        (ChannelTargetType::Pulsar, NOTIFY_PULSAR_SUB_SYS, NOTIFY_PULSAR_KEYS),
    ],
};

impl BuiltinCatalog {
    fn request_validator(&self, channel: &ChannelTargetType) -> TargetRequestValidator {
        match channel {
            ChannelTargetType::Amqp => TargetRequestValidator::Amqp(self.target_type),
            ChannelTargetType::Webhook => TargetRequestValidator::Webhook,
            ChannelTargetType::Mqtt => TargetRequestValidator::Mqtt,
            ChannelTargetType::Nats => TargetRequestValidator::Nats(self.target_type),
            ChannelTargetType::Pulsar => TargetRequestValidator::Pulsar(self.target_type),
            ChannelTargetType::Kafka => TargetRequestValidator::Kafka(self.target_type),
            ChannelTargetType::Redis => TargetRequestValidator::Redis {
                default_channel: self.redis_channel,
                target_type: self.target_type,
            },
            ChannelTargetType::MySql => TargetRequestValidator::MySql(self.target_type),
            ChannelTargetType::Postgres => TargetRequestValidator::Postgres(self.target_type),
        }
    }

    fn admin_descriptors(&self) -> Vec<BuiltinTargetAdminDescriptor> {
        self.channels
            .iter()
            .map(|(channel, subsystem, fields)| {
                BuiltinTargetAdminDescriptor::new(
                    crate::manifest::builtin_target_manifest(channel.as_str()),
                    fields,
                    TargetAdminMetadata::new(subsystem, self.request_validator(channel)),
                )
            })
            .collect()
    }

    fn descriptors<E: PluginEvent>(&'static self) -> Vec<BuiltinTargetDescriptor<E>> {
        self.channels
            .iter()
            .map(|(channel, subsystem, fields)| {
                BuiltinTargetDescriptor::new(subsystem, self.request_validator(channel), self.plugin(channel, fields))
            })
            .collect()
    }

    fn plugin<E: PluginEvent>(
        &'static self,
        channel: &ChannelTargetType,
        fields: &'static [&'static str],
    ) -> TargetPluginDescriptor<E> {
        let name = channel.as_str();
        match channel {
            ChannelTargetType::Amqp => TargetPluginDescriptor::new(
                name,
                fields,
                move |config| validate_amqp_config(config, self.queue_dir),
                move |id, config| {
                    let args = build_amqp_args(config, self.queue_dir, self.target_type)?;
                    Ok(boxed_target(crate::target::amqp::AMQPTarget::<E>::new(id, args)?))
                },
            ),
            ChannelTargetType::Webhook => TargetPluginDescriptor::new(
                name,
                fields,
                move |config| validate_webhook_config(config, self.queue_dir),
                move |id, config| {
                    let args = build_webhook_args(config, self.queue_dir, self.target_type)?;
                    Ok(boxed_target(crate::target::webhook::WebhookTarget::<E>::new(id, args)?))
                },
            ),
            ChannelTargetType::Mqtt => TargetPluginDescriptor::new(name, fields, validate_mqtt_config, move |id, config| {
                let args = build_mqtt_args(config, self.queue_dir, self.target_type)?;
                Ok(boxed_target(crate::target::mqtt::MQTTTarget::<E>::new(id, args)?))
            }),
            ChannelTargetType::Nats => TargetPluginDescriptor::new(
                name,
                fields,
                move |config| validate_nats_config(config, self.queue_dir),
                move |id, config| {
                    let args = build_nats_args(config, self.queue_dir, self.target_type)?;
                    Ok(boxed_target(crate::target::nats::NATSTarget::<E>::new(id, args)?))
                },
            ),
            ChannelTargetType::Pulsar => TargetPluginDescriptor::new(
                name,
                fields,
                move |config| validate_pulsar_config(config, self.queue_dir),
                move |id, config| {
                    let args = build_pulsar_args(config, self.queue_dir, self.target_type)?;
                    Ok(boxed_target(crate::target::pulsar::PulsarTarget::<E>::new(id, args)?))
                },
            ),
            ChannelTargetType::Kafka => TargetPluginDescriptor::new(
                name,
                fields,
                move |config| validate_kafka_config(config, self.queue_dir),
                move |id, config| {
                    let args = build_kafka_args(config, self.queue_dir, self.target_type)?;
                    Ok(boxed_target(crate::target::kafka::KafkaTarget::<E>::new(id, args)?))
                },
            ),
            ChannelTargetType::Redis => TargetPluginDescriptor::new(
                name,
                fields,
                move |config| validate_redis_config(config, self.queue_dir, self.redis_channel),
                move |id, config| {
                    let args = build_redis_args(config, self.queue_dir, self.redis_channel, self.target_type)?;
                    Ok(boxed_target(crate::target::redis::RedisTarget::<E>::new(id, args)?))
                },
            ),
            ChannelTargetType::MySql => TargetPluginDescriptor::new(
                name,
                fields,
                move |config| validate_mysql_config(config, self.queue_dir),
                move |id, config| {
                    let args = build_mysql_args(config, self.queue_dir, self.target_type)?;
                    Ok(boxed_target(crate::target::mysql::MySqlTarget::<E>::new(id, args)?))
                },
            ),
            ChannelTargetType::Postgres => TargetPluginDescriptor::new(
                name,
                fields,
                move |config| validate_postgres_config(config, self.queue_dir),
                move |id, config| {
                    let args = build_postgres_args(config, self.queue_dir, self.target_type)?;
                    Ok(boxed_target(crate::target::postgres::PostgresTarget::<E>::new(id, args)?))
                },
            ),
        }
    }
}

pub fn builtin_audit_target_admin_descriptors() -> Vec<BuiltinTargetAdminDescriptor> {
    AUDIT.admin_descriptors()
}

pub fn builtin_audit_target_descriptors<E>() -> Vec<BuiltinTargetDescriptor<E>>
where
    E: PluginEvent,
{
    AUDIT.descriptors()
}

pub fn builtin_notify_target_admin_descriptors() -> Vec<BuiltinTargetAdminDescriptor> {
    NOTIFY.admin_descriptors()
}

pub fn builtin_notify_target_descriptors<E>() -> Vec<BuiltinTargetDescriptor<E>>
where
    E: PluginEvent,
{
    NOTIFY.descriptors()
}
