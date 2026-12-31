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

use crate::{MetricName, subsystems};

pub const TARGET_ID: &str = "target_id";
pub const TARGET_TYPE: &str = "target_type";
pub const SERVER: &str = "server";

const NOTIFICATION_TARGET_LABELS: [&str; 2] = [TARGET_ID, TARGET_TYPE];
const NOTIFICATION_TARGET_SERVER_LABELS: [&str; 3] = [SERVER, TARGET_ID, TARGET_TYPE];

metric_descriptors! {
    subsystems::NOTIFICATION;

    NOTIFICATION_TARGET_FAILED_MESSAGES_MD = new_gauge_md(
        MetricName::NotificationTargetFailedMessages,
        "Total number of notification messages that permanently failed to send",
        &NOTIFICATION_TARGET_LABELS,
    );

    NOTIFICATION_TARGET_FAILED_MESSAGES_BY_SERVER_MD = new_gauge_md(
        "target_failed_messages_by_server",
        "Total number of notification messages that permanently failed to send by server and target",
        &NOTIFICATION_TARGET_SERVER_LABELS,
    );

    NOTIFICATION_TARGET_FAILED_STORE_LENGTH_MD = new_gauge_md(
        MetricName::NotificationTargetFailedStoreLength,
        "Number of notification messages held in the failed-events store for target",
        &NOTIFICATION_TARGET_LABELS,
    );

    NOTIFICATION_TARGET_FAILED_STORE_LENGTH_BY_SERVER_MD = new_gauge_md(
        "target_failed_store_length_by_server",
        "Number of notification messages held in the failed-events store by server and target",
        &NOTIFICATION_TARGET_SERVER_LABELS,
    );

    NOTIFICATION_TARGET_QUEUE_LENGTH_MD = new_gauge_md(
        MetricName::NotificationTargetQueueLength,
        "Number of queued notification messages pending delivery",
        &NOTIFICATION_TARGET_LABELS,
    );

    NOTIFICATION_TARGET_QUEUE_LENGTH_BY_SERVER_MD = new_gauge_md(
        "target_queue_length_by_server",
        "Number of queued notification messages pending delivery by server and target",
        &NOTIFICATION_TARGET_SERVER_LABELS,
    );

    NOTIFICATION_TARGET_TOTAL_MESSAGES_MD = new_gauge_md(
        MetricName::NotificationTargetTotalMessages,
        "Total number of notification messages successfully delivered",
        &NOTIFICATION_TARGET_LABELS,
    );

    NOTIFICATION_TARGET_TOTAL_MESSAGES_BY_SERVER_MD = new_gauge_md(
        "target_total_messages_by_server",
        "Total number of notification messages successfully delivered by server and target",
        &NOTIFICATION_TARGET_SERVER_LABELS,
    );
}
