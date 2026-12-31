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

pub const SERVER: &str = "server";

const SERVER_LABELS: [&str; 1] = [SERVER];

metric_descriptors! {
    subsystems::NOTIFICATION;

    NOTIFICATION_CURRENT_SEND_IN_PROGRESS_MD = new_gauge_md(
        MetricName::NotificationCurrentSendInProgress,
        "Number of concurrent async Send calls active to all targets",
        &[],
    );

    NOTIFICATION_CURRENT_SEND_IN_PROGRESS_BY_SERVER_MD = new_gauge_md(
        "current_send_in_progress_by_server",
        "Number of concurrent async Send calls active to all targets by server",
        &SERVER_LABELS,
    );

    NOTIFICATION_EVENTS_ERRORS_TOTAL_MD = new_counter_md(
        MetricName::NotificationEventsErrorsTotal,
        "Events that were failed to be sent to the targets",
        &[],
    );

    NOTIFICATION_EVENTS_ERRORS_TOTAL_BY_SERVER_MD = new_counter_md(
        "events_errors_total_by_server",
        "Events that failed to be sent to the targets by server",
        &SERVER_LABELS,
    );

    NOTIFICATION_EVENTS_SENT_TOTAL_MD = new_counter_md(
        MetricName::NotificationEventsSentTotal,
        "Total number of events sent to the targets",
        &[],
    );

    NOTIFICATION_EVENTS_SENT_TOTAL_BY_SERVER_MD = new_counter_md(
        "events_sent_total_by_server",
        "Total number of events sent to the targets by server",
        &SERVER_LABELS,
    );

    NOTIFICATION_EVENTS_SKIPPED_TOTAL_MD = new_counter_md(
        MetricName::NotificationEventsSkippedTotal,
        "Notification dispatch attempts skipped before delivery",
        &[],
    );

    NOTIFICATION_EVENTS_SKIPPED_TOTAL_BY_SERVER_MD = new_counter_md(
        "events_skipped_total_by_server",
        "Notification dispatch attempts skipped before delivery by server",
        &SERVER_LABELS,
    );
}
