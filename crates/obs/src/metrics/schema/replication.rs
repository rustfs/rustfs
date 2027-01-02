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

pub const SERVER_LABEL: &str = "server";

metric_descriptors! {
    subsystems::REPLICATION, &[], by_server: &[SERVER_LABEL];

    REPLICATION_AVERAGE_ACTIVE_WORKERS_MD, REPLICATION_AVERAGE_ACTIVE_WORKERS_BY_SERVER_MD = new_gauge_md(
        MetricName::ReplicationAverageActiveWorkers => "average_active_workers_by_server",
        "Average number of active replication workers",
    );

    REPLICATION_AVERAGE_QUEUED_BYTES_MD, REPLICATION_AVERAGE_QUEUED_BYTES_BY_SERVER_MD = new_gauge_md(
        MetricName::ReplicationAverageQueuedBytes => "average_queued_bytes_by_server",
        "Average number of bytes queued for replication since server start",
    );

    REPLICATION_AVERAGE_QUEUED_COUNT_MD, REPLICATION_AVERAGE_QUEUED_COUNT_BY_SERVER_MD = new_gauge_md(
        MetricName::ReplicationAverageQueuedCount => "average_queued_count_by_server",
        "Average number of objects queued for replication since server start",
    );

    REPLICATION_AVERAGE_DATA_TRANSFER_RATE_MD, REPLICATION_AVERAGE_DATA_TRANSFER_RATE_BY_SERVER_MD = new_gauge_md(
        MetricName::ReplicationAverageDataTransferRate => "average_data_transfer_rate_by_server",
        "Average replication data transfer rate in bytes/sec",
    );

    REPLICATION_CURRENT_ACTIVE_WORKERS_MD, REPLICATION_CURRENT_ACTIVE_WORKERS_BY_SERVER_MD = new_gauge_md(
        MetricName::ReplicationCurrentActiveWorkers => "current_active_workers_by_server",
        "Total number of active replication workers",
    );

    REPLICATION_CURRENT_DATA_TRANSFER_RATE_MD, REPLICATION_CURRENT_DATA_TRANSFER_RATE_BY_SERVER_MD = new_gauge_md(
        MetricName::ReplicationCurrentDataTransferRate => "current_data_transfer_rate_by_server",
        "Current replication data transfer rate in bytes/sec",
    );

    REPLICATION_LAST_MINUTE_QUEUED_BYTES_MD, REPLICATION_LAST_MINUTE_QUEUED_BYTES_BY_SERVER_MD = new_gauge_md(
        MetricName::ReplicationLastMinuteQueuedBytes => "last_minute_queued_bytes_by_server",
        "Number of bytes queued for replication in the last full minute",
    );

    REPLICATION_LAST_MINUTE_QUEUED_COUNT_MD, REPLICATION_LAST_MINUTE_QUEUED_COUNT_BY_SERVER_MD = new_gauge_md(
        MetricName::ReplicationLastMinuteQueuedCount => "last_minute_queued_count_by_server",
        "Number of objects queued for replication in the last full minute",
    );

    REPLICATION_MAX_ACTIVE_WORKERS_MD, REPLICATION_MAX_ACTIVE_WORKERS_BY_SERVER_MD = new_gauge_md(
        MetricName::ReplicationMaxActiveWorkers => "max_active_workers_by_server",
        "Maximum number of active replication workers seen since server start",
    );

    REPLICATION_MAX_QUEUED_BYTES_MD, REPLICATION_MAX_QUEUED_BYTES_BY_SERVER_MD = new_gauge_md(
        MetricName::ReplicationMaxQueuedBytes => "max_queued_bytes_by_server",
        "Maximum number of bytes queued for replication since server start",
    );

    REPLICATION_MAX_QUEUED_COUNT_MD, REPLICATION_MAX_QUEUED_COUNT_BY_SERVER_MD = new_gauge_md(
        MetricName::ReplicationMaxQueuedCount => "max_queued_count_by_server",
        "Maximum number of objects queued for replication since server start",
    );

    REPLICATION_MAX_DATA_TRANSFER_RATE_MD, REPLICATION_MAX_DATA_TRANSFER_RATE_BY_SERVER_MD = new_gauge_md(
        MetricName::ReplicationMaxDataTransferRate => "max_data_transfer_rate_by_server",
        "Maximum replication data transfer rate in bytes/sec seen since server start",
    );
}

metric_descriptors! {
    subsystems::REPLICATION;

    REPLICATION_RECENT_BACKLOG_COUNT_MD = new_gauge_md(
        MetricName::ReplicationRecentBacklogCount,
        "Legacy replication backlog indicator: failed target objects plus objects currently queued on this node",
        &[],
    );

    REPLICATION_RECENT_BACKLOG_COUNT_BY_SERVER_MD = new_gauge_md(
        "recent_backlog_count_by_server",
        "Objects currently in replication backlog by server",
        &[SERVER_LABEL],
    );
}
