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

use crate::node_identity::SERVER_LABEL;
use crate::{MetricName, subsystems};

metric_descriptors! {
    subsystems::SYSTEM_NETWORK_INTERNODE, &[SERVER_LABEL];

    /// Total number of failed internode calls counter
    INTERNODE_ERRORS_TOTAL_MD = new_counter_md(
        MetricName::InternodeErrorsTotal,
        "Total number of failed internode calls",
    );

    /// TCP dial timeouts and errors counter
    INTERNODE_DIAL_ERRORS_TOTAL_MD = new_counter_md(
        MetricName::InternodeDialErrorsTotal,
        "Total number of internode TCP dial timeouts and errors",
    );

    /// Average dial time gauge in nanoseconds
    INTERNODE_DIAL_AVG_TIME_NANOS_MD = new_gauge_md(
        MetricName::InternodeDialAvgTimeNanos,
        "Average dial time of internode TCP calls in nanoseconds",
    );

    /// Outbound network traffic counter in bytes
    INTERNODE_SENT_BYTES_TOTAL_MD = new_counter_md(
        MetricName::InternodeSentBytesTotal,
        "Total number of bytes sent to other peer nodes",
    );

    /// Inbound network traffic counter in bytes
    INTERNODE_RECV_BYTES_TOTAL_MD = new_counter_md(
        MetricName::InternodeRecvBytesTotal,
        "Total number of bytes received from other peer nodes",
    );
}
