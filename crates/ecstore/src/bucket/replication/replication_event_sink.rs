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

use super::replication_storage_boundary::ObjectInfo;
use super::runtime_boundary;
#[cfg(test)]
pub(crate) use crate::services::event_notification::test_recorder;
pub(super) use crate::services::event_notification::{EventArgs, send_event};
use rustfs_s3_types::EventName;
use uuid::Uuid;

pub(super) fn send_local_event(event: EventName, bucket: &str, bucket_incarnation_id: Option<Uuid>, object: ObjectInfo) {
    let mut args = EventArgs {
        bucket_incarnation_id,
        event_name: event.to_string(),
        bucket_name: bucket.to_owned(),
        object,
        user_agent: "Internal: [Replication]".to_owned(),
        ..Default::default()
    };
    args.host = runtime_boundary::default_local_node_name();
    send_event(args);
}
