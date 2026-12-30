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

use crate::runtime_sources::NotifyInterface;
pub(crate) use crate::runtime_sources::{
    current_endpoints_handle, current_iam_ready, current_kms_runtime_service_manager, current_lock_clients_snapshot,
    current_object_store_handle, current_server_config,
};
use std::sync::Arc;

pub(crate) fn current_notify_interface() -> Arc<dyn NotifyInterface> {
    crate::runtime_sources::current_notify_interface().unwrap_or_else(crate::runtime_sources::fallback_notify_interface)
}
