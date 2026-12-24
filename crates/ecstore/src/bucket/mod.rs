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

// #730: bucket subsystems still contain staged ECStore migration code.

pub mod bandwidth;
pub mod bucket_target_sys;
pub mod config_parse_mode;
pub mod durability;
pub(crate) mod endpoint_upload_slots;
pub mod error;
pub mod etag;
pub mod lifecycle;
pub mod lockless_cache;
pub mod metadata;
pub mod metadata_sys;
#[cfg(test)]
mod metadata_test;
pub mod migration;
mod msgp_decode;
pub mod object_lock;
pub mod policy_sys;
pub mod quota;
pub mod remote_s3_client;
pub mod replication;
pub(crate) mod retirement;
pub mod sealed_credentials;
pub mod tagging;
pub mod target;
pub mod utils;
pub mod versioning;
pub mod versioning_sys;
