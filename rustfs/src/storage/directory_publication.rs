// Copyright 2026 RustFS Team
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

//! Publication authority used by disk RPCs for internal directory segments.
//! The caller keeps the returned permit alive through the local rename.

use futures::future::BoxFuture;
use std::sync::Arc;

/// Bind each registration to the store captured for this request. Registration
/// must cover the entire batch before the first checkpoint read is polled.
pub(crate) trait DirectoryPublicationSource {
    type Permit: Send;
    type Registration: Send;

    fn remote_segment_permit<'a>(&'a self, key: &'a str, healing: bool) -> BoxFuture<'a, Option<Self::Permit>>;

    fn register_segment_batch(&self, key: &Arc<str>, count: usize) -> std::vec::IntoIter<Self::Registration>;

    fn confirm_segment<'a>(&'a self, registration: Self::Registration, key: &'a str) -> BoxFuture<'a, Option<Self::Permit>>;
}
