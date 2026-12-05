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

use std::collections::HashMap;
use std::net::IpAddr;
use std::time::Instant;

#[derive(Default)]
pub(super) struct PeerIpSnapshot {
    // Literal addresses have no DNS expiry. An address may be advertised by multiple DNS names.
    expires: HashMap<IpAddr, Option<Instant>>,
}

impl PeerIpSnapshot {
    pub(super) fn insert_literal(&mut self, ip: IpAddr) {
        self.expires.insert(ip.to_canonical(), None);
    }

    pub(super) fn insert_dns(&mut self, ip: IpAddr, expires: Instant) {
        let deadline = self.expires.entry(ip.to_canonical()).or_insert(Some(expires));
        if let Some(deadline) = deadline {
            *deadline = (*deadline).max(expires);
        }
    }

    pub(super) fn contains(&self, ip: IpAddr, now: Instant) -> bool {
        self.expires
            .get(&ip.to_canonical())
            .is_some_and(|expires| expires.is_none_or(|expires| now < expires))
    }
}
