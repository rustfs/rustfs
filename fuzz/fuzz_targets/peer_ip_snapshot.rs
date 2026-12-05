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

#![no_main]

use arbitrary::Arbitrary;
use libfuzzer_sys::fuzz_target;
use std::net::{IpAddr, Ipv4Addr};
use std::time::{Duration, Instant};

#[path = "../../rustfs/src/server/http/cluster_peer_ips/snapshot.rs"]
mod snapshot;
use snapshot::PeerIpSnapshot;

#[derive(Arbitrary, Debug)]
struct Input {
    address: [u8; 4],
    ipv6: [u8; 16],
    dns_a: u16,
    dns_b: u16,
    now: u16,
    literal: bool,
    reverse_order: bool,
}

fuzz_target!(|input: Input| {
    let instant = Instant::now();
    let instant_at = |ms| instant + Duration::from_millis(u64::from(ms));
    let v4 = Ipv4Addr::from(input.address);
    let mapped = IpAddr::V6(v4.to_ipv6_mapped());
    let native = IpAddr::V4(v4);
    let other = IpAddr::from(input.ipv6);
    let mut peers = PeerIpSnapshot::default();
    if input.literal && input.reverse_order {
        peers.insert_literal(mapped);
    }
    if input.reverse_order {
        peers.insert_dns(native, instant_at(input.dns_a));
        peers.insert_dns(mapped, instant_at(input.dns_b));
    } else {
        peers.insert_dns(mapped, instant_at(input.dns_b));
        peers.insert_dns(native, instant_at(input.dns_a));
    }
    if input.literal && !input.reverse_order {
        peers.insert_literal(native);
    }
    let expected = input.literal || input.now < input.dns_a.max(input.dns_b);
    let now = instant_at(input.now);
    assert_eq!(peers.contains(native, || now), expected);
    assert_eq!(peers.contains(mapped, || now), expected);
    if other.to_canonical() != native {
        assert!(!peers.contains(other, || now));
    }
});
