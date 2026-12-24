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

use libfuzzer_sys::fuzz_target;
use rustfs_common::GrpcConnectionState;

fuzz_target!(|events: &[u8]| {
    let state = GrpcConnectionState::new();
    let observer = state.clone();
    let mut connections = Vec::new();
    let mut closed = false;
    assert_eq!(observer.snapshot(), None);
    assert!(!observer.transport_closed());

    for &event in events.iter().take(128) {
        if event == 0 || connections.is_empty() {
            let next = state.record_connected();
            assert_eq!(next.channel_id, observer.channel_id());
            assert!(!connections.contains(&next));
            connections.push(next);
            closed = false;
        } else {
            // Delayed and duplicate close callbacks can outlive a redial.
            let index = usize::from(event - 1) % connections.len();
            state.record_closed(connections[index].generation);
            closed |= index + 1 == connections.len();
        }
        assert_eq!(observer.snapshot(), connections.last().copied());
        assert_eq!(observer.transport_closed(), closed);
    }
});
