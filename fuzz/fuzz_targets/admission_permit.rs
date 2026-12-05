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

#![no_main]

use libfuzzer_sys::fuzz_target;
use rustfs_concurrency::adaptive::{AdaptiveAdmission, AdaptivePermit};
use std::num::NonZeroU16;

fuzz_target!(|data: &[u8]| {
    let Some((&initial_limit, events)) = data.split_first() else {
        return;
    };
    let limit = NonZeroU16::new(u16::from(initial_limit % 8) + 1).unwrap();
    let capacity = usize::from(limit.get());
    let admission = AdaptiveAdmission::new(limit, u32::from(limit.get()));
    let mut leases: [(Option<AdaptivePermit>, Option<AdaptivePermit>); 16] = std::array::from_fn(|_| (None, None));

    for &event in events.iter().take(1024) {
        let live = leases
            .iter()
            .filter(|(request, disk)| request.is_some() || disk.is_some())
            .count();
        let (request, disk) = &mut leases[usize::from(event & 15)];
        match event >> 4 & 3 {
            0 if request.is_none() && disk.is_none() => {
                *request = admission.try_acquire();
                assert_eq!(request.is_some(), live < capacity);
            }
            1 if disk.is_none() => *disk = request.clone(),
            2 => drop(request.take()),
            3 => drop(disk.take()),
            _ => {}
        }
        let live = leases
            .iter()
            .filter(|(request, disk)| request.is_some() || disk.is_some())
            .count();
        assert_eq!(admission.snapshot().active as usize, live);
    }

    drop(leases);
    assert_eq!(admission.snapshot().active, 0);
});
