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
use rustfs_replication::expired_retention_rejection;
use time::{Duration, OffsetDateTime};

fuzz_target!(|data: &[u8]| {
    let Ok(input) = std::str::from_utf8(data) else {
        return;
    };
    let mut fields = input.splitn(3, '|');
    let status = fields.next().and_then(|s| s.parse().ok());
    let code = fields.next();
    let message = fields.next();
    let now = OffsetDateTime::UNIX_EPOCH + Duration::days(1);
    if expired_retention_rejection(now, now, status, code, message) {
        assert_eq!(status, Some(400));
        assert!(matches!(code, Some("InvalidArgument" | "InvalidRequest")));
        assert!(expired_retention_rejection(now - Duration::SECOND, now, status, code, message));
    }
    assert!(!expired_retention_rejection(now, now, None, code, message));
    assert!(!expired_retention_rejection(now + Duration::SECOND, now, status, code, message));
    assert!(!expired_retention_rejection(OffsetDateTime::UNIX_EPOCH, now, status, code, message));
});
