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
use rustfs_io_metrics::s3_http_metrics::{S3HttpRequestGuard, observe_s3_http_operation, s3_http_metrics_snapshot};
use rustfs_s3_ops::S3Operation;

fuzz_target!(|steps: &[u8]| {
    let before = s3_http_metrics_snapshot();
    let mut complete = S3HttpRequestGuard::new("POST");
    let mut upload = S3HttpRequestGuard::new("PUT");
    let mut complete_op = "unknown";
    let mut upload_op = "unknown";

    for step in steps.iter().take(64) {
        match step % 4 {
            0 => {
                complete.in_scope(|| observe_s3_http_operation(S3Operation::CompleteMultipartUpload));
                if complete_op == "unknown" {
                    complete_op = "s3:CompleteMultipartUpload";
                }
            }
            1 => {
                complete.in_scope(|| observe_s3_http_operation(S3Operation::CopyObject));
                if complete_op == "unknown" {
                    complete_op = "s3:CopyObject";
                }
            }
            2 => {
                upload.in_scope(|| observe_s3_http_operation(S3Operation::UploadPart));
                upload_op = "s3:UploadPart";
            }
            _ => observe_s3_http_operation(S3Operation::PutObject),
        }
    }

    complete.response(200);
    complete.response(500);
    drop(complete);
    upload.response(200);
    drop(upload);
    let deltas: Vec<_> = s3_http_metrics_snapshot()
        .into_iter()
        .filter_map(|row| {
            let previous = before
                .iter()
                .find(|old| (old.method, old.operation, old.outcome) == (row.method, row.operation, row.outcome))
                .map_or(0, |old| old.total);
            (row.total != previous).then_some((row.method, row.operation, row.outcome, row.total - previous))
        })
        .collect();
    assert_eq!(deltas.len(), 2);
    assert!(deltas.contains(&("POST", complete_op, "2xx", 1)));
    assert!(deltas.contains(&("PUT", upload_op, "2xx", 1)));
});
