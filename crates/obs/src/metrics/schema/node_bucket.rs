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

use crate::MetricSubsystem;

const BUCKET_LABEL: &str = "bucket";

metric_descriptors! {
    MetricSubsystem::new("/bucket/usage");

    /// Cluster-wide logical bytes used by the bucket.
    BUCKET_USAGE_BYTES_MD = new_gauge_md(
        "usage_bytes",
        "Cluster-wide logical bytes used by the bucket",
        &[BUCKET_LABEL],
    );

    /// Cluster-wide logical object count in the bucket.
    BUCKET_OBJECTS_TOTAL_MD = new_gauge_md(
        "objects_total",
        "Cluster-wide logical object count in the bucket",
        &[BUCKET_LABEL],
    );

    /// Quota limit in bytes for the bucket
    BUCKET_QUOTA_BYTES_MD = new_gauge_md(
        "quota_bytes",
        "Quota limit in bytes for the bucket",
        &[BUCKET_LABEL],
    );
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn bucket_usage_descriptors_use_bucket_usage_subsystem() {
        assert_eq!(BUCKET_USAGE_BYTES_MD.subsystem.path(), "/bucket/usage");
        assert_eq!(BUCKET_OBJECTS_TOTAL_MD.subsystem.path(), "/bucket/usage");
        assert_eq!(BUCKET_QUOTA_BYTES_MD.subsystem.path(), "/bucket/usage");
        assert!(BUCKET_USAGE_BYTES_MD.help.contains("Cluster-wide logical"));
        assert!(BUCKET_OBJECTS_TOTAL_MD.help.contains("Cluster-wide logical"));
    }
}
