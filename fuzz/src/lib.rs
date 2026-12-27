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

//! Shared implementations for the differential and property-based fuzz targets.
//! The default features expose all entry points for the stable corpus tests.

#[cfg(feature = "core")]
mod core;
mod http1_etag;
pub use http1_etag::fuzz_http1_etag;
#[cfg(feature = "core")]
mod delete_legacy_ambiguous;
#[cfg(feature = "core")]
mod delete_metadata_quorum;
#[cfg(feature = "core")]
mod extract_quota;
#[cfg(feature = "core")]
mod filemeta_version_history;
#[cfg(feature = "core")]
mod fleet_capability_protocol;
#[cfg(feature = "core")]
mod lifecycle_version_selection;
#[cfg(feature = "core")]
mod list_objects_v1_marker;
#[cfg(feature = "core")]
mod mrf_startup_replay_recovery;
#[cfg(feature = "core")]
mod multipart_list_parts_quorum;
#[cfg(feature = "core")]
mod multipool_and_admin_inputs;
#[cfg(feature = "core")]
mod post_policy_lifetime;
#[cfg(feature = "core")]
mod s3_express;
#[cfg(feature = "s3-select")]
mod s3_select;
#[cfg(feature = "core")]
mod storage_ranges;
#[cfg(feature = "core")]
mod stream_integrity;
#[cfg(feature = "core")]
pub use core::{
    decode_complete_multipart_upload_xml, decode_delete_objects_xml, fuzz_bitrot_framing, fuzz_bucket_config_clear,
    fuzz_delete_options_and_bulk_paths, fuzz_filemeta_decode, fuzz_filemeta_version_and_null_marker, fuzz_iam_policy_eval,
    fuzz_kms_envelope, fuzz_s3_sigv4_and_xml, validate_xml_envelope_bounds,
};
#[cfg(feature = "core")]
pub use delete_legacy_ambiguous::fuzz_delete_legacy_ambiguous;
#[cfg(feature = "core")]
pub use delete_metadata_quorum::fuzz_delete_metadata_quorum;
#[cfg(feature = "core")]
pub use extract_quota::fuzz_extract_quota;
#[cfg(feature = "core")]
pub use filemeta_version_history::fuzz_filemeta_version_history;
#[cfg(feature = "core")]
pub use fleet_capability_protocol::fuzz_fleet_capability_protocol;
#[cfg(feature = "core")]
pub use lifecycle_version_selection::fuzz_lifecycle_version_selection;
#[cfg(feature = "core")]
pub use list_objects_v1_marker::fuzz_list_objects_v1_marker;
#[cfg(feature = "core")]
pub use mrf_startup_replay_recovery::fuzz_mrf_startup_replay_recovery;
#[cfg(feature = "core")]
pub use multipart_list_parts_quorum::fuzz_multipart_list_parts_quorum;
#[cfg(feature = "core")]
pub use multipool_and_admin_inputs::{fuzz_admin_inputs, fuzz_multipool_read_quorum};
#[cfg(feature = "core")]
pub use post_policy_lifetime::{fuzz_post_policy_lifetime, verify_post_policy_lifetime_boundaries};
#[cfg(feature = "core")]
pub use rustfs_ecstore::fuzz_exports::fuzz_delete_log_record;
#[cfg(feature = "core")]
pub use rustfs_scanner::fuzz_exports::fuzz_usage_cache_pages;
#[cfg(feature = "core")]
pub use s3_express::{
    fuzz_express_append_meta, fuzz_express_binding, fuzz_express_listing, fuzz_express_rename_journal, fuzz_express_session,
};
#[cfg(feature = "s3-select")]
pub use s3_select::{fuzz_s3_select_sql, verify_s3_select_dos_guards};
#[cfg(feature = "core")]
pub use storage_ranges::{fuzz_erasure_range_decode, fuzz_multipart_read_ranges};
#[cfg(feature = "core")]
pub use stream_integrity::{fuzz_compression_stream, fuzz_multipart_checksum};

#[cfg(feature = "rustfs-data-usage")]
mod usage_observation;
#[cfg(feature = "rustfs-data-usage")]
pub use usage_observation::fuzz_usage_observation;

use std::sync::OnceLock;

fn shared_runtime() -> &'static tokio::runtime::Runtime {
    static RT: OnceLock<tokio::runtime::Runtime> = OnceLock::new();
    RT.get_or_init(|| {
        tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .expect("fuzz current_thread tokio runtime")
    })
}

#[cfg(any(feature = "core", feature = "s3-select"))]
fn clamp_utf8(input: &str, max_bytes: usize) -> &str {
    if input.len() <= max_bytes {
        return input;
    }
    let mut end = max_bytes;
    while end > 0 && !input.is_char_boundary(end) {
        end -= 1;
    }
    &input[..end]
}
