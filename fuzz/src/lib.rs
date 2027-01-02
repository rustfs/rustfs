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
mod aws_chunked_checksums;
#[cfg(feature = "core")]
mod core;
#[cfg(feature = "core")]
mod crypto_jwt_license;
#[cfg(feature = "core")]
mod diagnostics_cgroup_vendored;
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
mod iam_federation_keystone;
#[cfg(feature = "core")]
mod internode_protos;
#[cfg(feature = "core")]
mod kv_object_cache;
#[cfg(feature = "core")]
mod lifecycle_version_selection;
#[cfg(feature = "core")]
mod list_objects_v1_marker;
#[cfg(feature = "core")]
mod lock_and_config;
#[cfg(feature = "core")]
mod migration_site_replication;
#[cfg(feature = "core")]
mod mrf_startup_replay_recovery;
#[cfg(feature = "core")]
mod multipart_list_parts_quorum;
#[cfg(feature = "core")]
mod multipool_and_admin_inputs;
#[cfg(feature = "core")]
mod multiprotocol;
#[cfg(feature = "core")]
mod post_policy_lifetime;
#[cfg(feature = "core")]
mod rio_v2;
#[cfg(feature = "core")]
mod s3_express;
#[cfg(feature = "core")]
mod s3_headers_governance;
#[cfg(feature = "s3-select")]
mod s3_select;
#[cfg(feature = "s3-protocols")]
mod s3tables_iceberg_rest;
#[cfg(feature = "s3-protocols")]
mod s3vectors;
#[cfg(feature = "core")]
mod sse_and_tls;
#[cfg(feature = "core")]
mod startup_latch_recovery;
#[cfg(feature = "core")]
mod storage_ranges;
#[cfg(feature = "core")]
mod stream_integrity;
#[cfg(feature = "core")]
mod trusted_proxies;
#[cfg(feature = "core")]
pub use aws_chunked_checksums::fuzz_aws_chunked_and_checksums;
#[cfg(feature = "core")]
pub use core::{
    decode_complete_multipart_upload_xml, decode_delete_objects_xml, fuzz_bitrot_framing, fuzz_bucket_config_clear,
    fuzz_delete_options_and_bulk_paths, fuzz_filemeta_decode, fuzz_filemeta_version_and_null_marker, fuzz_iam_policy_eval,
    fuzz_kms_envelope, fuzz_s3_sigv4_and_xml, validate_xml_envelope_bounds,
};
#[cfg(feature = "core")]
pub use crypto_jwt_license::fuzz_crypto_jwt_encdec_license;
#[cfg(feature = "core")]
pub use delete_legacy_ambiguous::fuzz_delete_legacy_ambiguous;
#[cfg(feature = "core")]
pub use delete_metadata_quorum::fuzz_delete_metadata_quorum;
#[cfg(feature = "core")]
pub use diagnostics_cgroup_vendored::fuzz_diagnostics_cgroup_and_vendored;
#[cfg(feature = "core")]
pub use extract_quota::fuzz_extract_quota;
#[cfg(feature = "core")]
pub use filemeta_version_history::fuzz_filemeta_version_history;
#[cfg(feature = "core")]
pub use fleet_capability_protocol::fuzz_fleet_capability_protocol;
#[cfg(feature = "core")]
pub use iam_federation_keystone::fuzz_iam_federation_and_keystone;
#[cfg(feature = "core")]
pub use internode_protos::fuzz_internode_protos;
#[cfg(feature = "core")]
pub use kv_object_cache::fuzz_kv_and_object_cache;
#[cfg(feature = "core")]
pub use lifecycle_version_selection::fuzz_lifecycle_version_selection;
#[cfg(feature = "core")]
pub use list_objects_v1_marker::fuzz_list_objects_v1_marker;
#[cfg(feature = "core")]
pub use lock_and_config::fuzz_distributed_lock_and_config;
#[cfg(feature = "core")]
pub use migration_site_replication::fuzz_migration_and_site_replication;
#[cfg(feature = "core")]
pub use mrf_startup_replay_recovery::fuzz_mrf_startup_replay_recovery;
#[cfg(feature = "core")]
pub use multipart_list_parts_quorum::fuzz_multipart_list_parts_quorum;
#[cfg(feature = "core")]
pub use multipool_and_admin_inputs::{fuzz_admin_inputs, fuzz_multipool_read_quorum};
#[cfg(feature = "core")]
pub use multiprotocol::fuzz_multiprotocol_wire;
#[cfg(feature = "core")]
pub use post_policy_lifetime::{fuzz_post_policy_lifetime, verify_post_policy_lifetime_boundaries};
#[cfg(feature = "core")]
pub use rio_v2::fuzz_rio_v2_compress_and_dare;
#[cfg(feature = "core")]
pub use rustfs_ecstore::fuzz_exports::fuzz_delete_log_record;
#[cfg(feature = "core")]
pub use rustfs_scanner::fuzz_exports::fuzz_usage_cache_pages;
#[cfg(feature = "core")]
pub use s3_express::{
    fuzz_express_append_meta, fuzz_express_binding, fuzz_express_listing, fuzz_express_rename_journal, fuzz_express_session,
};
#[cfg(feature = "core")]
pub use s3_headers_governance::fuzz_s3_headers_tagging_and_governance;
#[cfg(feature = "s3-select")]
pub use s3_select::{fuzz_s3_select_sql, verify_s3_select_dos_guards};
#[cfg(feature = "s3-protocols")]
pub use s3tables_iceberg_rest::fuzz_s3tables_and_iceberg_rest;
#[cfg(feature = "s3-protocols")]
pub use s3vectors::fuzz_s3vectors_protocol;
#[cfg(feature = "core")]
pub use sse_and_tls::fuzz_sse_and_tls_material;
#[cfg(feature = "core")]
pub use startup_latch_recovery::fuzz_startup_latch_recovery;
#[cfg(feature = "core")]
pub use storage_ranges::{fuzz_erasure_range_decode, fuzz_multipart_read_ranges};
#[cfg(feature = "core")]
pub use stream_integrity::{fuzz_compression_stream, fuzz_multipart_checksum};
#[cfg(feature = "core")]
pub use trusted_proxies::fuzz_trusted_proxies_forwarding;

#[cfg(feature = "rustfs-data-usage")]
mod usage_observation;
#[cfg(feature = "rustfs-data-usage")]
pub use usage_observation::fuzz_usage_observation;

use std::sync::OnceLock;

#[cfg(all(test, feature = "s3-protocols"))]
fn protocol_cases() -> impl Iterator<Item = [u8; 96]> {
    use rand::{Rng, SeedableRng, rngs::StdRng};

    (0..256).map(|seed| {
        let mut bytes = [0; 96];
        StdRng::seed_from_u64(seed).fill_bytes(&mut bytes);
        eprintln!("protocol case seed {seed}");
        bytes
    })
}

pub(crate) fn shared_runtime() -> &'static tokio::runtime::Runtime {
    static RT: OnceLock<tokio::runtime::Runtime> = OnceLock::new();
    RT.get_or_init(|| {
        tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .expect("fuzz current_thread tokio runtime")
    })
}

#[cfg(any(feature = "s3-protocols", feature = "s3-select"))]
pub(crate) fn clamp_utf8(input: &str, max_bytes: usize) -> &str {
    if input.len() <= max_bytes {
        return input;
    }
    let mut end = max_bytes;
    while end > 0 && !input.is_char_boundary(end) {
        end -= 1;
    }
    &input[..end]
}
