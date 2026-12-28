#![no_main]

use libfuzzer_sys::fuzz_target;

fuzz_target!(|data: &[u8]| {
    rustfs_fuzz::fuzz_s3_sigv4_and_xml(data);
    rustfs_fuzz::fuzz_post_policy_lifetime(data);
    rustfs_fuzz::fuzz_delete_options_and_bulk_paths(data);
    rustfs_fuzz::fuzz_fleet_capability_protocol(data);
});
