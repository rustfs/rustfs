#![no_main]

use libfuzzer_sys::fuzz_target;

fuzz_target!(|data: &[u8]| {
    rustfs_fuzz::fuzz_s3_headers_tagging_and_governance(data);
});
