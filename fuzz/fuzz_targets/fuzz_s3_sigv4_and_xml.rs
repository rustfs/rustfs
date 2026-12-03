#![no_main]

use libfuzzer_sys::fuzz_target;

fuzz_target!(|data: &[u8]| {
    rustfs_fuzz::fuzz_s3_sigv4_and_xml(data);
});
