#![no_main]

use libfuzzer_sys::fuzz_target;

fuzz_target!(|data: &[u8]| {
    rustfs_fuzz::fuzz_pool_endpoint_scheme_identity(data);
});
