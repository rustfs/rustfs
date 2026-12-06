#![no_main]

use libfuzzer_sys::fuzz_target;

fuzz_target!(|data: &[u8]| {
    rustfs_fuzz::fuzz_erasure_range_decode(data);
});
