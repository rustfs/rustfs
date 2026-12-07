#![no_main]

use libfuzzer_sys::fuzz_target;

fuzz_target!(|data: &[u8]| {
    rustfs_fuzz::fuzz_filemeta_decode(data);
    rustfs_fuzz::fuzz_filemeta_version_and_null_marker(data);
});
