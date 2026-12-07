#![no_main]

use libfuzzer_sys::fuzz_target;

fuzz_target!(|data: &[u8]| rustfs_fuzz::fuzz_list_objects_v1_marker(data));
