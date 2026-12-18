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

//! Compare the two local shard read strategies for page-cached reads
//! (rustfs#10059): `mmap_copy` maps the range and copies it into an owned
//! buffer, while `direct_read_copy` issues one positioned read into it.
//!
//! The read method is cached once per process, so run the benchmark twice:
//!
//! ```text
//! RUSTFS_OBJECT_MMAP_READ_METHOD=mmap_copy \
//!     cargo bench -p rustfs-ecstore --bench local_read_copy_benchmark
//! RUSTFS_OBJECT_MMAP_READ_METHOD=direct_read_copy \
//!     cargo bench -p rustfs-ecstore --bench local_read_copy_benchmark
//! ```
//!
//! Every size performs one warm-up read (which also verifies the returned
//! bytes) before the measured reads, so the numbers describe page-cached
//! reads. Wall time and process user/system CPU are reported per read.

use std::hint::black_box;
use std::time::Instant;

mod storage_api;
use storage_api::local_read_copy::{DiskAPI, DiskOption, Endpoint, new_disk};

const VOLUME: &str = "bench-bucket";
const OBJECT_PATH: &str = "bench/object.bin";
const SIZES: &[usize] = &[4 * 1024, 64 * 1024, 1024 * 1024, 4 * 1024 * 1024, 8 * 1024 * 1024];
/// Target bytes per size; bounded so small reads stay fast and large reads
/// are still sampled enough times to be stable.
const TARGET_BYTES: usize = 512 * 1024 * 1024;

#[cfg(unix)]
#[allow(unsafe_code)]
fn cpu_seconds() -> (f64, f64) {
    // SAFETY: `getrusage` only writes the caller-provided `rusage` struct and
    // reads no Rust memory; every field it fills is a plain C integer or time
    // struct.
    unsafe {
        let mut usage: libc::rusage = std::mem::zeroed();
        if libc::getrusage(libc::RUSAGE_SELF, &mut usage) != 0 {
            return (0.0, 0.0);
        }
        let user = usage.ru_utime.tv_sec as f64 + usage.ru_utime.tv_usec as f64 / 1_000_000.0;
        let sys = usage.ru_stime.tv_sec as f64 + usage.ru_stime.tv_usec as f64 / 1_000_000.0;
        (user, sys)
    }
}

#[cfg(not(unix))]
fn cpu_seconds() -> (f64, f64) {
    (0.0, 0.0)
}

fn pattern(size: usize) -> Vec<u8> {
    (0..size).map(|index| (index % 251) as u8).collect()
}

fn main() {
    let root = tempfile::tempdir().expect("create benchmark disk");
    let object_path = root.path().join(VOLUME).join(OBJECT_PATH);
    std::fs::create_dir_all(object_path.parent().expect("object path has a parent")).expect("create object directory");

    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(4)
        .enable_all()
        .build()
        .expect("build benchmark runtime");
    let endpoint = Endpoint::try_from(root.path().to_str().expect("UTF-8 disk path")).expect("disk endpoint");
    let disk = runtime
        .block_on(new_disk(
            &endpoint,
            &DiskOption {
                cleanup: false,
                health_check: false,
            },
        ))
        .expect("open local disk");

    let method = std::env::var("RUSTFS_OBJECT_MMAP_READ_METHOD").unwrap_or_else(|_| "<unset: default>".to_owned());
    println!("read method: {method}");
    println!(
        "{:>10} {:>12} {:>10} {:>12} {:>12}",
        "size", "wall/read", "MiB/s", "user/read", "sys/read"
    );

    for &size in SIZES {
        let expected = pattern(size);
        std::fs::write(&object_path, &expected).expect("write benchmark object");

        // Warm the page cache and verify the bytes the measured path returns.
        let warm = runtime
            .block_on(disk.read_file_mmap_copy(VOLUME, OBJECT_PATH, 0, size))
            .expect("warm-up read");
        assert_eq!(warm.as_ref(), expected.as_slice(), "warm-up read content mismatch at size {size}");

        let reads = (TARGET_BYTES / size).clamp(64, 8192);
        let (user_before, sys_before) = cpu_seconds();
        let started = Instant::now();
        for _ in 0..reads {
            let bytes = runtime
                .block_on(disk.read_file_mmap_copy(VOLUME, OBJECT_PATH, 0, size))
                .expect("measured read");
            assert_eq!(bytes.len(), size, "measured read length mismatch");
            black_box(bytes);
        }
        let wall = started.elapsed();
        let (user_after, sys_after) = cpu_seconds();

        let wall_per_read = wall.as_secs_f64() / reads as f64;
        let mib_per_second = if wall_per_read > 0.0 {
            (size as f64 / (1024.0 * 1024.0)) / wall_per_read
        } else {
            0.0
        };
        println!(
            "{:>8} KiB {:>9.3} ms {:>10.1} {:>9.3} ms {:>9.3} ms",
            size / 1024,
            wall_per_read * 1000.0,
            mib_per_second,
            (user_after - user_before) * 1000.0 / reads as f64,
            (sys_after - sys_before) * 1000.0 / reads as f64,
        );
    }
}
