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

//! End-to-end check that a traced runtime actually records events to disk.
//!
//! Guards against the regression where `TracedRuntime::builder()...build(..)`
//! was used instead of `build_and_start(..)`: that returns a guard with
//! recording disabled, so telemetry appeared healthy and produced empty traces.
//!
//! Configuration comes from the environment (the crate forbids `unsafe`, so this
//! cannot call `set_var`). Run with:
//!
//! ```bash
//! RUSTFLAGS="--cfg tokio_unstable" \
//! RUSTFS_RUNTIME_DIAL9_ENABLED=true \
//! RUSTFS_RUNTIME_DIAL9_OUTPUT_DIR="$(mktemp -d)" \
//! RUSTFS_RUNTIME_DIAL9_MAX_FILE_SIZE=65536 \
//! RUSTFS_RUNTIME_DIAL9_ROTATION_COUNT=4 \
//!   cargo run -p rustfs-obs --features dial9 --example dial9_smoke
//! ```

use rustfs_obs::dial9::{Dial9Config, build_traced_runtime};
use std::collections::HashMap;
use std::io;
use std::path::Path;

const USAGE: &str = "\
set RUSTFS_RUNTIME_DIAL9_ENABLED=true and RUSTFS_RUNTIME_DIAL9_OUTPUT_DIR=<dir> \
before running this example (see the module docs for a full command line)";

/// A segment that was opened but never recorded an event still carries a header
/// (~292 bytes when this was written). A workload like the one below produces
/// several KiB. Anything under this threshold means events are not being
/// recorded, even though the file exists and the guard looks healthy.
const MIN_EXPECTED_TRACE_BYTES: u64 = 2048;

fn sealed_segments(dir: &Path) -> io::Result<HashMap<u64, u64>> {
    let mut segments = HashMap::new();
    if !dir.try_exists()? {
        return Ok(segments);
    }
    for entry in std::fs::read_dir(dir)? {
        let entry = entry?;
        if let Some(index) = entry
            .file_name()
            .to_str()
            .and_then(|name| name.strip_prefix("trace.")?.strip_suffix(".bin")?.parse().ok())
            && entry.file_type()?.is_file()
        {
            segments.insert(index, entry.metadata()?.len());
        }
    }
    Ok(segments)
}

fn main() -> io::Result<()> {
    let config = Dial9Config::from_env();
    if !config.enabled {
        eprintln!("{USAGE}");
        std::process::exit(2);
    }

    let output_dir = config.base_path();
    let before = sealed_segments(&output_dir)?;
    println!("trace directory = {}", output_dir.display());
    println!("disk budget     = {} bytes", config.total_disk_budget());

    let mut builder = tokio::runtime::Builder::new_multi_thread();
    builder.worker_threads(2).enable_all();

    let (runtime, guard) = build_traced_runtime(builder).expect("traced runtime should build");
    // Necessary but not sufficient: a guard built without `build_and_start` also
    // reports active. Only the byte count below proves events were recorded.
    assert!(guard.is_active(), "telemetry session must be live");
    println!("session active  = {}", guard.is_active());

    // Generate poll/park/spawn traffic, including a deliberately long poll.
    runtime.block_on(async {
        let mut handles = Vec::new();
        for i in 0..64_u64 {
            handles.push(tokio::spawn(async move {
                if i % 16 == 0 {
                    // Block the worker: exactly the fault dial9 exists to surface.
                    std::thread::sleep(std::time::Duration::from_millis(5));
                }
                tokio::time::sleep(std::time::Duration::from_millis(1)).await;
                i * 2
            }));
        }
        for h in handles {
            h.await.expect("task should not panic");
        }
    });

    // Dropping the guard flushes buffered events and seals the active segment.
    drop(guard);
    drop(runtime);

    // A previous run's segments must not turn a failed recording into a pass.
    let bytes: u64 = sealed_segments(&output_dir)?
        .into_iter()
        .filter(|(index, _)| !before.contains_key(index))
        .map(|(_, size)| size)
        .sum();
    println!("trace bytes     = {bytes}");

    assert!(
        bytes >= MIN_EXPECTED_TRACE_BYTES,
        "dial9 sealed only {bytes} new trace bytes in {} (expected >= {MIN_EXPECTED_TRACE_BYTES})",
        output_dir.display()
    );
    println!("\nOK: dial9 recorded {bytes} bytes of trace data.");
    Ok(())
}

#[test]
fn smoke_counts_only_sealed_trace_files_in_the_configured_family() -> io::Result<()> {
    let root = tempfile::tempdir()?;
    let config = Dial9Config {
        output_dir: root.path().to_string_lossy().into_owned(),
        file_prefix: "custom".to_owned(),
        ..Default::default()
    };
    let family = config.base_path();
    assert!(sealed_segments(&family)?.is_empty());
    std::fs::create_dir_all(family.join("trace.2.bin"))?;
    std::fs::write(root.path().join("custom.0.bin"), [1; 4096])?;
    std::fs::write(family.join("trace.0.bin"), [1; 128])?;
    std::fs::write(family.join("trace.1.bin.active"), [1; 4096])?;
    std::fs::write(family.join("trace.unrelated.bin"), [1; 4096])?;
    assert_eq!(sealed_segments(&family)?, HashMap::from([(0, 128)]));
    Ok(())
}
