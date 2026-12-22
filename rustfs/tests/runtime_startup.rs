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

use rustfs_config::{ENV_MAX_IO_EVENTS_PER_BUSY_TICK, ENV_MAX_IO_EVENTS_PER_TICK, ENV_WORKER_THREADS};
use std::process::Command;

// Version dispatch builds the serving runtime without opening a data directory.
fn version_command() -> Command {
    let mut command = Command::new(env!("CARGO_BIN_EXE_rustfs"));
    command
        .arg("--version")
        .env_clear()
        .env(ENV_WORKER_THREADS, "1")
        .env(ENV_MAX_IO_EVENTS_PER_TICK, "32")
        .env(ENV_MAX_IO_EVENTS_PER_BUSY_TICK, "8");
    command
}

#[test]
fn valid_busy_io_limit_allows_startup() {
    let output = version_command().output().expect("launch rustfs");
    assert!(output.status.success(), "{}", String::from_utf8_lossy(&output.stderr));
    assert!(String::from_utf8_lossy(&output.stdout).contains("rustfs"));
}

#[test]
fn invalid_runtime_limits_exit_cleanly_and_name_the_setting() {
    for (key, value) in [(ENV_WORKER_THREADS, "0"), (ENV_MAX_IO_EVENTS_PER_BUSY_TICK, "33")] {
        let output = version_command().env(key, value).output().expect("launch rustfs");
        let message = String::from_utf8_lossy(&output.stderr);
        assert_eq!(output.status.code(), Some(1), "{message}");
        assert!(message.contains("[FATAL]") && message.contains(key), "{message}");
        assert!(!message.contains("panicked"), "{message}");
    }
}
