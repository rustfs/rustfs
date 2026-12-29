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

use rustfs_config::server_config::{Config, KVS, set_global_server_config};
use rustfs_config::{DEFAULT_DELIMITER, SCANNER_CYCLE, SCANNER_SUB_SYS};
use rustfs_scanner::runtime_config::ScannerRuntimeConfigSource;
use std::collections::HashMap;

#[test]
fn status_loads_persisted_scanner_config_before_any_scanner_runtime_applies_it() {
    let mut config = Config::new();
    let mut kvs = KVS::new();
    kvs.insert(SCANNER_CYCLE.to_string(), "77".to_string());
    config
        .0
        .insert(SCANNER_SUB_SYS.to_string(), HashMap::from([(DEFAULT_DELIMITER.to_string(), kvs)]));
    config.set_defaults();
    set_global_server_config(config);

    let status = rustfs_scanner::scanner_runtime_config_status();
    assert_eq!(status.cycle_interval_seconds.value, 77);
    assert_eq!(status.cycle_interval_seconds.source, ScannerRuntimeConfigSource::Config);
}
