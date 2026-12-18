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

use std::fs;
use std::path::{Path, PathBuf};

fn emit_rerun_tree(dir: &Path) {
    println!("cargo:rerun-if-changed={}", dir.display());
    let Ok(entries) = fs::read_dir(dir) else {
        return;
    };
    let mut paths: Vec<PathBuf> = entries.filter_map(|entry| entry.ok().map(|e| e.path())).collect();
    paths.sort();
    for path in paths {
        if path.is_dir() {
            emit_rerun_tree(&path);
        } else {
            println!("cargo:rerun-if-changed={}", path.display());
        }
    }
}

fn main() {
    let manifest_dir = PathBuf::from(std::env::var("CARGO_MANIFEST_DIR").expect("CARGO_MANIFEST_DIR must be set"));
    let workspace_root = manifest_dir
        .parent()
        .and_then(Path::parent)
        .expect("crates/console-assets must sit two levels below workspace root");
    let asset_dir = if cfg!(feature = "test-fixtures") {
        workspace_root.join("rustfs/tests/fixtures/native-console")
    } else {
        workspace_root.join("rustfs/static")
    };
    // Keep compatibility with workflows/scripts (`build.yml`, `nightly-*.yml`,
    // `manual-main-packages.yml`) that `touch rustfs/build.rs` to force a refresh.
    println!("cargo:rerun-if-changed={}", workspace_root.join("rustfs/build.rs").display());
    // Watch the asset directory and every nested directory/file so direct updates
    // (e.g., `scripts/static.sh`, `scripts/run.sh`, or nested `_nuxt/*` edits)
    // always trigger a rebuild even without touching `rustfs/build.rs`.
    emit_rerun_tree(&asset_dir);
}
