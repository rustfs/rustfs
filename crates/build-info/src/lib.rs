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

mod shadow_raw {
    shadow_rs::shadow!(inner);
    pub(crate) use inner::*;
}

const BUILD_VERSION_OVERRIDE: Option<&str> = option_env!("RUSTFS_BUILD_VERSION");

#[allow(clippy::const_is_empty)]
const DEFAULT_DISPLAY_VERSION: &str = {
    if !shadow_raw::TAG.is_empty() {
        shadow_raw::TAG
    } else if !shadow_raw::SHORT_COMMIT.is_empty() {
        const_str::concat!("@", shadow_raw::SHORT_COMMIT)
    } else {
        shadow_raw::PKG_VERSION
    }
};

#[allow(clippy::const_is_empty)]
const DISPLAY_VERSION_CONST: &str = {
    if let Some(version) = BUILD_VERSION_OVERRIDE {
        if !version.is_empty() {
            version
        } else {
            DEFAULT_DISPLAY_VERSION
        }
    } else {
        DEFAULT_DISPLAY_VERSION
    }
};

const LONG_VERSION_CONST: &str = const_str::concat!(
    const_str::concat!(DISPLAY_VERSION_CONST, "\n"),
    const_str::concat!("build time   : ", shadow_raw::BUILD_TIME, "\n"),
    const_str::concat!("build profile: ", shadow_raw::BUILD_RUST_CHANNEL, "\n"),
    const_str::concat!("build os     : ", shadow_raw::BUILD_OS, "\n"),
    const_str::concat!("build target : ", shadow_raw::BUILD_TARGET, "\n"),
    const_str::concat!("rust version : ", shadow_raw::RUST_VERSION, "\n"),
    const_str::concat!("rust channel : ", shadow_raw::RUST_CHANNEL, "\n"),
    const_str::concat!("git branch   : ", shadow_raw::BRANCH, "\n"),
    const_str::concat!("git commit   : ", shadow_raw::COMMIT_HASH, "\n"),
    const_str::concat!("git tag      : ", shadow_raw::TAG, "\n"),
    const_str::concat!("git status   :\n", shadow_raw::GIT_STATUS_FILE),
);

/// Short display version string derived from build metadata and `RUSTFS_BUILD_VERSION`.
pub static DISPLAY_VERSION: &str = DISPLAY_VERSION_CONST;

/// Long multi-line version output rendered for `--version` / `-V` CLI flags.
pub static LONG_VERSION: &str = LONG_VERSION_CONST;

/// Re-exported build metadata symbols with stable `.rmeta` static linkage.
pub mod build {
    use super::shadow_raw;

    pub static PKG_VERSION: &str = shadow_raw::PKG_VERSION;
    pub static BUILD_TIME: &str = shadow_raw::BUILD_TIME;
    pub static BUILD_TIMESTAMP: i64 = shadow_raw::BUILD_TIMESTAMP;
    pub static BUILD_RUST_CHANNEL: &str = shadow_raw::BUILD_RUST_CHANNEL;
    pub static BUILD_OS: &str = shadow_raw::BUILD_OS;
    pub static BUILD_TARGET: &str = shadow_raw::BUILD_TARGET;
    pub static RUST_VERSION: &str = shadow_raw::RUST_VERSION;
    pub static RUST_CHANNEL: &str = shadow_raw::RUST_CHANNEL;
    pub static BRANCH: &str = shadow_raw::BRANCH;
    pub static COMMIT_HASH: &str = shadow_raw::COMMIT_HASH;
    pub static SHORT_COMMIT: &str = shadow_raw::SHORT_COMMIT;
    pub static COMMIT_DATE_3339: &str = shadow_raw::COMMIT_DATE_3339;
    pub static TAG: &str = shadow_raw::TAG;
    pub static GIT_STATUS_FILE: &str = shadow_raw::GIT_STATUS_FILE;
}
