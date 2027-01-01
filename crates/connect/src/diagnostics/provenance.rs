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

// Keep each producer's Rust types and Serde names distinct while sharing the wire schema.
macro_rules! define_provenance {
    ($name:ident, $os_vis:vis $os:ident, $arch_vis:vis $arch:ident) => {
        #[derive(Clone, Debug, PartialEq, Eq, serde::Serialize)]
        #[serde(rename_all = "camelCase")]
        pub struct $name {
            repository: &'static str,
            source_commit: String,
            executable_sha256: String,
            rustfs_version: String,
            os_family: $os,
            architecture: $arch,
            build_features: Vec<String>,
        }

        impl $name {
            pub fn new(
                source_commit: impl Into<String>,
                executable_sha256: impl Into<String>,
                rustfs_version: impl Into<String>,
                build_features: Vec<String>,
            ) -> Self {
                Self {
                    repository: "rustfs/rustfs",
                    source_commit: source_commit.into(),
                    executable_sha256: executable_sha256.into(),
                    rustfs_version: rustfs_version.into(),
                    os_family: $os::current(),
                    architecture: $arch::current(),
                    build_features,
                }
            }
        }

        #[derive(Clone, Copy, Debug, PartialEq, Eq, serde::Serialize)]
        #[serde(rename_all = "SCREAMING_SNAKE_CASE")]
        $os_vis enum $os {
            Linux,
            Darwin,
            Windows,
            Freebsd,
            Other,
        }

        impl $os {
            fn current() -> Self {
                match std::env::consts::OS {
                    "linux" => Self::Linux,
                    "macos" => Self::Darwin,
                    "windows" => Self::Windows,
                    "freebsd" => Self::Freebsd,
                    _ => Self::Other,
                }
            }
        }

        #[derive(Clone, Copy, Debug, PartialEq, Eq, serde::Serialize)]
        #[serde(rename_all = "lowercase")]
        $arch_vis enum $arch {
            #[serde(rename = "x86_64")]
            X86_64,
            Aarch64,
            Other,
        }

        impl $arch {
            fn current() -> Self {
                match std::env::consts::ARCH {
                    "x86_64" => Self::X86_64,
                    "aarch64" => Self::Aarch64,
                    _ => Self::Other,
                }
            }
        }
    };
}

pub(super) use define_provenance;
