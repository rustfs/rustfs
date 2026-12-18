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

fn main() -> Result<(), Box<dyn std::error::Error>> {
    println!("cargo:rerun-if-changed=build.rs");
    if cfg!(feature = "corpus-record") && std::env::var("PROFILE")? != "debug" {
        return Err(std::io::Error::other("corpus-record is restricted to debug test-server builds").into());
    }
    println!("cargo:rustc-check-cfg=cfg(tokio_unstable)");
    Ok(())
}
