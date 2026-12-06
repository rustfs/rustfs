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

// Cargo tracks option_env! when compiling this script. Keep its usual package-file
// change detection, while refreshing shadow-rs when an E2E build switches revisions.
const _: Option<&str> = option_env!("RUSTFS_E2E_BUILD_HEAD");

fn main() -> shadow_rs::SdResult<()> {
    let mut deny = shadow_rs::default_deny();
    deny.insert(shadow_rs::CARGO_TREE);
    shadow_rs::ShadowBuilder::builder().deny_const(deny).build()?;
    Ok(())
}
