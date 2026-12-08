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

use rust_embed::RustEmbed;
use std::borrow::Cow;

#[derive(RustEmbed)]
#[cfg_attr(
    feature = "test-fixtures",
    folder = "$CARGO_MANIFEST_DIR/../../rustfs/tests/fixtures/native-console"
)]
#[cfg_attr(not(feature = "test-fixtures"), folder = "$CARGO_MANIFEST_DIR/../../rustfs/static")]
struct StaticFiles;

/// Retrieve an embedded console static asset by relative path.
#[must_use]
pub fn get(path: &str) -> Option<Cow<'static, [u8]>> {
    StaticFiles::get(path).map(|file| file.data)
}

#[cfg(test)]
mod tests {
    use super::get;

    #[test]
    fn nonexistent_asset_returns_none() {
        assert!(get("nonexistent-file-xyz").is_none());
    }

    #[cfg(feature = "test-fixtures")]
    #[test]
    fn test_fixtures_embed_index_html() {
        assert!(get("index.html").is_some());
    }
}
