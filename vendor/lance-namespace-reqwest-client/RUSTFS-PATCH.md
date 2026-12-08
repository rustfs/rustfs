# lance-namespace-reqwest-client models-only patch

This directory contains the published `lance-namespace-reqwest-client` `0.13.0` model definitions (crates.io SHA-256 `828f291764feda98898452bea4ce3756b73e5d5c7c67b62edda27456b7cc72c1`, upstream commit `8528f9f250336e608d6d592287af6ad67a0ef30e`) with the unused HTTP client module (`src/apis/`) and its `reqwest 0.12` / `url` / `serde_repr` dependencies removed.

Upstream `lance-namespace-reqwest-client` `0.13.0` depends unconditionally on `reqwest ^0.12` with `rustls-tls-native-roots`, which was the sole activator of `reqwest 0.12` and `ring 0.17` in the RustFS workspace dependency graph. Across `lance` `14.0.2`, `lance-io` `14.0.2`, `lance-namespace` `14.0.2`, and the RustFS workspace, no caller uses any symbol from `apis::*`; only `models::*` types are referenced, and `lance-namespace` `14.0.2` re-exports `pub use lance_namespace_reqwest_client::apis::*;`.

To preserve full API compatibility for `lance-namespace` `14.0.2` and downstream `lance` crates:

- All 147 files under `src/models/` are retained verbatim (with trailing comment whitespace trimmed for repository whitespace checks).
- `pub mod apis {}` is preserved as an empty module stub so `lance_namespace::apis` glob re-export compiles unchanged.
- `Cargo.toml` retains only the dependencies actually referenced by `src/models/` (`serde`, `serde_json`, and `serde_with` with `default-features = false` for `::serde_with::rust::double_option`).

Remove this directory and the `lance-namespace-reqwest-client` Cargo patch once upstream `lance-namespace` splits models from the `reqwest 0.12` / `ring` client or upgrades `lance-namespace-reqwest-client` to drop `reqwest 0.12` and `ring`.

The upstream Apache-2.0 license is retained in `LICENSE`.
