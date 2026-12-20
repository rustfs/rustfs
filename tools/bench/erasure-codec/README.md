# Erasure codec upgrade probe

Run from the repository root. The standalone Cargo workspace isolates the probe's dependency graph from RustFS. It compares the published 9.2.1 crate with the upstream commit recorded in the 9.2.0 package, using production's `simd-accel` feature for both.

```sh
cargo test --locked --manifest-path tools/bench/erasure-codec/Cargo.toml
cargo run --release --locked --manifest-path tools/bench/erasure-codec/Cargo.toml
```

The probe generates deterministic shards for 4+2, 8+4 and 12+4 with shard sizes of 32 B, 1 KiB and 128 KiB. It checks byte-identical parity, recovers shards in both version directions for single-data, data-only, parity-only and mixed loss patterns, and checks that both versions reject loss above the parity budget. These are independent synthetic fixtures with fixed geometry.

Encoding and recovery timings use an 8+4 fixture with 128 KiB shards. Recovery removes two data and two parity shards. Fixture cloning runs outside the timed interval. Run on an idle host. Each operation reports ABBA medians in microseconds per operation, and reports candidate change only when the baseline medians drift by at most 5%. A run with excessive drift exits unsuccessfully. Pass `-- --verify-only` to check compatibility without timing. These measurements cover in-process codec operations.
