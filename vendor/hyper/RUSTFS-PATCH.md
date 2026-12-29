# RustFS patches to Hyper

This directory contains the published Hyper 1.13.1 source. The released source corresponds to upstream commit `16ac4b5f42b0933d95ae9782c635d5d4c7173afc` and crates.io SHA-256 `0b4103e2402359816f712c8d94e2258d6a1af36030e67bdec27448b22526eb0c`.

## HTTP/2 Expect support

The four-file backport of [hyperium/hyper#4217](https://github.com/hyperium/hyper/pull/4217), commit `2a18786785880ae79b66864457ce1f36e7c9e0c2`, sends one HTTP/2 100 Continue response when the service first waits for request body data. A final response without reading the body takes precedence. Non-Expect traffic uses the existing path without a new allocation.

Regression coverage is in `rustfs/tests/http_expect_continue.rs`. See [RustFS #9460](https://github.com/rustfs/rustfs/issues/9460).

## HTTP/1 ETag spelling

The default HTTP/1 server encoder emits the field name `ETag` so clients that look up the exact spelling can complete multipart uploads. Header values, explicitly preserved or title-cased names, and HTTP/2 encoding use their existing paths. Regression coverage is in `rustfs/tests/http1_etag.rs`. See [RustFS #10166](https://github.com/rustfs/rustfs/issues/10166) and [hyperium/hyper#2695](https://github.com/hyperium/hyper/issues/2695).

The workspace uses this version for all transitive Hyper users. These changes affect server encoding only. Remove the Cargo patch and this directory once a released Hyper provides equivalent behavior or lets RustFS configure it through a public API. Keep the regression tests. The upstream MIT license is retained in `LICENSE`.

## Date after clock correction

For RustFS #11014, cache the rendered HTTP/1 and HTTP/2 Date by Unix second. Refresh on a change in either direction, including the exact next boundary. The regression is `date_tracks_backward_steps_and_exact_second_boundaries` in `src/common/date.rs`.
