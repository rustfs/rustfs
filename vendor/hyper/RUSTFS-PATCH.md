# RustFS patches to Hyper

This directory contains the published Hyper 1.12.0 source. The released source corresponds to upstream commit `7f67699ce32d717081deb7018b4da7d679277ac0` and crates.io SHA-256 `2c3e324da4c95177d6291d4c8730197c0d1822f8a9766814a4a44fa5ab797c9c`.

## HTTP/2 Expect support

The four-file backport of [hyperium/hyper#4217](https://github.com/hyperium/hyper/pull/4217), commit `6d363f774910ac069a830783c23e409c59371fb1`, sends one HTTP/2 100 Continue response when the service first waits for request body data. A final response without reading the body takes precedence. Non-Expect traffic uses the existing path without a new allocation.

Regression coverage is in `rustfs/tests/http_expect_continue.rs`. See [RustFS #9460](https://github.com/rustfs/rustfs/issues/9460).

## HTTP/1 ETag spelling

The default HTTP/1 server encoder emits the field name `ETag` so clients that look up the exact spelling can complete multipart uploads. Header values, explicitly preserved or title-cased names, and HTTP/2 encoding use their existing paths. Regression coverage is in `rustfs/tests/http1_etag.rs`. See [RustFS #10166](https://github.com/rustfs/rustfs/issues/10166) and [hyperium/hyper#2695](https://github.com/hyperium/hyper/issues/2695).

The workspace uses this version for all transitive Hyper users. Both changes affect server encoding only. Remove the Cargo patch and this directory once a released Hyper provides equivalent behavior or lets RustFS configure it through a public API. Keep the regression tests. The upstream MIT license is retained in `LICENSE`.
