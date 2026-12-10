// Copyright 2026 RustFS Team
// SPDX-License-Identifier: Apache-2.0

//! Stateless wire contracts and gateway protocol codecs for S3 Tables and Apache Iceberg REST Catalog.
//!
//! Organized into three protocol domains with zero storage, catalog-engine, IAM, or policy dependencies:
//! - [`s3tables`]: AWS `s3tables` `/buckets` control-plane gateway dialect, route claiming, ARN codec,
//!   REST-JSON request/response DTOs, and [`s3tables::TablesGatewayService`] backend trait.
//! - [`iceberg_rest`]: Standard Apache Iceberg REST Catalog v1 wire DTOs, `%1F` namespace separator codec,
//!   `pageToken`/`pageSize` pagination codec, `x-iceberg-access-delegation` / `vended-credentials` constants,
//!   idempotency header helpers, and standard Iceberg JSON error envelopes.
//! - [`admin_ext`]: Stateless wire DTOs and constants for RustFS catalog operational and admin extension routes
//!   (directory status, backup/restore, maintenance, external catalog bridge, diagnostics, recovery, rollback).

pub mod admin_ext;
pub mod iceberg_rest;
pub mod s3tables;
