[![RustFS](https://rustfs.com/images/rustfs-github.png)](https://rustfs.com)

# RustFS MadAdmin - Administrative Interface

<p align="center">
  <strong>Advanced administrative interface and management tools for RustFS distributed object storage</strong>
</p>

<p align="center">
  <a href="https://github.com/rustfs/rustfs/actions/workflows/ci.yml"><img alt="CI" src="https://github.com/rustfs/rustfs/actions/workflows/ci.yml/badge.svg" /></a>
  <a href="https://docs.rustfs.com/">📖 Documentation</a>
  · <a href="https://github.com/rustfs/rustfs/issues">🐛 Bug Reports</a>
  · <a href="https://github.com/rustfs/rustfs/discussions">💬 Discussions</a>
</p>

---

## 📖 Overview

**RustFS MadAdmin** provides advanced administrative interface and management tools for the [RustFS](https://rustfs.com) distributed object storage system. For the complete RustFS experience, please visit the [main RustFS repository](https://github.com/rustfs/rustfs).

## ✨ Features

- Comprehensive cluster management and monitoring
- Real-time performance metrics and analytics
- Automated backup and disaster recovery tools
- User and permission management interface
- System health monitoring and alerting
- Configuration management and deployment tools

## 📚 Documentation

Create `AdminClient` with the management origin, such as `http://127.0.0.1:9001`. Configure your S3 client with the data origin separately. If a trusted reverse proxy adds a path prefix, pass the full Admin API prefix to `with_api_prefix`, such as `/proxy/rustfs/admin`. For temporary credentials, pass the session token to `with_session_token`.

The client uses Admin API V5 exclusively. Pass a resource path such as `/v5/scanner` to `get_json`. For heal requests, keep the returned `healJobs/...` name and use the opaque page token for continuation. Cancelling a heal requires the job name and checks the current target and revision.

Scanner resets and migration backfills return operations. Keep the operation name to check progress instead of submitting the mutation again. Use `start_bucket_backfill_v5` when the caller needs to supply the observed migration status etag and a stable request ID.

For comprehensive documentation, examples, and usage guides, please visit the main [RustFS repository](https://github.com/rustfs/rustfs).

## 📄 License

This project is licensed under the Apache License 2.0 - see the [LICENSE](../../LICENSE) file for details.
