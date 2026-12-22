[![RustFS](https://rustfs.com/images/rustfs-github.png)](https://rustfs.com)

# RustFS IAM - Identity & Access Management

<p align="center">
  <strong>Identity and access management system for RustFS distributed object storage</strong>
</p>

<p align="center">
  <a href="https://github.com/rustfs/rustfs/actions/workflows/ci.yml"><img alt="CI" src="https://github.com/rustfs/rustfs/actions/workflows/ci.yml/badge.svg" /></a>
  <a href="https://docs.rustfs.com/">📖 Documentation</a>
  · <a href="https://github.com/rustfs/rustfs/issues">🐛 Bug Reports</a>
  · <a href="https://github.com/rustfs/rustfs/discussions">💬 Discussions</a>
</p>

---

## 📖 Overview

**RustFS IAM** provides identity and access management capabilities for the [RustFS](https://rustfs.com) distributed object storage system. For the complete RustFS experience, please visit the [main RustFS repository](https://github.com/rustfs/rustfs).

## ✨ Features

- User and group management with RBAC
- Service account and API key authentication
- Policy engine with fine-grained permissions
- LDAP/Active Directory integration
- Multi-factor authentication support
- Session management and token validation

## Policy administration

The `admin:CreatePolicy` permission grants write access to all custom policy documents. The `add-canned-policy` endpoint creates a new document or replaces an existing one. Replacing a policy changes permissions for every user and group attached to it, including the caller. Grant this permission only to trusted IAM administrators.

Built-in policy names are reserved. Create a custom policy under a different name and explicitly attach it to the intended identities. Before upgrading, review any stored custom policies sharing a built-in name. The write guard does not rewrite existing documents.

## 📚 Documentation

For comprehensive documentation, examples, and usage guides, please visit the main [RustFS repository](https://github.com/rustfs/rustfs).

## 📄 License

This project is licensed under the Apache License 2.0 - see the [LICENSE](../../LICENSE) file for details.
