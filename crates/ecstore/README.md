[![RustFS](https://rustfs.com/images/rustfs-github.png)](https://rustfs.com)

# RustFS ECStore - Erasure Coding Storage

<p align="center">
  <strong>High-performance erasure coding storage engine for RustFS distributed object storage</strong>
</p>

<p align="center">
  <a href="https://github.com/rustfs/rustfs/actions/workflows/ci.yml"><img alt="CI" src="https://github.com/rustfs/rustfs/actions/workflows/ci.yml/badge.svg" /></a>
  <a href="https://docs.rustfs.com/">📖 Documentation</a>
  · <a href="https://github.com/rustfs/rustfs/issues">🐛 Bug Reports</a>
  · <a href="https://github.com/rustfs/rustfs/discussions">💬 Discussions</a>
</p>

---

## 📖 Overview

**RustFS ECStore** provides erasure coding storage capabilities for the [RustFS](https://rustfs.com) distributed object storage system. For the complete RustFS experience, please visit the [main RustFS repository](https://github.com/rustfs/rustfs).

## Optional listing metadata index on Linux

For repeated listings on rotating disks, put a private index file on a separate local SSD. The index is off by default. With RustFS stopped, run the following as the service user in a new private directory outside the data roots. Reserve enough free space for the entire file. One process owns the file and must have exclusive access.

```sh
(
  set -eC
  umask 077
  cd /mnt/ssd/rustfs-private
  printf 'RustFS-list-metadata-v1\n' > listing.index
  truncate -s 8G listing.index
)
export RUSTFS_LIST_METADATA_INDEX_FILE=/mnt/ssd/rustfs-private/listing.index
```

Use a regular file owned by the service user with mode 0600, one link, an absolute path without symlinks, and a size of at least two 4096-byte pages aligned to 4096 bytes. RustFS opens it once on first use. A failed open, lock or header check leaves indexing disabled until restart. Protect the file like the original metadata, including encryption at rest where required. It can retain user metadata after deletion. Checksums detect accidental damage and require a trusted directory and device.

Listing workers populate the index on demand while `RUSTFS_LIST_OBJECT_CACHE_ENABLE` is enabled. The first page holds the format marker. Each remaining page holds two records of up to 1958 bytes of XL2 listing metadata each. Size for the working set across all drives with headroom for hash collisions. Without warmup the first visit adds work. Repeated walks after a restart still enumerate and sort names, open the real metadata files and check their identities on supported local filesystems reporting birth times. They can avoid reading the metadata content. The index can be slower on fast source disks or when directory traversal dominates.

Monitor `rustfs_listing_metadata_index_hits_total`, `rustfs_listing_metadata_index_misses_total` and `rustfs_listing_metadata_index_errors_total` for eligible probes and I/O failures. Oversized records, changed identities, invalid checksums and I/O errors fall back to source reads. Index writes have no durability guarantee. To disable, unset the variable and restart. Discard and recreate the file offline after restoring a filesystem snapshot, replacing storage, or changing the index format. Never resize or replace a live index.

### Optional background warmup

To populate an initial range before the first LIST, set these variables alongside the index file. Use the same settings on nodes that host the range.

```sh
export RUSTFS_LIST_METADATA_WARMUP_DIR=example-bucket/logs
export RUSTFS_LIST_METADATA_WARMUP_START=2027-01
export RUSTFS_LIST_METADATA_WARMUP_LIMIT=1000
export RUSTFS_LIST_METADATA_WARMUP_RATE=5
```

Each local disk handle starts one best-effort pass after its startup cleanup wait. The service does not wait for the pass before serving requests. Set `DIR` to a bucket or one bucket-relative directory without a trailing slash. Only immediate child directories participate. The optional `START` is an inclusive child name in listing order and defaults to the beginning. The limit counts candidates, including directory markers, missing metadata and existing hits. It defaults to 1,000 per disk and accepts 1–10,000. The pass keeps only that many names and skips directories with 2,097,152 or more entries including dot entries. Missing directories are not retried. Unset the directory to disable warmup. Invalid settings also disable it.

The rate accepts 1–100 steps per second **across the process**, default 5. One step opens the directory, examines up to 4,096 directory entries, or probes one candidate and reads at most its first 4 KiB on a miss. Steps run one at a time through the background drive admission gate. A full interval follows each step, so slow operations reduce throughput. This bounds candidate reads, not physical IOPS or filesystem metadata traffic. At 5 steps/s, 1,000 candidates take at least 200 seconds plus directory scanning and I/O. Allow for all local disks. Closing or quarantining the disk stops subsequent work. An in-flight blocking operation can finish.

Monitor `rustfs_listing_metadata_warmup_reads_total` for attempted source reads and `rustfs_listing_metadata_warmup_passes_total` by `result` (`complete`, `skipped`, `cancelled` or `invalid`). A completed pass can skip changed, ineligible or already indexed files. Index capacity and collisions affect retention.

## ✨ Features

- Reed-Solomon erasure coding implementation
- Configurable redundancy levels (N+K schemes)
- Automatic data healing and reconstruction
- Multi-drive support with intelligent placement
- Parallel encoding/decoding for performance
- Efficient disk space utilization

## 📚 Documentation

For comprehensive documentation, examples, and usage guides, please visit the main [RustFS repository](https://github.com/rustfs/rustfs).

## 📄 License

This project is licensed under the Apache License 2.0 - see the [LICENSE](../../LICENSE) file for details.

```
Copyright 2024 RustFS Team

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
```

---

<p align="center">
  <strong>RustFS</strong> is a trademark of RustFS, Inc.<br>
  All other trademarks are the property of their respective owners.
</p>

<p align="center">
  Made with ❤️ by the RustFS Storage Team
</p>
