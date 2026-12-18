<p align="center">
  <a href="https://www.youtube.com/watch?v=HkF9n26v20Y"><img src="https://i.ytimg.com/vi/HkF9n26v20Y/maxresdefault.jpg" width="520" alt="Watch RustFS in 60 seconds on YouTube" /></a>
  <br />
  <a href="https://www.youtube.com/watch?v=HkF9n26v20Y">▶ RustFS in 60 seconds</a>
</p>

<p align="center">
  <a href="#quickstart">Quickstart</a>
  · <a href="https://rustfs.com">Website</a>
  · <a href="https://docs.rustfs.com/en/">Documentation</a>
  · <a href="https://github.com/rustfs/rustfs/releases">Releases</a>
  · <a href="https://github.com/rustfs/rustfs/discussions">Discussions</a>
</p>

<p align="center">
  <a href="https://github.com/rustfs/rustfs/actions/workflows/ci.yml"><img alt="CI" src="https://github.com/rustfs/rustfs/actions/workflows/ci.yml/badge.svg" /></a>
  <a href="https://github.com/rustfs/rustfs/actions/workflows/docker.yml"><img alt="Build candidate images" src="https://github.com/rustfs/rustfs/actions/workflows/docker.yml/badge.svg" /></a>
  <a href="https://www.bestpractices.dev/projects/17421"><img alt="OpenSSF Best Practices" src="https://www.bestpractices.dev/projects/17421/badge" /></a>
  <a href="https://discord.gg/NcKBCEJp6P"><img alt="Discord" src="https://img.shields.io/badge/Discord-Join%20Chat-5865F2?logo=discord&logoColor=white" /></a>
</p>

<p align="center">
  English | <a href="README_ZH.md">简体中文</a> |
  <a href="https://readme-i18n.com/rustfs/rustfs?lang=de">Deutsch</a> |
  <a href="https://readme-i18n.com/rustfs/rustfs?lang=es">Español</a> |
  <a href="https://readme-i18n.com/rustfs/rustfs?lang=fr">Français</a> |
  <a href="https://readme-i18n.com/rustfs/rustfs?lang=ja">日本語</a> |
  <a href="https://readme-i18n.com/rustfs/rustfs?lang=ko">한국어</a> |
  <a href="https://readme-i18n.com/rustfs/rustfs?lang=pt">Portuguese</a> |
  <a href="https://readme-i18n.com/rustfs/rustfs?lang=ru">Русский</a>
</p>

**RustFS** is a distributed, S3-compatible object store written in Rust and released under the [Apache 2.0 license](LICENSE). Run it locally for development or across multiple servers for backups, data lakes, and AI training workloads.

## Quickstart

Start RustFS with Docker. This command publishes both ports on `127.0.0.1` and keeps your data in the `rustfs-demo-data` volume.

```bash
docker run -d --name rustfs-demo \
  -p 127.0.0.1:9000:9000 \
  -p 127.0.0.1:9001:9001 \
  -v rustfs-demo-data:/data \
  rustfs/rustfs:latest
```

Once the server is ready, open the [Console](http://127.0.0.1:9001) and enter `rustfsadmin` for both the access key and secret key. Point S3 clients at `http://127.0.0.1:9000`.

### Upload your first object

The image includes the RustFS CLI (`rc`). Run these commands in your terminal to create a bucket, upload a text file, and read it back.

```bash
docker exec rustfs-demo rc alias set local http://127.0.0.1:9000 rustfsadmin rustfsadmin
docker exec rustfs-demo rc bucket create local/demo
printf 'Hello, RustFS!\n' | docker exec -i rustfs-demo rc pipe local/demo/hello.txt
docker exec rustfs-demo rc object show local/demo/hello.txt
```

The last command prints `Hello, RustFS!`. You can also open the `demo` bucket in the Console to see `hello.txt`.

Use `docker stop rustfs-demo` to stop the server and `docker start rustfs-demo` to restart it with the same data.

> [!IMPORTANT]
> Use the default credentials only for local testing. Before allowing remote access, set `RUSTFS_ACCESS_KEY` and `RUSTFS_SECRET_KEY` to unique values and [configure TLS](https://docs.rustfs.com/en/integration/tls-configured).

## Features and compatibility

RustFS provides broad S3 API compatibility for supported features. Check the [S3 compatibility matrix](docs/architecture/s3-compatibility-matrix.md) for the operations and behaviors your application relies on.

| Area | What you can do |
| --- | --- |
| Object storage | Upload large objects in parts, keep multiple versions, query data with S3 Select, and set bucket quotas. |
| Data protection | Use [erasure coding](docs/architecture/erasure-coding.md), bit rot detection, and healing across drives. Set retention periods and legal holds with Object Lock. |
| Data management | Expire objects or move them to remote tiers with lifecycle rules. Configure bucket or [site replication](docs/operations/site-replication-operations.md). |
| Access control | Manage users and policies with IAM, sign in with [OpenID Connect](docs/operations/oidc-console-integration.md), and audit requests. |
| Encryption | Use SSE-C, SSE-S3, or SSE-KMS. SSE-KMS requires a [KMS backend](docs/operations/kms-backend-security.md). Use Vault or AWS KMS in production and reserve Local and Static for development and testing. |
| Operations | Manage storage pools in the Console, collect metrics, and send [bucket event notifications](https://docs.rustfs.com/en/operations/event-notifications). |

### Optional integrations

The [default build](rustfs/Cargo.toml) includes FTPS and WebDAV. To add OpenStack Swift with Keystone authentication or SFTP, build with `--features swift` or `--features sftp`. The `full` feature includes both.

For model serving, [S3 over RDMA](docs/architecture/s3-over-rdma-llm-serving.md) can load model weights directly into GPU memory on supported hardware. See the [NIXL setup guide](docs/operations/nixl-s3-over-rdma.md) or [cuObject setup and benchmark results](docs/operations/cuobject-s3-over-rdma.md). The optional [KV cache bucket engine](docs/architecture/kv-cache-buckets.md) stores inference data that clients can recompute on a cache miss. Entries can disappear at any time.

### Preview features

- [S3 Tables](docs/architecture/s3-tables-support-matrix.md) exposes an Iceberg REST catalog. The support matrix lists tested operations for PyIceberg, DuckDB, and other clients.
- [MinIO on-disk compatibility](docs/architecture/minio-file-format-compat.md) supports one-way import of bucket metadata and eligible IAM records. Default builds read unencrypted MinIO `xl.meta` versions 1–3 and reject encrypted objects. Check the build and key requirements before migrating.

<details>
<summary>Which MinIO encryption formats can RustFS read?</summary>

Default builds import plaintext IAM records and records encrypted with root credentials. A source build with `--features m-compatible` can also read SSE-C objects with the customer key, plus SSE-S3 and SSE-KMS objects and IAM records protected by MinIO's built-in static KMS with the shared master key. This feature is excluded from `default`, `full`, and release binaries and images. No build can read objects sealed by KES or MinKMS.

</details>

## Deployment

Choose an [installation method](https://docs.rustfs.com/en/installation) for your environment. Pin a release version for production deployments.

| Environment | Get started |
| --- | --- |
| Linux and macOS | Follow the [Linux guide](https://docs.rustfs.com/en/installation/linux) or [macOS guide](https://docs.rustfs.com/en/installation/macos), or download a [release binary](https://github.com/rustfs/rustfs/releases). |
| Containers | Use [Docker](https://docs.rustfs.com/en/installation/container/docker), [Podman](https://docs.rustfs.com/en/installation/container/podman), or [Docker Compose](docker-compose-simple.yml). |
| Kubernetes | Deploy with the [Helm chart](https://charts.rustfs.com/) or [RustFS Operator](https://docs.rustfs.com/en/installation/cloud-native/operator). |
| Docker Swarm | Follow the [SwarmCLI guide](https://docs.rustfs.com/en/installation/cloud-native/swarmcli-chart) for the [community chart maintained by Eldara Tech](https://github.com/Eldara-Tech/swarmcli-charts/tree/main/charts/rustfs). |
| Nix and X-CMD | Run `nix run github:rustfs/rustfs -- --help` with [flakes](flake.nix) enabled, or use [X-CMD](https://www.x-cmd.com/install/rustfs). |

### Plan your storage layout

A single-node, single-drive deployment like the quickstart cannot expand in place or join a cluster as a pool. To move to multiple drives, create a new deployment and migrate your data through S3.

To expand a multi-drive cluster, keep every existing pool's endpoints unchanged and append a new pool. Every set must match the cluster's original stripe width, and every pool must preserve the established parity for both STANDARD and RRS. Check [pool layout examples](docs/testing/pool-layout-compatibility.md) and [failure tolerance](docs/operations/cluster-lifecycle-operations.md) before choosing a topology.

<details>
<summary>Docker Compose, bind mounts, and upgrades</summary>

The [single-node Compose file](docker-compose-simple.yml) uses named volumes and a helper that prepares their permissions. It publishes ports on all interfaces by default. Set credentials and restrict network access before running this command from the repository root.

```bash
docker compose -f docker-compose-simple.yml up -d
```

The image runs as `rustfs` (UID/GID `10001:10001`). For bind mounts, grant that user read and write access to all data and log directories and read access to TLS certificates. With rootless containers, NFS, or Kubernetes, check the effective UID/GID and filesystem permissions.

When upgrading from an image that ran as root, stop all instances using the volume first. Verify the host paths and adjust ownership or ACLs only on dedicated RustFS directories, including existing files. Replacing the image does not change their ownership.

At startup, RustFS creates, writes, and deletes temporary files in data roots and internal metadata directories. This check does not cover every object. After upgrading, read an existing object and test uploading, downloading, and deleting a new one.

</details>

<details>
<summary>Build from source</summary>

From the repository root, use the [project's Rust toolchain](rust-toolchain.toml) to compile the server. To include the web Console, run [`bash scripts/static.sh`](scripts/static.sh) before building to download its assets.

```bash
cargo build --release --bin rustfs
./target/release/rustfs --help
```

For a local image built from your checkout, run `make docker-dev-local`. The [docker-buildx.sh](docker-buildx.sh) script uses the [Dockerfile](Dockerfile) to download, verify, and package published binaries by default.

</details>

<details>
<summary>NixOS and the RustFS CLI</summary>

The [flake](flake.nix) exports a NixOS module. Provide credentials through runtime files to keep them out of the Nix store.

```nix
imports = [ inputs.rustfs.nixosModules.rustfs ];

services.rustfs = {
  enable = true;
  accessKeyFile = "/run/secrets/rustfs-access-key";
  secretKeyFile = "/run/secrets/rustfs-secret-key";
  volumes = [ "/var/lib/rustfs" ];
};
```

Install `rc` with `nix profile install github:rustfs/rustfs#rustfs-client`.

</details>

## Operations

- **Migration** · [Copy objects on demand](docs/operations/on-demand-migration.md) from an existing store as clients request them.
- **Single sign-on** · For Microsoft Entra ID app roles, set `RUSTFS_IDENTITY_OPENID_ROLES_CLAIM=roles`. See [OIDC configuration and policy mapping](docs/operations/oidc-console-integration.md).
- **Webhooks** · For a private network target, add its exact `scheme://host:port` to `RUSTFS_OUTBOUND_ALLOW_ORIGINS`. See the [Compose example](docs/operations/outbound-connection-policy.md#docker-compose-example) and [queue storage settings](docs/operations/target-queue-storage.md).
- **Performance** · [Tune the scanner](docs/operations/scanner-runtime-controls.md), [measure scanner overhead](docs/operations/scanner-benchmark-runbook.md), or [adjust drive timeouts](docs/operations/drive-timeout-tuning.md) for slow storage.

## Community

- Ask a question in [Discussions](https://github.com/rustfs/rustfs/discussions) or join us on [Discord](https://discord.gg/NcKBCEJp6P).
- [Report a bug](https://github.com/rustfs/rustfs/issues/new/choose), [disclose a security issue privately](SECURITY.md), or [contribute a change](CONTRIBUTING.md).
- For release notifications, select **Watch → Custom → Releases** on GitHub.
- For business inquiries, email [hello@rustfs.com](mailto:hello@rustfs.com). For jobs, email [jobs@rustfs.com](mailto:jobs@rustfs.com).

### Contributors

Thanks to [everyone](https://github.com/rustfs/rustfs/graphs/contributors) who writes code, tests releases, improves the docs, or answers questions.

<a href="https://github.com/rustfs/rustfs/graphs/contributors">
<picture>
  <source media="(prefers-color-scheme: dark)" srcset="https://raw.githubusercontent.com/rustfs/rustfs/star-history/contributors-dark.svg">
  <img src="https://raw.githubusercontent.com/rustfs/rustfs/star-history/contributors-light.svg" alt="RustFS contributors">
</picture>
</a>

### Star history

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="https://raw.githubusercontent.com/rustfs/rustfs/star-history/star-history-dark.svg">
  <img src="https://raw.githubusercontent.com/rustfs/rustfs/star-history/star-history-light.svg" alt="RustFS star history chart">
</picture>

<p align="center">
  <a href="https://trendshift.io/repositories/14181"><img src="https://trendshift.io/api/badge/repositories/14181" alt="RustFS on Trendshift" width="250" height="55"/></a>
  <a href="https://hellogithub.com/repository/rustfs/rustfs"><img src="https://abroad.hellogithub.com/v1/widgets/recommend.svg?rid=b95bcb72bdc340b68f16fdf6790b7d5b&claim_uid=MsbvjYeLDKAH457&theme=small" alt="Featured on HelloGitHub" /></a>
</p>

## License

[Apache 2.0](LICENSE)

**RustFS** is a trademark of RustFS, Inc. All other trademarks are the property of their respective owners.
