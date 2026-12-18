<p align="center">
  <a href="https://www.youtube.com/watch?v=HkF9n26v20Y"><img src="https://i.ytimg.com/vi/HkF9n26v20Y/maxresdefault.jpg" width="520" alt="在 YouTube 上观看一分钟介绍" /></a>
  <br />
  <a href="https://www.youtube.com/watch?v=HkF9n26v20Y">▶ 一分钟了解 RustFS</a>
</p>

<p align="center">
  <a href="#快速开始">快速开始</a>
  · <a href="https://rustfs.com.cn">官网</a>
  · <a href="https://docs.rustfs.com/zh/">文档</a>
  · <a href="https://github.com/rustfs/rustfs/releases">版本发布</a>
  · <a href="https://github.com/rustfs/rustfs/discussions">社区讨论</a>
</p>

<p align="center">
  <a href="https://github.com/rustfs/rustfs/actions/workflows/ci.yml"><img alt="CI" src="https://github.com/rustfs/rustfs/actions/workflows/ci.yml/badge.svg" /></a>
  <a href="https://github.com/rustfs/rustfs/actions/workflows/docker.yml"><img alt="构建候选镜像" src="https://github.com/rustfs/rustfs/actions/workflows/docker.yml/badge.svg" /></a>
  <a href="https://www.bestpractices.dev/projects/17421"><img alt="OpenSSF Best Practices" src="https://www.bestpractices.dev/projects/17421/badge" /></a>
  <a href="https://discord.gg/NcKBCEJp6P"><img alt="Discord" src="https://img.shields.io/badge/Discord-Join%20Chat-5865F2?logo=discord&logoColor=white" /></a>
</p>

<p align="center">
  <a href="README.md">English</a> | 简体中文 |
  <a href="https://readme-i18n.com/rustfs/rustfs?lang=de">Deutsch</a> |
  <a href="https://readme-i18n.com/rustfs/rustfs?lang=es">Español</a> |
  <a href="https://readme-i18n.com/rustfs/rustfs?lang=fr">Français</a> |
  <a href="https://readme-i18n.com/rustfs/rustfs?lang=ja">日本語</a> |
  <a href="https://readme-i18n.com/rustfs/rustfs?lang=ko">한국어</a> |
  <a href="https://readme-i18n.com/rustfs/rustfs?lang=pt">Portuguese</a> |
  <a href="https://readme-i18n.com/rustfs/rustfs?lang=ru">Русский</a>
</p>

**RustFS** 是用 Rust 编写的开源分布式对象存储系统，兼容 S3 API，采用 [Apache 2.0 许可证](LICENSE)。开发时可以在本机运行，也可以部署到多台服务器上，用于备份、搭建数据湖或存储 AI 训练数据。

## 快速开始

用 Docker 启动 RustFS。下面的命令只向本机开放端口，数据保存在名为 `rustfs-demo-data` 的卷中。

```bash
docker run -d --name rustfs-demo \
  -p 127.0.0.1:9000:9000 \
  -p 127.0.0.1:9001:9001 \
  -v rustfs-demo-data:/data \
  rustfs/rustfs:latest
```

服务就绪后，打开[控制台](http://127.0.0.1:9001)，账号和密钥都填 `rustfsadmin`。使用 S3 客户端时，端点填 `http://127.0.0.1:9000`。

### 上传第一个对象

镜像中已经包含 RustFS 命令行客户端（`rc`）。在终端运行以下命令，创建存储桶，上传一个文本文件，再读回文件内容。

```bash
docker exec rustfs-demo rc alias set local http://127.0.0.1:9000 rustfsadmin rustfsadmin
docker exec rustfs-demo rc bucket create local/demo
printf 'Hello, RustFS!\n' | docker exec -i rustfs-demo rc pipe local/demo/hello.txt
docker exec rustfs-demo rc object show local/demo/hello.txt
```

最后一条命令会输出 `Hello, RustFS!`。在控制台打开 `demo` 存储桶，也能看到 `hello.txt`。

运行 `docker stop rustfs-demo` 停止服务，再用 `docker start rustfs-demo` 启动，数据仍然保留。

> [!IMPORTANT]
> 默认凭据仅供本地测试。开放远程访问前，请自行设置 `RUSTFS_ACCESS_KEY` 和 `RUSTFS_SECRET_KEY`，并[配置 TLS](https://docs.rustfs.com/zh/integration/tls-configured)。

## 功能与兼容性

RustFS 支持常用的 S3 API。接入现有应用前，可以在 [S3 兼容性矩阵](docs/architecture/s3-compatibility-matrix.md)中核对所需的操作和行为。

| 场景 | 功能 |
| --- | --- |
| 对象存储 | 分片上传大文件，保留多个对象版本，使用 S3 Select 查询数据，设置存储桶配额。 |
| 数据保护 | 通过[纠删码](docs/architecture/erasure-coding.md)、静默损坏检测和数据修复保护多盘数据。使用对象锁定设置保留期或法律保留。 |
| 数据管理 | 用生命周期规则让对象过期或迁移到远端存储，配置存储桶复制或[站点复制](docs/operations/site-replication-operations.md)。 |
| 访问控制 | 使用 IAM 管理用户和策略，通过 [OpenID Connect](docs/operations/oidc-console-integration.md) 登录，记录审计日志。 |
| 服务端加密 | 支持 SSE-C、SSE-S3 和 SSE-KMS。使用 SSE-KMS 需先配置 [KMS 后端](docs/operations/kms-backend-security.md)。生产环境可选 Vault 或 AWS KMS，Local 和 Static 仅供开发和测试。 |
| 运维 | 在控制台管理存储池，采集监控指标，配置[存储桶事件通知](https://docs.rustfs.com/zh/operations/event-notifications)。 |

### 可选集成

[默认构建](rustfs/Cargo.toml)包含 FTPS 和 WebDAV。编译时加上 `--features swift` 可启用支持 Keystone 认证的 OpenStack Swift，`--features sftp` 可启用 SFTP。使用 `--features full` 可同时启用两者。

在支持 RDMA 的硬件上，模型推理服务可以通过 [S3 over RDMA](docs/architecture/s3-over-rdma-llm-serving.md) 将模型权重直接加载到 GPU 显存。详见 [NIXL 配置指南](docs/operations/nixl-s3-over-rdma.md)或 [cuObject 配置与实测结果](docs/operations/cuobject-s3-over-rdma.md)。可选的 [KV 缓存桶引擎](docs/architecture/kv-cache-buckets.md)仅适合存放可重新计算的推理数据，缓存条目随时可能失效。

### 预览功能

- [S3 Tables](docs/architecture/s3-tables-support-matrix.md) 提供 Iceberg REST 目录服务。支持矩阵列出了 PyIceberg、DuckDB 等客户端已验证的操作。
- [MinIO 磁盘格式兼容](docs/architecture/minio-file-format-compat.md)支持单向导入存储桶元数据和部分 IAM 记录。默认构建可读取未加密的 MinIO `xl.meta`（版本 1–3），遇到加密对象会拒绝读取。迁移前请核对构建选项和密钥要求。

<details>
<summary>RustFS 可以读取哪些 MinIO 加密格式？</summary>

默认构建可以导入明文或使用根凭据加密的 IAM 记录。使用 `--features m-compatible` 从源码构建后，还能用客户提供的密钥读取 SSE-C 对象，或用共享主密钥读取 MinIO 内置静态 KMS 加密的 SSE-S3、SSE-KMS 对象和 IAM 记录。`default`、`full`、官方发行版二进制文件和镜像均不包含此功能。所有构建都不支持读取由 KES 或 MinKMS 加密的对象。

</details>

## 部署

按运行环境选择[安装方式](https://docs.rustfs.com/zh/installation)。生产环境建议固定到具体的发布版本。

| 环境 | 安装方式 |
| --- | --- |
| Linux 和 macOS | 参考 [Linux 安装指南](https://docs.rustfs.com/zh/installation/linux)或 [macOS 安装指南](https://docs.rustfs.com/zh/installation/macos)，也可以直接下载[发行版二进制文件](https://github.com/rustfs/rustfs/releases)。 |
| 容器 | 使用 [Docker](https://docs.rustfs.com/zh/installation/container/docker)、[Podman](https://docs.rustfs.com/zh/installation/container/podman) 或 [Docker Compose](docker-compose-simple.yml)。 |
| Kubernetes | 通过 [Helm Chart](https://charts.rustfs.com/) 或 [RustFS Operator](https://docs.rustfs.com/zh/installation/cloud-native/operator) 部署。 |
| Docker Swarm | 按照 [SwarmCLI 指南](https://docs.rustfs.com/zh/installation/cloud-native/swarmcli-chart)使用 [Eldara Tech 维护的社区 Chart](https://github.com/Eldara-Tech/swarmcli-charts/tree/main/charts/rustfs)。 |
| Nix 和 X-CMD | 启用 [Nix Flakes](flake.nix) 后运行 `nix run github:rustfs/rustfs -- --help`，或使用 [X-CMD](https://www.x-cmd.com/install/rustfs)。 |

### 规划存储布局

快速开始示例采用单节点单盘部署，无法原地扩容，也不能作为存储池加入集群。如需使用多块磁盘，请新建部署并通过 S3 迁移数据。

多盘集群扩容时，保留所有现有存储池的端点，追加新的存储池。每个纠删集的磁盘数必须与集群最初确定的条带宽度一致，所有存储池也必须分别保持 STANDARD 和 RRS 存储类别原有的校验分片数。部署前请查看[存储池布局示例](docs/testing/pool-layout-compatibility.md)，并确认[故障容忍能力](docs/operations/cluster-lifecycle-operations.md)满足需求。

<details>
<summary>Docker Compose、目录挂载与升级</summary>

[单节点 Compose 配置](docker-compose-simple.yml)使用命名卷，并由辅助容器设置权限。配置默认在所有网络接口上发布端口，请先设置凭据并限制网络访问，再从仓库根目录运行以下命令。

```bash
docker compose -f docker-compose-simple.yml up -d
```

镜像以 `rustfs` 用户（UID/GID 为 `10001:10001`）运行。绑定挂载宿主机目录时，请确保该用户可以读写所有数据和日志目录，并能读取 TLS 证书。使用无根容器、NFS 或 Kubernetes 时，请核对实际生效的 UID/GID 和文件系统权限。

如果旧镜像以 root 身份运行，升级前先停止所有使用该卷的实例。确认宿主机路径后，仅调整 RustFS 专用目录及已有文件的属主或访问控制列表。更换镜像不会自动改变已有文件的属主。

启动时，RustFS 会在数据根目录和内部元数据目录中创建、写入和删除临时文件，无法据此判断每个对象的权限。升级后请读取已有对象，并用新对象验证上传、下载和删除操作。

</details>

<details>
<summary>从源码构建</summary>

在仓库根目录下，使用[项目指定的 Rust 工具链](rust-toolchain.toml)编译服务端。如需内嵌控制台，先运行 [`bash scripts/static.sh`](scripts/static.sh) 下载前端资源。

```bash
cargo build --release --bin rustfs
./target/release/rustfs --help
```

运行 `make docker-dev-local` 可以用当前源码构建本地镜像。[docker-buildx.sh](docker-buildx.sh) 默认通过 [Dockerfile](Dockerfile) 下载、校验并打包已发布的二进制文件。

</details>

<details>
<summary>NixOS 和 RustFS 命令行客户端</summary>

[Flake](flake.nix) 提供了 NixOS 模块。通过运行时文件提供凭据，避免把密钥写入 Nix store。

```nix
imports = [ inputs.rustfs.nixosModules.rustfs ];

services.rustfs = {
  enable = true;
  accessKeyFile = "/run/secrets/rustfs-access-key";
  secretKeyFile = "/run/secrets/rustfs-secret-key";
  volumes = [ "/var/lib/rustfs" ];
};
```

运行 `nix profile install github:rustfs/rustfs#rustfs-client` 安装 `rc`。

</details>

## 运维指南

- **数据迁移** · 使用[按需迁移](docs/operations/on-demand-migration.md)，在客户端读取对象时从原存储拉取数据。
- **单点登录** · 如需使用 Microsoft Entra ID 应用角色，设置 `RUSTFS_IDENTITY_OPENID_ROLES_CLAIM=roles`。详见 [OIDC 配置与策略映射](docs/operations/oidc-console-integration.md)。
- **Webhook** · 向内网发送事件时，在 `RUSTFS_OUTBOUND_ALLOW_ORIGINS` 中填写目标的 `协议://主机:端口`，不含路径。详见 [Compose 示例](docs/operations/outbound-connection-policy.md#docker-compose-example)和[队列存储配置](docs/operations/target-queue-storage.md)。
- **性能调优** · [调整扫描器参数](docs/operations/scanner-runtime-controls.md)、[测量扫描开销](docs/operations/scanner-benchmark-runbook.md)，或为慢速存储[调整磁盘超时](docs/operations/drive-timeout-tuning.md)。

## 社区

- 在 [GitHub Discussions](https://github.com/rustfs/rustfs/discussions) 提问，或加入 [Discord](https://discord.gg/NcKBCEJp6P) 交流。
- [提交 Bug](https://github.com/rustfs/rustfs/issues/new/choose)、[私下报告安全问题](SECURITY.md)或[参与贡献](CONTRIBUTING.md)。
- 如需接收新版本通知，在 GitHub 仓库页面选择 **Watch → Custom → Releases**。
- 商务合作请联系 [hello@rustfs.com](mailto:hello@rustfs.com)，求职请联系 [jobs@rustfs.com](mailto:jobs@rustfs.com)。

### 贡献者

感谢每一位参与开发、测试、撰写文档和答疑的[贡献者](https://github.com/rustfs/rustfs/graphs/contributors)。

<a href="https://github.com/rustfs/rustfs/graphs/contributors">
<picture>
  <source media="(prefers-color-scheme: dark)" srcset="https://raw.githubusercontent.com/rustfs/rustfs/star-history/contributors-dark.svg">
  <img src="https://raw.githubusercontent.com/rustfs/rustfs/star-history/contributors-light.svg" alt="RustFS 贡献者">
</picture>
</a>

### Star 历史

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="https://raw.githubusercontent.com/rustfs/rustfs/star-history/star-history-dark.svg">
  <img src="https://raw.githubusercontent.com/rustfs/rustfs/star-history/star-history-light.svg" alt="RustFS Star 历史图表">
</picture>

<p align="center">
  <a href="https://trendshift.io/repositories/14181"><img src="https://trendshift.io/api/badge/repositories/14181" alt="RustFS on Trendshift" width="250" height="55"/></a>
  <a href="https://hellogithub.com/repository/rustfs/rustfs"><img src="https://abroad.hellogithub.com/v1/widgets/recommend.svg?rid=b95bcb72bdc340b68f16fdf6790b7d5b&claim_uid=MsbvjYeLDKAH457&theme=small" alt="Featured on HelloGitHub" /></a>
</p>

## 许可证

[Apache 2.0](LICENSE)

**RustFS** 是 RustFS, Inc. 的商标。所有其他商标均为其各自所有者的财产。
