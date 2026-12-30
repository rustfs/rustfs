[![RustFS](https://repository-images.githubusercontent.com/722597620/0fa936a2-8164-4f53-867f-def4beb64b21)](https://rustfs.com.cn)

<p align="center">RustFS 是一个基于 Rust 构建的高性能分布式对象存储系统。</p>

<p align="center">
  <a href="https://github.com/rustfs/rustfs/actions/workflows/ci.yml"><img alt="CI" src="https://github.com/rustfs/rustfs/actions/workflows/ci.yml/badge.svg" /></a>
  <a href="https://github.com/rustfs/rustfs/actions/workflows/docker.yml"><img alt="构建并推送 Docker 镜像" src="https://github.com/rustfs/rustfs/actions/workflows/docker.yml/badge.svg" /></a>
  <a href="https://www.bestpractices.dev/projects/17421"><img alt="OpenSSF Best Practices" src="https://www.bestpractices.dev/projects/17421/badge" /></a>
  <img alt="GitHub 提交活跃度" src="https://img.shields.io/github/commit-activity/m/rustfs/rustfs"/>
  <img alt="Github 最新提交" src="https://img.shields.io/github/last-commit/rustfs/rustfs"/>
  <a href="https://discord.gg/NcKBCEJp6P"><img alt="Discord" src="https://img.shields.io/badge/Discord-Join%20Chat-5865F2?logo=discord&logoColor=white" /></a>
  <a href="https://join.slack.com/t/rustfs-community/shared_invite/zt-4m8x639ra-Kwby7yhTHnKI9XDqVkokdA"><img alt="Slack" src="https://img.shields.io/badge/Slack-Join%20Chat-4A154B?logo=slack&logoColor=white" /></a>
  <a href="https://hellogithub.com/repository/rustfs/rustfs" target="_blank"><img src="https://abroad.hellogithub.com/v1/widgets/recommend.svg?rid=b95bcb72bdc340b68f16fdf6790b7d5b&claim_uid=MsbvjYeLDKAH457&theme=small" alt="Featured｜HelloGitHub" /></a>
</p>

<p align="center">
  Discord 将在一个月后关闭，转向 Slack Channel。
</p>


<p align="center">
<a href="https://trendshift.io/repositories/14181" target="_blank"><img src="https://trendshift.io/api/badge/repositories/14181" alt="rustfs%2Frustfs | Trendshift" style="width: 250px; height: 55px;" width="250" height="55"/></a>
</p>

<p align="center">
  <a href="https://docs.rustfs.com/zh/installation">快速开始</a>
  · <a href="https://docs.rustfs.com/">文档</a>
  · <a href="https://github.com/rustfs/rustfs/issues">报告 Bug</a>
  · <a href="https://github.com/rustfs/rustfs/discussions">社区讨论</a>
</p>

<p align="center">
  <a href="https://github.com/rustfs/rustfs/blob/main/README.md">English</a> | 简体中文 |
  <a href="https://readme-i18n.com/rustfs/rustfs?lang=de">Deutsch</a> |
  <a href="https://readme-i18n.com/rustfs/rustfs?lang=es">Español</a> |
  <a href="https://readme-i18n.com/rustfs/rustfs?lang=fr">français</a> |
  <a href="https://readme-i18n.com/rustfs/rustfs?lang=ja">日本語</a> |
  <a href="https://readme-i18n.com/rustfs/rustfs?lang=ko">한국어</a> |
  <a href="https://readme-i18n.com/rustfs/rustfs?lang=pt">Portuguese</a> |
  <a href="https://readme-i18n.com/rustfs/rustfs?lang=ru">Русский</a>
</p>

RustFS 是一个基于 Rust 构建的高性能分布式对象存储系统。Rust 是全球最受开发者喜爱的编程语言之一，RustFS 结合了 MinIO 的简洁性与 Rust 的内存安全及高性能优势。它为已支持功能提供广泛的 S3 API 兼容性，完全开源，并专为数据湖、人工智能（AI）和大数据负载进行了优化。

与其他存储系统不同，RustFS 采用更宽松、商业友好的 Apache 2.0 许可证，避免了 AGPL 协议的限制。以 Rust 为基石，RustFS 为下一代对象存储提供了更快的速度和更安全的分布式特性。

## 特征和功能状态

- **高性能**：基于 Rust 构建，确保极致的速度和资源效率。
- **分布式架构**：可扩展且容错的设计，适用于大规模部署。
- **S3 兼容性**：与常见 S3 兼容应用和工具集成，当前覆盖范围见 [S3 兼容矩阵](docs/architecture/s3-compatibility-matrix.md)。
- **数据湖支持**：专为高吞吐量的大数据和 AI 工作负载优化。
- **完全开源**：采用 Apache 2.0 许可证，鼓励社区贡献和商业使用。
- **简单易用**：设计简洁，易于部署和管理。

状态说明：✅ 可用 —— 已发布并有 CI 门禁覆盖；🧪 预览 —— 已发布但需显式开关，或兼容性承诺有边界；🧬 Alpha —— 早期功能，接口或行为仍可能变化。

| 功能                         | 状态     | 功能                           | 状态     |
| :--------------------------- | :------- | :----------------------------- | :------- |
| **S3 核心功能**              | ✅ 可用  | **分布式模式**                 | ✅ 可用  |
| **上传 / 下载**              | ✅ 可用  | **单机模式**                   | ✅ 可用  |
| **版本控制**                 | ✅ 可用  | **Bitrot (防数据腐烂)**        | ✅ 可用  |
| **对象锁定 (WORM)**          | ✅ 可用  | **修复与扫描器**               | ✅ 可用  |
| **服务端加密 (SSE)**         | ✅ 可用  | **存储池扩容 / 下线**          | ✅ 可用  |
| **RustFS KMS**               | ✅ 可用  | **存储桶复制**                 | ✅ 可用  |
| **生命周期管理 (ILM)**       | ✅ 可用  | **站点复制**                   | ✅ 可用  |
| **ILM 分层 (远端 S3)**       | ✅ 可用  | **存储桶配额**                 | ✅ 可用  |
| **S3 Select**                | ✅ 可用  | **事件通知**                   | ✅ 可用  |
| **S3 Tables (Iceberg REST)** | ✅ 可用  | **审计日志**                   | ✅ 可用  |
| **IAM / 策略**               | ✅ 可用  | **日志与可观测性**             | ✅ 可用  |
| **OIDC / SSO**               | ✅ 可用  | **Web 控制台**                 | ✅ 可用  |
| **Keystone 认证**            | ✅ 可用  | **K8s Helm Chart**             | ✅ 可用  |
| **Swift API**                | ✅ 可用  | **FTPS / WebDAV**              | ✅ 可用  |
| **多租户**                   | ✅ 可用  | **SFTP**                       | ✅ 可用  |
| **MinIO 迁移**               | ✅ 可用  | **Zero Downtime expansion**    | ✅ 可用  |
| **S3 Over RDMA**             | 🧬 Alpha | **KV Bucket**                  | 🧬 Alpha |
| **S3 Vector**                | 🧬 Alpha | **Erasure Code**               | ✅ 可用  |
| **Native CLI(rc)**           | ✅ 可用  |                                |          |

说明：

- **服务端加密**：支持 SSE-C、SSE-S3 与 SSE-KMS。SSE-KMS 必须先配置 KMS 服务；未配置 KMS 时请求 `aws:kms` 会被拒绝，不会降级到本地主密钥。
- **RustFS KMS**：生产环境支持 Vault（KV2 / Transit）与 AWS KMS 后端；`Local` 与 `Static` 后端仅供开发与测试使用，详见 [KMS 后端安全属性](docs/operations/kms-backend-security.md)。
- **MinIO 迁移**：默认构建支持直接读取未加密的 MinIO `xl.meta`（meta_ver 1–3），并将 `.minio.sys` 下的存储桶元数据与明文或根凭据加密的 IAM 记录单向导入 `.rustfs.sys`，遇到 MinIO 加密对象则按 fail-closed 拒绝读取；启用 `--features m-compatible` 的源码构建（不包含在 `default`、`full` 及预编译发布二进制/镜像中）可额外读取基于共享主密钥的 MinIO 内置静态 KMS（`SSE-S3` / `SSE-KMS`）对象、`SSE-C` 对象与静态 KMS IAM 记录，外部 KES / MinKMS 加密对象在所有构建中均不支持，详见 [MinIO 磁盘格式互操作性说明](docs/architecture/minio-file-format-compat.md)。

## RustFS vs MinIO 性能对比

**压力测试环境参数：**

| 类型 | 参数     | 备注                                                      |
| ---- | -------- | --------------------------------------------------------- |
| CPU  | 2 核     | Intel Xeon (Sapphire Rapids) Platinum 8475B , 2.7/3.2 GHz |
| 内存 | 4GB      |                                                           |
| 网络 | 15Gbps   |                                                           |
| 硬盘 | 40GB x 4 | IOPS 3800 / Drive                                         |

<https://github.com/user-attachments/assets/2e4979b5-260c-4f2c-ac12-c87fd558072a>

### RustFS vs 其他对象存储

| 特性           | RustFS                                                                                                              | 其他对象存储                                                             |
| :------------- | :------------------------------------------------------------------------------------------------------------------ | :----------------------------------------------------------------------- |
| **控制台体验** | **功能强大的控制台**<br>提供全面的管理界面。                                                                        | **基础/简陋的控制台**<br>通常功能过于简单或缺失关键特性。                |
| **语言与安全** | **基于 Rust 开发**<br>天生的内存安全。                                                                              | **基于 Go 或 C 开发**<br>存在内存 GC 停顿或内存泄漏的潜在风险。          |
| **数据主权**   | **无遥测 / 完全合规**<br>防止未经授权的数据跨境传输。完全符合 GDPR (欧盟/英国)、CCPA (美国) 和 APPI (日本) 等法规。 | **潜在风险**<br>可能存在法律风险和隐蔽的数据遥测（Telemetry）。          |
| **开源协议**   | **宽松的 Apache 2.0**<br>商业友好，无“毒丸”条款。                                                                   | **受限的 AGPL v3**<br>存在许可证陷阱和知识产权污染的风险。               |
| **兼容性**     | **S3 核心兼容**<br>适配常见 S3 兼容客户端，覆盖范围以兼容矩阵为准。                                                  | **兼容性不一**<br>虽然支持 S3，但可能缺乏对本地云厂商或特定 API 的支持。 |
| **边缘与 IoT** | **强大的边缘支持**<br>非常适合安全、创新的边缘设备。                                                                | **边缘支持较弱**<br>对于边缘网关来说通常过于沉重。                       |
| **成本**       | **稳定且免费**<br>免费社区支持，稳定的商业定价。                                                                    | **高昂成本**<br>1PiB 的成本可能高达 250,000 美元。                       |
| **风险控制**   | **企业级风险规避**<br>清晰的知识产权，商业使用安全无忧。                                                            | **法律风险**<br>知识产权归属模糊及使用限制风险。                         |

## 保持领先

在 GitHub 上为 RustFS 点赞，即可第一时间收到新版本发布通知。

<img src="https://github.com/user-attachments/assets/7ee40bb4-3e46-4eac-b0d0-5fbeb85ff8f3" />

## 快速开始

> [!IMPORTANT]
> **Pool 扩容 Notice：**
>
> - 单节点单盘（SNSD）部署仅支持使用本地路径独立运行，不支持原地扩容，也不能作为 Pool 加入集群。如需改为多盘拓扑，请创建新部署并通过 S3 迁移数据。
> - 已有多盘 Pool 的端点和 Erasure Set 宽度应保持不变，扩容应追加新的 Pool。使用省略号表达式扩容时，每个 Pool 参数都必须包含省略号表达式，并展开为至少两个磁盘端点。
> - 允许单节点多盘 Pool，也允许多节点、每节点一盘的 Pool，但必须满足 Erasure Set 布局和 EC 配置要求；配置合法不代表能够容忍整台主机故障。
>
> 这些拓扑规则与 MinIO 一致，但两者的默认 parity 选择方式存在差异。扩容前请阅读 [Pool 布局兼容性与回归测试说明](docs/testing/pool-layout-compatibility.md)。

请按照以下步骤快速上手 RustFS：

### 1. 一键安装脚本 (选项 1)

```bash
curl -O https://rustfs.com/install_rustfs.sh && bash install_rustfs.sh
```

### 2\. Docker 快速启动 (选项 2)

RustFS 容器以非 root 用户 `rustfs` (UID/GID `10001:10001`) 运行。如果您通过 Docker 或 Compose 绑定挂载宿主机目录，请务必确保所有挂载路径都对该用户可写，否则启动时可能出现权限拒绝错误。这不仅适用于数据目录和日志目录，也适用于启用 `RUSTFS_TLS_PATH` 时挂载的 TLS 证书目录。

```bash
# 创建数据和日志目录
mkdir -p data logs

# 更改这两个目录的所有者
chown -R 10001:10001 data logs

# 使用最新版本运行
docker run -d -p 9000:9000 -p 9001:9001 -v $(pwd)/data:/data -v $(pwd)/logs:/logs rustfs/rustfs:latest

# 使用指定版本运行
docker run -d -p 9000:9000 -p 9001:9001 -v $(pwd)/data:/data -v $(pwd)/logs:/logs rustfs/rustfs:1.0.5
```

如果您通过绑定挂载启用 TLS 证书目录，也请用同样方式准备该目录：

```bash
mkdir -p certs
chown -R 10001:10001 certs
```

您也可以使用 Docker Compose。使用根目录下的 `docker-compose-simple.yml` 文件：

```bash
docker compose -f docker-compose-simple.yml up -d
```

在使用 Compose 且包含宿主机绑定挂载时，请先确认：

- 所有挂载到容器内的宿主机路径都对 `10001:10001` 可写。
- 如果启用了 TLS，挂载到 `/opt/tls` 的证书目录也需要对 `10001:10001` 可读。
- 如果不方便调整宿主机目录归属，可以为 `rustfs` 服务显式设置 `user: "<host-uid>:<host-gid>"`。
- `docker-compose-simple.yml` 为命名 volume 提供了 `volume-permission-helper` 服务；`docker-compose-simple.yml` 使用宿主机绑定挂载，因此需要您在启动前自行准备目录权限。

### 3\. 源码编译 (选项 3) - 进阶用户

适用于希望从源码构建支持多架构 RustFS Docker 镜像的开发者：

```bash
# 在本地构建多架构镜像
./docker-buildx.sh

# 在本地构建单平台镜像
./docker-buildx.sh -p linux/amd64

# 构建并推送到仓库
./docker-buildx.sh --push

# 构建指定版本
./docker-buildx.sh --release 1.0.5 --push

# 构建并推送到自定义仓库
./docker-buildx.sh --registry your-registry.com --namespace yourname --push
```

`docker-buildx.sh` 脚本支持：
- **多架构构建**: `linux/amd64`, `linux/arm64`
- **自动版本检测**: 使用 git tags 或 commit hash
- **灵活的仓库支持**: 支持 Docker Hub, GitHub Container Registry 等
- **构建优化**: 包含缓存和并行构建

为了方便起见，您也可以使用 Make 命令：

```bash
make docker-buildx                    # 本地构建
make docker-buildx-push               # 构建并推送
make docker-buildx-version VERSION=1.0.5  # 构建指定版本
make help-docker                      # 显示所有 Docker 相关命令
```

> **注意 (macOS 交叉编译)**: macOS 默认的 `ulimit -n` 限制为 256，因此在使用 `cargo zigbuild` 或 `./build-rustfs.sh --platform ...` 交叉编译 Linux 版本时，可能会因 `ProcessFdQuotaExceeded` 失败。构建脚本会尝试自动提高限制，但如果您仍然看到警告，请在构建前在终端运行 `ulimit -n 4096` (或更高)。

### 4\. 使用 Helm Chart 安装 (选项 4) - 云原生环境

请按照 [Helm Chart README](https://charts.rustfs.com) 上的说明在 Kubernetes 集群上安装 RustFS。

### 5\. Nix Flake (Option 5)

如果你已经 启用了 [Nix Flakes 功能](https://nixos.wiki/wiki/Flakes#Enable_flakes):

```bash
# 直接运行，无需安装
nix run github:rustfs/rustfs

# 编译二进制文件
nix build github:rustfs/rustfs
./result/bin/rustfs --help

# 或者从本地检出的代码库运行/编译
nix build
nix run
```

该 Flake 同时提供 NixOS 模块和 RustFS `rc` 客户端。将
`inputs.rustfs.nixosModules.rustfs` 加入 `imports`，并通过运行时密钥文件
（例如 sops-nix 或 agenix）配置 `accessKeyFile` 与 `secretKeyFile`，避免密钥
进入 Nix store。客户端包为
`inputs.rustfs.packages.${pkgs.system}.rustfs-client`，安装后的命令名为 `rc`。

### 6\. X-CMD (Option 6)

如果你是 [x-cmd](https://www.x-cmd.com/install/rustfs) 用户：

```bash
# 直接运行，无需安装
x rustfs

# 下载二进制文件并安装到全局环境中
x env use rustfs
rustfs --help
```

### 7\. 使用 SwarmCLI Chart 部署到 Docker Swarm (Option 7)

请按照 [SwarmCLI Chart 指南](https://docs.rustfs.com/zh/installation/cloud-native/swarmcli-chart)，使用开源的 [SwarmCLI `rustfs` Chart](https://github.com/Eldara-Tech/swarmcli-charts/tree/main/charts/rustfs) 在 Docker Swarm 上运行 RustFS，可部署为单节点服务，或每个节点一个对等节点、采用纠删码的分布式集群。该 Chart 将 root 凭证保存在 Docker Secret 中并拒绝默认的 `rustfsadmin` 密钥，以带版本的发布进行升级和回滚，并可通过 Traefik 以 HTTPS 提供 S3 API。控制台默认关闭，需要时再启用。该 Chart 和 [SwarmCLI](https://github.com/Eldara-Tech/swarmcli) 由 Eldara Tech 维护，并非 RustFS 项目的一部分。

---

### 访问 RustFS

1. **访问控制台**: 打开浏览器并访问 `http://localhost:9001` 进入 RustFS 控制台。
   - 默认账号/密码: `rustfsadmin` / `rustfsadmin`
2. **创建存储桶**: 使用控制台为您​​的对象创建一个新的存储桶 (Bucket)。
3. **上传对象**: 您可以直接通过控制台上传文件，或使用 S3 兼容的 API/客户端与您的 RustFS 实例进行交互。

**注意**: 如果您希望通过 `https` 访问 RustFS 实例，请参考 [TLS 配置文档](https://docs.rustfs.com/integration/tls-configured)。

## 文档

有关详细文档，包括配置选项、API 参考和高级用法，请访问我们的 [官方文档](https://docs.rustfs.com)。

## 获取帮助

如果您有任何问题或需要帮助：

- 查看 [FAQ](https://github.com/rustfs/rustfs/discussions/categories/q-a) 寻找常见问题和解决方案。
- 加入我们的 [GitHub Discussions](https://github.com/rustfs/rustfs/discussions) 提问并分享您的经验。
- 在我们的 [GitHub Issues](https://github.com/rustfs/rustfs/issues) 页面提交 Bug 报告或功能请求。

## 链接

- [官方文档](https://docs.rustfs.com) - 必读手册
- [更新日志](https://github.com/rustfs/rustfs/releases) - 版本变更记录
- [社区讨论](https://github.com/rustfs/rustfs/discussions) - 社区交流地
- [Discord](https://discord.gg/NcKBCEJp6P) - 与 RustFS 社区交流。Discord 将在一个月后关闭，转向 Slack Channel。
- [Slack](https://join.slack.com/t/rustfs-community/shared_invite/zt-4m8x639ra-Kwby7yhTHnKI9XDqVkokdA) - 与 RustFS 社区交流

## 联系方式

- **Bug 反馈**: [GitHub Issues](https://github.com/rustfs/rustfs/issues)
- **商务合作**: [hello@rustfs.com](mailto:hello@rustfs.com)
- **工作机会**: [jobs@rustfs.com](mailto:jobs@rustfs.com)
- **一般讨论**: [GitHub Discussions](https://github.com/rustfs/rustfs/discussions)
- **贡献指南**: [CONTRIBUTING.md](CONTRIBUTING.md)

## 贡献者

RustFS 是一个社区驱动的项目，我们感谢所有的贡献。请查看 [贡献者](https://github.com/rustfs/rustfs/graphs/contributors) 页面，看看那些让 RustFS 变得更好的了不起的人们。

<a href="https://github.com/rustfs/rustfs/graphs/contributors">
<picture>
  <source media="(prefers-color-scheme: dark)" srcset="https://raw.githubusercontent.com/rustfs/rustfs/star-history/contributors-dark.svg">
  <img src="https://raw.githubusercontent.com/rustfs/rustfs/star-history/contributors-light.svg" alt="RustFS 贡献者">
</picture>
</a>

## Star 历史

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="https://raw.githubusercontent.com/rustfs/rustfs/star-history/star-history-dark.svg">
  <img src="https://raw.githubusercontent.com/rustfs/rustfs/star-history/star-history-light.svg" alt="RustFS Star 历史图表">
</picture>

## 许可证

[Apache 2.0](https://opensource.org/licenses/Apache-2.0)

**RustFS** 是 RustFS, Inc. 的商标。所有其他商标均为其各自所有者的财产。
