# RustFS gRPC 双向流架构评审与实战手册

**Use this when:** 核查节点间双向流的实现范围、复现小对象 GET 与 PUT 基线、设计写入协议或判断是否需要新的文件传输后端。

先看[中文架构决策与不变量](../architecture/internode-bidirectional-rpc-streaming-zh.md)或[英文原文](../architecture/internode-bidirectional-rpc-streaming.md)，再按本文执行。文中的 P0、P1、P2 分别对应读版本、写入发布、外部分片。历史 [gRPC A/B 手册](internode-grpc-benchmark-runbook.md) 中同名阶段对应传输调优、通道隔离、编码优化。运行 `scripts/run_internode_grpc_ab_bench.sh --stage p1` 无法启用双向写入。

## 先判断要解决的问题

| 阶段 | 现有能力 | 需要回答的问题 | 进入下一步的条件 |
|---|---|---|---|
| [P0](#p0-readversionstream) | `ReadVersionStream` 已有客户端、服务端和 GET 路由，默认关闭。Unary 与 Batch 可分别测量 | 同样的读取仲裁下，每次成功 GET 的开销能否降低？纯 PUT 是否受干扰？ | 先证明命中目标路径，取得可复算的 GET 和 PUT 对照，排除背压误修复并证明真实损坏仍能恢复 |
| [P1](#p1-renamedata) | `RenameDataBatch` 接收一批请求、逐盘返回。`RenameDataStream` 可选跨批次复用 | 节点内聚合以后，独立 RPC 的固定开销是否仍主导提交？ | 测量现有批量路径，验证写入状态机与兼容边界，按端到端收益决定是否扩大试用 |
| [P2](#p2-http) | 外部分片默认走 TCP/HTTP。`WriteStream`、`ReadAt` 仅有接口和未实现响应 | 外部读写是否受传输本身限制？ | 先证明有实质外部字节和传输瓶颈。证据不足就保留 HTTP，可独立结束本阶段 |

同一阶段分别记录“代码已接线”“测试实际运行”“真机命中”“达到推广门槛”。测试存在、编译通过、一次吞吐提高都不足以替代后两项。P0 的握手、连接退役、背压及读修复改进属于读路径可靠性工作，不能据此认定 P1 写协议已经实现。

### 1. 固定被测版本

以下片段从仓库根目录的 Bash 会话执行。先记录远程基线，再在干净的隔离工作树中构建。不要把当前开发分支的代码、旧二进制或未提交的文件当成远程基线。已有工作树有修改时保留它，另建干净目录。需要离线复核时用已取得的完整提交号并注明未刷新远端。

```bash
set -euo pipefail
umask 077
git fetch origin main
REV=$(git rev-parse refs/remotes/origin/main)
OUT=$(mktemp -d "${TMPDIR:-/tmp}/rustfs-rpc.XXXXXXXX")
printf '%s\n' "$REV" > "$OUT/revision"
git log -1 --format='%H %s' "$REV"
git grep -nE 'rpc (ReadVersion|BatchReadVersion|RenameData|WriteAll|ReadAt|WriteStream)|rpc .*stream' "$REV" -- crates/protos/src/node.proto
git grep -nE 'unimplemented_rpc\("(read_at|write_stream)"\)|handle_rename_data_batch' "$REV" -- rustfs/src/storage/rpc/node_service.rs
git grep -nE 'ReadStreamMode|GET_MODE|start_rename_data_batch|open_write_with_retry|open_file_range' "$REV" -- crates/ecstore/src/cluster/rpc/remote_disk.rs crates/ecstore/src/set_disk/core/metadata_read.rs
git grep -nE 'build_internode_data_transport_result|TcpHttpInternodeDataTransport|NixlInternodeDataTransport' "$REV" -- crates/ecstore/src/cluster/rpc/internode_data_transport.rs
```

读协议时区分请求和响应两侧的 `stream`。继续沿生产调用点、鉴权注册、处理器、失败分支和测试追到磁盘。仅生成客户端桩不能证明运行时支持。若接口更名或移动，先更新证据，不用空搜索结果判定功能消失。

### 2. 构建和布置隔离环境

在独立 Linux 构建机上使用以下命令。若已在目标提交的干净工作树中，可跳过新建工作树的一行并将 `SRC` 指向该工作树。后续分阶段的 Cargo 命令均在 `SRC` 根目录运行。

```bash
SRC="$OUT/source"
git worktree add --detach "$SRC" "$REV"
cd "$SRC"
export RUSTUP_TOOLCHAIN=stable
export NO_PROXY="localhost,127.0.0.1,::1${NO_PROXY:+,$NO_PROXY}"
export no_proxy="$NO_PROXY"
rustc -Vv > "$OUT/rustc.txt"
cargo build --locked --release --bin rustfs
BIN="$SRC/target/release/rustfs"
sha256sum "$BIN" Cargo.lock > "$OUT/build.sha256"
```

从其他平台为 Linux x86_64 交叉构建时，先用 `cargo +stable portable doctor --target x86_64-unknown-linux-gnu --project` 检查目标，再使用 `cargo +stable portable build --target x86_64-unknown-linux-gnu --release --locked --audit --bin rustfs`。相应产物在目标三元组下的 release 目录。记录实际目标 ABI、构建参数和摘要。控制机只负责分发，目标节点启动后回读运行进程的可执行文件摘要。对照组切配置时保持同一产物；比较两版实现时分别记录两个提交及构建目录，固定运行参数。

1. 先验证单进程和回环环境能输出正确正文，再在独立负载机与四台存储机上验收。每台存储机使用四块独立空白测试盘。确认设备标识、挂载点、存储介质、CPU 和网络限制，记录实际集合布局和读写仲裁。租用机器时先核定费用、时限和回收余量。
2. 仅使用隔离网络与一次性测试身份。证书 SAN 必须匹配节点名。每台节点配置 `RUSTFS_TLS_PATH`、`RUSTFS_EXTRA_CA_CERT` 和相同测试凭据，负载机信任测试 CA。各节点同序使用同一个卷表达式，例如 `rustfs server 'https://node{1...4}:9000/data{1...4}/store'`。启动前检查所有目标目录专属于本次测试。禁止覆盖已有服务或重排现有池。
3. 固定持久化、压缩、加密、版本、HTTP/2 窗口、通道隔离、采样率和缓存热度。每个阶段保存进程 ID、配置白名单及证书代际。不要导出整个环境、密钥或签名下载链接。重启后逐节点检查 `/health/ready`，从一台 PUT 随机对象，再从四台 GET 并逐字节比较完整内容及 Range。
4. 性能和故障使用独立目录。更换卷集合前先正常停完所有测试进程，确认旧监听器已退出。遇到拓扑漂移先核查存活进程、卷次序和磁盘身份。保持已建立的条带宽度及 STANDARD、RRS 校验数不变，禁止通过重写格式或降低仲裁恢复测试。
5. 启用 OTLP 指标，设置 `RUSTFS_OBS_ENDPOINT`、`RUSTFS_OBS_METRICS_EXPORT_ENABLED=true` 和 `RUSTFS_OBS_METER_INTERVAL=5`。要分析提交，额外启用 `RUSTFS_OBS_PUT_STAGE_METRICS_ENABLED=true`。本地阶段摘要可用 `RUSTFS_OBS_GET_STAGE_LOCAL_SUMMARY_ENABLED=true` 和每节点独立的 `RUSTFS_OBS_GET_STAGE_LOCAL_SUMMARY_FILE`。区分文件中的累计计数与单个采样周期的阶段行。按[测量身份和维护活动规则](internode-grpc-benchmark-runbook.md#measurement-identity-and-maintenance-observations)采集原生数据，避免把旧进程的累积值当成本轮增量。

## P0 ReadVersionStream

### 1. 从调用链确认命中条件

| 检查点 | 代码和判据 |
|---|---|
| 小对象 PUT | [对象实现](../../crates/ecstore/src/set_disk/ops/object.rs) 的 `should_inline_put`、`direct_inline_commit`、`pfi.data` 和 `rename_data_owned_with_fence`。内联时分片随每盘 FileInfo 提交，可能没有单独的文件 PUT。按 [Config::should_inline](../../crates/ecstore/src/config/storageclass.rs) 的分片预算和历史版本条件确认，勿按 S3 对象大小硬分组 |
| GET 元数据 | [read.rs](../../crates/ecstore/src/set_disk/read.rs) 识别 `GetObjectReader`、非内部桶和服务就绪状态。[read_version_via_coalescer](../../crates/ecstore/src/set_disk/core/metadata_read.rs) 要求远程盘、读取数据、非 healing 且未走合并。缓存或已准备的快照可能绕过本次 RPC |
| 远程请求 | [RemoteDisk::read_version](../../crates/ecstore/src/cluster/rpc/remote_disk.rs) 排除后台调用，沿用 `execute_read_with_retry`、FileInfo 解码和校验。[PeerReads::read](../../crates/ecstore/src/cluster/rpc/read_version_stream.rs) 在同一 peer 上复用会话，以非零递增 ID 关联乱序响应 |
| 服务端 | [HTTP 路由](../../rustfs/src/server/http.rs) 在启用流的 TLS 连接注册独立服务，保留 `check_auth` 和普通 NodeService。[流处理器](../../rustfs/src/storage/rpc/node_service/read_version_stream.rs) 逐帧验证后并发调用 `handle_read_version`。ID 零用于握手，收到 Ready 前不派发磁盘操作 |
| 返回与修复 | `MetadataReadResult::has_repair_evidence`、`BitrotReaderSetup::apply_reader_result`、`select_fileinfo_for_read` 和 `take_verified_inline_body` 分别负责观察、打开、选版和内联正文。保留失败槽位。背压和取消不能独自触发修复，真实缺失、损坏和被选版排除的过期副本必须独立处理 |

### 2. 在变更前验证既有契约

仅在实施或验收时运行。回环测试需要允许绑定本机端口。每条命令都应报告实际测试数，并逐项核对目标名称，防止组合筛选中某个分支零命中。

```bash
cargo nextest run --locked -p rustfs-protos --lib --no-tests fail -E 'test(read_version_stream_mode_respects_batching)'
cargo nextest run --locked -p rustfs-ecstore --lib --no-tests fail -E 'test(read_version_stream) | test(busy_metadata_slots) | test(cancelled_quorum_tail) | test(stale_metadata_after_overwrite) | test(bitrot_reader_setup_requires_an_open_error) | test(execute_read_with_retry)'
cargo nextest run --locked -p rustfs --lib --no-tests fail -E 'test(read_version_stream) | test(node_rpc_routes) | test(exempt_paths_cover_probes_internode)'
```

重点观察一条流内多个 GET 乱序完成、部分取消、对端停止接收、握手超时、异常 ID 和 TLS 退役。依据[协议上限](../../crates/protos/src/lib.rs)和 [PeerReads](../../crates/ecstore/src/cluster/rpc/read_version_stream.rs) 构造边界测试。当前请求和响应上限分别为 16 KiB 与 256 KiB，还受节点消息上限约束。按编码后帧长度测试边界内、恰好到界和越界。对象大小不能直接与帧上限比较。

单对端在途窗口为 32，全进程响应许可为 256，另有等待准入上限。按最大响应估算，在途窗口每个对端为 8 MiB，全进程许可对应 64 MiB。排队、解码、磁盘缓冲和会话切换另计，因此仍须测 RSS。Auto 与 On 的准入等待上限分别为 2 ms 和 100 ms，同时受剩余驱动器期限约束。压满单个对端，再发往健康对端，验证排队不会让整个节点失去进展。

### 3. 逐个切换实验组

在各节点**启动服务的同一进程环境**调用以下函数。受 systemd 管理时把结果写入本次临时服务的环境文件，清掉旧覆盖项，重启并回读。配置在进程内缓存，改负载机的环境变量不会改变服务端。

```bash
select_read_mode() {
  unset RUSTFS_GET_READ_VERSION_STREAM RUSTFS_GET_METADATA_READ_VERSION_COALESCE
  unset RUSTFS_METADATA_BATCH_READ RUSTFS_BATCH_METADATA_RPC
  case "$1" in
    unary)  ;;
    batch)  export RUSTFS_GET_METADATA_READ_VERSION_COALESCE=auto ;;
    stream) export RUSTFS_GET_READ_VERSION_STREAM=on ;;
    auto)   export RUSTFS_GET_READ_VERSION_STREAM=auto ;;
    *) return 2 ;;
  esac
}
```

| 模式 | 正向检查 | 反向检查 |
|---|---|---|
| unary | 前台元数据未命中时 `grpc_read_version` 增长 | 测量窗口内无 GET 双向流派发 |
| batch | `attempted_batch` 与 `grpc_batch_read_version` 均增长 | 区分准备、批量删除产生的 RPC；单设旧批量配置不构成 GET 合并 |
| stream | `opened`、`request`、`response` 按会话和请求增长，已建立会话可以没有新增 opened | 缺少 TLS 或不支持服务时，符合资格的读取不能静默转 Unary。流为 `on` 时，GET 合并设为 `auto` 或 `on` 都必须拒绝启动 |
| auto | 支持的节点走流，禁用或旧 peer 能安全回退 | 验证有独立原因计数；签名失败、错误版本、畸形响应不能用回退掩盖。与 GET 合并同启时合并优先 |

### 4. 建立可复算的 GET、PUT 对照

先做两次相同配置的短基线并标注漂移，随后分别运行 Unary → Batch → Batch → Unary 和 Unary → Stream → Stream → Unary。若两者都有收益，再以 Batch 为基线直接比较 Stream。Auto 专测兼容与压力。每轮只改一项，确认部署文件、实际二进制和 PID。分开做纯 GET、纯 PUT、混合读写。PUT 是 P0 的回归控制组，不应计为双向写入。

下面仅生成排程，使用本地已有的无操作程序代替二进制，不连接服务器。需要在仓库根目录执行；`OUT` 未设时自动创建独立目录。每次运行使用新目录。

```bash
set -euo pipefail
OUT=${OUT:-$(mktemp -d)}
PLAN=$(mktemp -d "$OUT/schedule.XXXXXXXX")
for op in get put mixed; do
  scripts/run_hotpath_warp_abba.sh --dry-run \
    --baseline-bin /usr/bin/true --candidate-bin /usr/bin/true \
    --baseline-revision unary --candidate-revision stream \
    --endpoint https://test.invalid:9000 --deploy-hook 'exit 1' \
    --workload "$op-32kib|$op|32KiB" --drive-sync 'sync-on|true' \
    --rounds 3 --duration 45s --cooldown 20 --concurrency 64 \
    --warn-pct 3 --fail-pct 5 --out-dir "$PLAN/$op"
  cat "$PLAN/$op/abba_schedule.csv"
done
```

正式运行使用[部署钩子约定](hotpath-warp-ab-runbook.md#deploy-hook-contract-external--cluster-mode)和[受管集群参数](hotpath-warp-ab-runbook.md#managed-cluster-acceptance)。只有核实集群独占、完成以下替换并重新检查排程后才去掉 `--dry-run`。

1. 两个 `--*-bin` 指向核实过的产物，同一构建的两个 `--*-revision` 都填真实提交号。用带 `https://` 的真实测试入口和 `--health-path /health/ready`，确认 curl、Warp 和校验客户端都信任测试 CA。按实际区域设置 `--region`。脚本有独立的 `--access-key` 和 `--secret-key` 参数，不读取下文的 Warp 身份变量。仅在独占负载机使用短期测试身份，避免命令跟踪和日志泄露。
2. 部署钩子把 `HOTPATH_ABBA_PHASE=baseline` 映射为 `unary`，把 `candidate` 映射为本次的 `batch` 或 `stream`，在每台节点调用 `select_read_mode`。用 `HOTPATH_ABBA_LEG` 区分 A1、B1、B2、A2。每组创建独立空桶，核验运行进程后才写入 `HOTPATH_ABBA_DEPLOY_EVIDENCE_FILE` 所要求的字段。
3. 配置集群锁、恢复钩子、每节点独立 SSH 遥测映射和 `--require-node-telemetry`。PUT 加 `--after-probe`。每次使用新输出目录，核对恢复状态。保留每组 `median_summary.csv`、`baseline_compare.csv`（有对照时）、`candidate_gate.md` 和 `baseline_drift_gate.md`。脚本按 A1 比较各组，下文的双基线复算属于额外分析，不能覆盖脚本失败。

对固定热集，另做以下纯 GET 诊断。先在独立桶完成一次预写并验证对象数、实际长度和内容，等写入收尾及维护活动稳定后再截取基线。通用脚本的 GET 和 mixed 会根据并发准备对象，不等同于固定热集。以下函数供已配置一次性身份、信任测试 CA 且能访问该桶的独立负载机使用。每次传入一个新的输出前缀。不要指向生产桶。

```bash
run_read_window() {
  : "${WARP_HOST:?set verified test host:port list}"
  : "${WARP_ACCESS_KEY:?set lab access key}" "${WARP_SECRET_KEY:?set lab secret}"
  : "${TEST_BUCKET:?set preloaded disposable bucket}" "${OUT:?set output directory}"
  WARP_HOST="$WARP_HOST" WARP_ACCESS_KEY="$WARP_ACCESS_KEY" WARP_SECRET_KEY="$WARP_SECRET_KEY" \
    warp get --tls --list-existing --objects 0 --noclear --bucket "$TEST_BUCKET" \
      --concurrent "$1" --duration 45s --analyze.v --no-color \
      --benchdata "$OUT/$2" > "$OUT/$2.log" 2>&1
}
```

例如先为 4 KiB 固定对象集执行 `run_read_window 64 a1-r1`，更换输出前缀重复，再独立执行并发 128 的序列。32 KiB、128 KiB、1 MiB 各用一个独立数据集，确认工作集大小和缓存命中。把最易触发维护的高压场景排到最后，发现非预期修复先调查再开下一组。完整大小、并发和兼容组合沿用[双向 GET 实验矩阵](internode-grpc-benchmark-runbook.md#bidirectional-get-experiment)。

### 5. 分离正确性检查与计时窗口

用独立的空白校验桶，避免在固定大小数据集中混入探针对象。下例在独立负载机执行，需要 AWS CLI、测试 CA 和四个已核准的测试节点。`LAB_HOSTS` 为以空格分隔的四个 `host:port`，仅填本次隔离集群的 DNS 名及端口。先核对解析结果及证书，禁止使用真实云账户密钥。使用独立 Bash 会话并关闭命令跟踪。该脚本写入一个随机键，保留现场供故障后复查。

```bash
set -euo pipefail
umask 077
: "${PROBE_BUCKET:?dedicated test bucket}" "${OUT:?private output directory}"
: "${AWS_CA_BUNDLE:?path to lab CA bundle}" "${LAB_HOSTS:?four test endpoints}"
read -r -a nodes <<< "$LAB_HOSTS"
[[ ${#nodes[@]} -eq 4 ]]
export AWS_CA_BUNDLE AWS_DEFAULT_REGION="${LAB_REGION:-us-east-1}" AWS_EC2_METADATA_DISABLED=true
export AWS_ACCESS_KEY_ID="${WARP_ACCESS_KEY:?lab key}" AWS_SECRET_ACCESS_KEY="${WARP_SECRET_KEY:?lab secret}"
unset AWS_SESSION_TOKEN AWS_PROFILE
probe=$(mktemp -d "$OUT/probe.XXXXXXXX")
key="rpc-check/${probe##*/}"
for n in "${nodes[@]}"; do
  [[ "$n" =~ ^[a-zA-Z0-9.-]+:[0-9]+$ ]]
  curl --fail --silent --show-error --noproxy '*' --cacert "$AWS_CA_BUNDLE" "https://$n/health/ready"
  export NO_PROXY="${NO_PROXY:+$NO_PROXY,}${n%:*}"
done
export no_proxy="$NO_PROXY"
dd if=/dev/urandom of="$probe/body" bs=1024 count=32
dd if="$probe/body" of="$probe/expected" bs=1 skip=10 count=90
aws --endpoint-url "https://${nodes[0]}" s3api put-object --bucket "$PROBE_BUCKET" \
  --key "$key" --body "$probe/body" --if-none-match '*' > "$probe/put.json"
verify_probe() {
  local n
  for n in "${nodes[@]}"; do
    aws --endpoint-url "https://$n" s3api get-object --bucket "$PROBE_BUCKET" \
      --key "$key" "$probe/full" > "$probe/get.json"
    cmp "$probe/body" "$probe/full"
    aws --endpoint-url "https://$n" s3api get-object --bucket "$PROBE_BUCKET" \
      --key "$key" --range bytes=10-99 "$probe/range" > "$probe/range.json"
    cmp "$probe/expected" "$probe/range"
  done
}
verify_probe
```

区域不同于默认值时先设置 `LAB_REGION`，确认 AWS CLI 支持条件 PUT。另测版本桶的指定版本和最新版本、加密、空对象、末尾区间、越界区间以及删除标记。分别断言状态码、版本、长度、Content-Range 和正文。多段对象与加密对象用已知原文或明确选择的校验和验证。故障恢复后对已确认写入的清单重跑校验，不能只检查进程就绪或 ETag。

| 窗口 | 操作与隔离 | 需要解释的结果 |
|---|---|---|
| 热集和随机 GET | 各尺寸固定相同对象数、键分布、缓存策略和预热量。随机组工作集应足够大，记录实际元数据未命中数 | 成功 GET 对应的远端读次数、每盘返回字节、内联命中、首字节及总延迟。全缓存命中无法证明 RPC 收益 |
| 纯 PUT | 相同并发分别写新键、覆盖已存在键，条件写单独测。锁定 Rename 批量开关、数据同步和持久化语义 | 分解编码、分片写入、锁等待、元数据探测、Rename 首个及达仲裁时间、尾部和清理。条件检查读不能算前台 GET 双向流受益 |
| 混合与控制流量 | 固定对象池、读写比例和到达速率，记录实际成功比例。另用固定到达率的锁或控制请求观测饥饿 | 分操作统计成功率、吞吐和延迟，验证并发覆盖后可见版本与成功写入一致。混合总量不能代替 PUT 对照 |

每个单元从三轮、每轮 45 秒开始，预热、预写、健康检查、重启和清理排除在有效窗口外。每轮均须有足够的成功样本、遥测点和完整时间区间。若不足，加长所有对照窗口。按节点、进程代际、标签分别算累计计数增量再相加。用实际有效时长算成功 ops/s，用所有服务进程 CPU 秒增量之和除以成功操作数。分位数用原始延迟分布计算，汇总各轮 p99 时明确标为轮次中位数，不平均节点 p99。缺测、计数器重置或分母为零均标为无效。

1. 每个 leg 取各轮同一指标的中位数。先算 `100 × (A2 / A1 − 1)`。仅出现漂移时继续按原配置跑完所有计划窗口，保留每轮数据和失败标记。吞吐漂移绝对值超过 5% 时不做收益归因。尾延迟、CPU 等指标若基线本身不稳定，单独标为未能判定。完整序列结束后分析成因，再调整变量并另起一组复验。数据完整性失败、资源失去隔离或预算耗尽仍须停测。禁止用更快的一侧替代另一侧。
2. 用 `A = (A1 + A2) / 2`、`B = (B1 + B2) / 2`，报告 `100 × (B / A − 1)`。吞吐正值表示提升，延迟和 CPU 正值表示回退。保留四组原值、绝对差、失败数与每轮离散程度。Batch 与 Stream 分别相对同一设计的基线计算，再直接互比。
3. 按[双向 GET 推广标准](internode-grpc-benchmark-runbook.md#bidirectional-get-experiment)判定。目标为高并发 32 KiB GET 吞吐提升至少 10%，每次成功请求 CPU 降低 5%。GET p99、低并发延迟、PUT 或大对象吞吐回退超过 3% 即停止推广。完整性错误、新增错误、控制面饥饿、资源持续增长均阻断推广。仅凭历史分支数据或单一尺寸不改变默认值。

### 6. 专验背压、读修复和兼容性

先在健康盘上对 4 KiB 固定热集分别施加 64 和 128 并发，比较 Unary、Stream 和 Auto。窗口内禁止额外写入或切换数据集。以[窗口检查器](internode-grpc-benchmark-runbook.md#measurement-identity-and-maintenance-observations)判定维护活动，另核对读修复来源。检查器通过只能说明采样点符合其规则。

| 证据 | 如何判读 |
|---|---|
| `rustfs_read_version_stream_total` 按事件分组、`rustfs_read_version_stream_queue_seconds`、`rustfs_read_version_stream_queue_depth` 和 `rustfs_read_version_stream_inflight` | 同时看 `node_wait`、`queue_wait`、`queue_admitted`、`busy`、`cancelled`、`late`、`protocol_error`。达到仲裁后取消会产生迟到响应，确认资源释放且不会串给其他请求 |
| `rustfs_read_version_stream_rejected_total` 和 `rustfs_read_version_stream_fallback_total` | 按原因分开统计强制模式拒绝及自动模式回退，核对 Unary 增量。取消、重试、窗口边界存在时不能简单要求请求数等于响应数 |
| `rustfs_heal_admission_total` 的 `source="read_repair"` 和 `result="accepted"`、`rustfs_heal_task_start_total`、`rustfs_heal_mrf_queue_depth`、`rustfs_memory_allocator_reclaim_heal_activity_current` 与 `rustfs_memory_allocator_reclaim_scanner_activity_current` | 健康集上只发生排队、超时或取消时不应引入读修复。若计数增加，按任务来源和键追查。瞬时队列为零不能证明没有发生修复 |

在隔离测试中一次只施加一个故障。伪造帧、定点丢回复和磁盘损坏通过测试夹具或受控故障点实现。禁止在真实数据目录直接改动分片。先证明故障点命中，再确认预期返回、磁盘状态和恢复，最后移除故障并重跑正常组。

| 注入步骤 | 必须观察到的行为 |
|---|---|
| 新客户端分别连接旧节点、显式禁用节点或无合格 TLS 的节点，再换回正常节点 | Ready 之前无业务派发。Auto 在允许的边界回退，On 暴露拒绝。旧客户端仍能走 Unary。畸形握手、坏签名与篡改内容均不得降级绕过鉴权 |
| 让一台对端暂不消费、队列饱和，取消一个排队请求和一个已发送请求，再恢复消费 | 其余请求可推进，原截止时间有效，等待者、字节和槽位有上界。取消不计缺盘，恢复后资源回落 |
| 乱序返回，分别注入重复或未知 ID、超大响应、半途 EOF 和静默超时 | 合法乱序正确关联。非法关联终止受影响的会话并释放等待者。Auto 仅在协议明确许可的超限拒绝下改走新的单次读取。无错误成功或无限重试 |
| 在握手、请求已发送、响应已到但尾状态未到时分别轮换 TLS 证书，再执行优雅停机 | 观察旧连接 GOAWAY、旧代停止接单和新代重新建连。确认已到达的有效响应优先处理，`TRAILER_GRACE` 有界，只有确定的退役状态按繁忙处理。保留其他真实错误 |
| 单节点退出，继续从存活节点读写，再重启原节点，等待收敛 | 按原仲裁返回成功或明确失败。检查已确认写入、版本和正文，重启后连接与资源恢复。缺少仲裁不得报告对象不存在 |
| 对单个测试对象分别制造缺失分片、校验损坏和覆盖后过期副本，保留足够健康副本 | 对照 Unary 的真实损坏证据与选版结果。检查符合条件的任务确实入队、执行、修复后副本可独立校验。仅观察到前台 GET 成功不算恢复 |

### 7. 回退

停止施压，保存证据。各节点清除双向流及 GET 合并实验项，恢复原始配置并按既有仲裁约束重启。验证新进程的 Unary 计数、正文、版本、队列和维护活动。探针与异常窗口只用于正确性判定，故障前后的样本不得拼成一组性能对照。

## P1 RenameData

### 1. 先复现当前批量提交

在[协议定义](../../crates/protos/src/node.proto)中，`RenameDataBatch(RenameDataBatchRequest) returns (stream RenameDataBatchResult)` 只有响应侧是流。每次调用共用一组源和目标，服务端可逐盘乱序返回。`RUSTFS_EXPERIMENTAL_RENAME_STREAM_BATCH` 在当前客户端和服务端默认均为 `true`。它没有为多个独立 PUT 复用一条请求流。如需测试跨批次复用，保留现有批量开关，另设 `RUSTFS_EXPERIMENTAL_RENAME_DATA_STREAM=true`。

1. 沿[提交协调器](../../crates/ecstore/src/set_disk/core/io_primitives.rs)检查 `prepare_rename_slot`、`ordinary_rename_batch_eligible` 和 `plan_rename_fanout`。准备普通、同一对端含至少两个合格远端槽位的 PUT，另加单槽、本地和受保护操作作对照。确认实际扇出，不能按整机盘数推算批量宽度。
2. 跟踪[远端发送和逐项接收](../../crates/ecstore/src/cluster/rpc/remote_disk.rs)的 `start_rename_data_batch` 与 `RemoteRenameBatchStream::next_outcome`。对照[服务端](../../rustfs/src/storage/rpc/node_service/disk.rs)的 `handle_rename_data_batch`，核对 `canonical_rename_data_batch_request_body`、正文摘要、磁盘身份和准入。现有服务端一次接受 1 至 16 项，`item_index` 在批内唯一且小于 16，索引不等于全局操作标识。
3. 在相同构建中固定 P0 模式，所有节点分别显式设置 `RUSTFS_EXPERIMENTAL_RENAME_STREAM_BATCH=false` 和 `true` 并重启，按 P0 的 ABBA 方法对比普通单盘 RPC 扇出与一次请求的服务端流。以 32 KiB、128 KiB 的新键和覆盖 PUT 为主，复核 4 KiB 高压和大文件。混合版本、部分禁用留给兼容组。
4. 采集[本地摘要](../../rustfs/src/startup_observability.rs)中每个节点的 `rename_diag_version`、`rename_rpc`、`rename_batchable_width`、`rename_batch_execution`、`rename_admission`、`rename_quarantine` 和 `rename_batch_timing_*`。按[指标定义](../../crates/io-metrics/src/lib.rs)核对计划、实际发送、完成、回退、未派发、可能已发布及终态缺失的项目数。观察首项与尾项之间的跨度，分离客户端等待和服务端执行。计数和总纳秒可做差，进程最大值不能相减得到窗口 p99。

```bash
: "${RUSTFS_OBS_GET_STAGE_LOCAL_SUMMARY_FILE:?set per-node summary file}"
awk -F '\t' '
  /rename_diag_version=/ {
    for (i=1; i<=NF; ++i)
      if ($i ~ /^(timestamp_ms|rename_[a-z_]+)=/) printf "%s\t", $i
    print ""
  }' "$RUSTFS_OBS_GET_STAGE_LOCAL_SUMMARY_FILE"
```

若主要成本是磁盘同步、等待锁、准入或少量尾盘，先按[同步 Rename 慢槽定位](internode-grpc-benchmark-runbook.md#slow-synchronous-rename-slots)查证。只有批量路径已命中且跨调用的派发、序列化、调度开销仍有可测改善空间时，再进入原型开发。不能把已有服务端流相对单盘 RPC 的收益算给 P1。

### 2. 锁定当前回归基线

```bash
cargo nextest run --locked -p rustfs --lib --no-tests fail -E 'test(rename_data_batch_requires_explicit_enable_and_body_digest)'
cargo nextest run --locked -p rustfs-ecstore --lib --no-tests fail -E 'test(rename_batch_real_tonic_stream_decodes_out_of_order_items_and_releases_permits) | test(rename_batch_real_partial_eof_quarantines_only_missing_items) | test(rename_fanout_falls_back_once_per_slot_when_old_peer_rejects_batch) | test(rename_fanout_plan_batches_only_multi_slot_ordinary_peers) | test(rename_dispatch_budget_releases_waiting_batch_admission_without_dispatch) | test(rename_batch_stream_post_quorum_deadline_quarantines_missing_items)'
cargo nextest run --locked -p rustfs-ecstore --lib --no-tests fail -E 'test(rename_data_strict_quorum_failure_rolls_back_fresh_object_after_reopen) | test(rename_data_strict_quorum_failure_restores_overwrite_after_reopen) | test(rename_rollback_incomplete_receipt_waits_for_undo_barrier) | test(rename_data_early_ack_returns_after_write_quorum_and_drains_tail_success)'
```

这些用例保护现有单次 RPC 和提交语义。新方法必须另建跨请求、跨会话及部分提交测试。检查 `RenameDispatchState` 和逐盘 `completion` 两个维度。派发状态描述副作用可能性，只有独立校验的完成结果才能参与成功仲裁。

| 可证明的事实 | 调度与恢复要求 |
|---|---|
| `RenameBatchStartError::UnsupportedBeforeStream` | 现有批量入口在建立结果流前明确不支持，才按原预算逐槽回退一次。新协议必须把能力协商放在任何写入帧之前 |
| `NotDispatched` | 尚无可交付写入。保留准入或超时错误，释放预留资源，不因尚未发出而无限续期或自动重试 |
| `RejectedBeforePublication` | 保留可证明发生在发布前的类型化拒绝，包括适用的围栏失败。禁止用降级绕过鉴权或写入条件 |
| 已有合法完成结果 | 同一槽位只结算一次，保留真实错误。其他槽位失联不能抹掉已有成功，也不能把一次对端成功折算为多盘成功 |
| `MayHavePublished` 且缺少可信结果 | 隔离缺失槽位，沿现有不确定提交、回滚和恢复路径处理。超时、断流、取消或重连均不能证明未写入，禁止重放和盲删 |

### 3. 双向流复测和协议维护

保持 TLS、批量提交、写仲裁、同步策略、数据集、GET 开关与观测采样率不变。A 组关闭 `RUSTFS_EXPERIMENTAL_RENAME_DATA_STREAM`，B 组开启，每组重启所有进程并核实实际版本。先做重复基线，再按 A1/B1/B2/A2 测量相同大小、并发和持续时间的纯 PUT。额外执行超出窗口的并发测试，以及仅一个旧节点的混部测试。只在派发前明确不支持时回到旧协议。关闭新开关并重启即可停止新建双向会话，不能重新提交已发出的操作。

用 [RPC 计时口径](internode-grpc-benchmark-runbook.md#slow-synchronous-rename-slots) 确认实际请求走向。按相同窗口比较每批次提交、首项和尾项三段总和，同时报告仲裁等待及 S3 吞吐、p99、每次成功请求的 CPU。请求成功之外还须检查未派发、不确定提交、缺失终态和隔离计数。内存盘试验只用于分离传输和调度开销，持久化验收仍需独立物理盘。

1. **先写契约和失败测试。** 在独立工作树维护版本化、默认禁用的双向方法。保持 Unary、Batch、旧方法号和老客户端兼容。明确握手、请求、逐槽完成和终态，绑定双方身份、会话代际、操作 ID、批内索引和截止时间。先验证旧节点只在写入前拒绝，再允许发送。修改 proto 后在仓库根目录运行 `cargo run --locked -p rustfs-protos --features codegen --bin gproto`，审查生成差异与鉴权路由。
2. **复用写入安全边界。** 服务端先验证整批、权限、防重放和逐操作规范正文，覆盖源、目标、磁盘、FileInfo、索引、会话与期限。流建立时的认证不能代替每次写入证明。客户端和接收端均排除 multipart、需要绑定对象代际的操作、删除标记、扫描租约、配额围栏和原生池元数据 CAS。保留各自专用方法及锁。
3. **先限流再交付。** 每个对端限制排队操作、槽位、总字节和在途请求，沿用节点和磁盘准入。排队使用原始剩余预算。从任何可能独立投递的队列接手请求之前就登记所有者和发布风险。未发出可撤销，已交付的等待者退出后仍须有人处理尾部结果。读写独立推进，避免满队列阻塞接收。
4. **保持原仲裁入口。** 只把验证后的逐盘结果交回既有协调器。保留指定写仲裁、持久化、旧数据目录判定、回滚回执、尾部交接和修复。不得把收到帧、传输成功、对端 ACK 或 EOF 当作落盘完成。禁止跨对象合并成功数。仅在既有规则允许时提前返回。
5. **增加可区分的观测。** 分开计量协商、排队、派发、首项、达到仲裁、最后一项、未决槽位、隔离时间、预派发回退和恢复结果。禁止把对象键、访问凭据或逐请求 ID 用作指标标签。每个新 RPC 都要有真实网络回环、恶意输入和旧版本对端覆盖，新解码边界补充属性测试。

排队诊断使用 `set_disk_rename_stream_` 前缀。客户端成功交接的批次才记录发送阶段计时。`credit_wait` 包含先获取对端批次窗口的 `peer_wait` 和随后获取进程配额的 `process_wait`。取得两项配额并分配序号后，`sign` 记录批次摘要、随机数和两份签名的耗时。`order_wait` 从签名完成计至获得发送顺序，`order_held` 记录独占交接、登记未决结果及通知下一位发送者的耗时。这些阶段都在 `submit` 内，不能重复相加。`send_queue` 记录交给发送队列到 Tonic 取帧编码的等待，不能用来单独推断 HTTP/2 窗口耗尽。服务端 `dispatch_queue` 记录启动磁盘任务前的调度等待，`first_ready` 记录首盘完成到响应流取走首项的耗时。客户端与服务端区间有重叠，不跨节点相加。分别验证签名、锁范围、取帧策略和窗口时，保持热会话、并发度、批次编码大小和采样率一致，每次只改变一项。正常运行保留每个会话 32 批的窗口。按批次和原始盘位核查缺失结果、回退及隔离计数，不能只看成功的 S3 请求。

### 4. 故障验收和退出条件

| 在测试夹具设置的切点 | 必须核对的证据 |
|---|---|
| 能力未知、握手前拒绝、排队到期、首个写帧前取消 | 零落盘。只有明确不支持且未发送时按契约回退，核对调用次数及剩余预算 |
| 两个 PUT 交错乱序，复用旧会话 ID，伪造来源、索引、重复结果或篡改最后一项 | 无跨请求串写、跨盘计票或重复记票。整批预检失败时零派发，受保护操作不能通过普通方法 |
| 服务端落盘后丢结果、部分 EOF、TLS 轮换、流重置、接收端停止读取 | 通过故障点计数确认写已执行，缺失结果保持不确定，已完成项不丢。恢复和重连不重复写，其他对端仍可推进 |
| 刚低于仲裁、刚达仲裁及有尾盘未完成时分别中断或重启 | 对照现有路径检查前台返回、持久化成功数和尾部所有者。严格仲裁失败重开后新键不被误发布，覆盖写保留原内容。恢复不得删除并发写入的新版本 |
| 两客户端条件写同键，插入超时、关机和恢复 | 检查前置条件、锁、版本列表、校验和与实际副作用次数。对响应丢失的请求单独核对最终可见状态，不强行归为未成功 |

最终对照以现有 Batch 开启为 A，只改变候选协议为 B。先通过全部正确性、恢复和混部用例，再按 P0 窗口规则评估 PUT 吞吐、p99、CPU、内存及并行 GET。实验前声明最小有意义收益和允许回退，未达标保留现状。回退时停止新会话和新写入派发，保留原协调器直至尾部结算或可靠移交，恢复原 Batch 配置并核查所有未决槽位。关闭开关本身无法解决已发出的不确定提交。

## P2 HTTP

### 1. 先证明有文件字节经过远端

1. 查[配置](../../crates/config/src/constants/internode.rs)和[后端工厂](../../crates/ecstore/src/cluster/rpc/internode_data_transport.rs)的 `build_internode_data_transport_result`。`RUSTFS_INTERNODE_DATA_TRANSPORT` 默认 `tcp-http`，兼容值 `tcp` 选择相同实现。`nixl` 是另一个需要相应环境与对端支持的后端。当前没有可选的 gRPC 文件后端。
2. 沿 `RemoteDisk::read_file_stream`、`create_file`、`open_write_with_retry` 检查 `TcpHttpInternodeDataTransport` 的 `open_read`、`open_read_chunks` 和 `open_write`，对照[HTTP 服务端](../../rustfs/src/storage/rpc/http_service.rs)的 GET、PUT、数据帧与终态验证。记录实际远端字节、分片范围、重试发生在哪一步。区分普通 `WriteAll` 单次 RPC、元数据内联、S3 客户端流和节点间文件传输。
3. 对照[节点服务](../../rustfs/src/storage/rpc/node_service.rs)中的 `write_stream` 与 `read_at`。虽然 proto 的请求和应答均有 `stream`，当前处理器返回 `UNIMPLEMENTED`。以下前两个用例断言的正是这个状态。回环客户端建立失败可能直接返回，验收时还要核实监听和 RPC 请求实际生效。

```bash
cargo nextest run --locked -p rustfs --lib --no-tests fail -E 'test(test_write_stream_unimplemented) | test(test_read_at_unimplemented)'
cargo nextest run --locked -p rustfs --lib --no-tests fail -E 'test(put_file_auth_body_rejects_tampered_data) | test(put_file_auth_append_body_rejects_missing_trailer) | test(read_file_and_walk_dir_responses_emit_verified_framed_auth_streams) | test(peer_transport_bounded_read_reports_truncation_without_a_background_permit)'
cargo nextest run --locked -p rustfs-ecstore --lib --no-tests fail -E 'test(test_remote_disk_read_file_stream_uses_configured_data_transport) | test(test_remote_disk_create_file_retries_once_on_retryable_open_write_error) | test(test_remote_disk_read_file_stream_does_not_retry_non_retryable_open_read_error) | test(http_data_plane_open_write_and_read_advance_peer_health_progress)'
```

### 2. 用 HTTP 对照定位瓶颈

在所有节点明确设置 `RUSTFS_INTERNODE_DATA_TRANSPORT=tcp-http` 并重启。锁定已选的 GET 和 Rename 配置。先用内联小对象验证负对照，再生成不可压缩的大对象并确认外部路径有实际传输。下面在 P0 校验会话中为每种长度新建独立随机键，保留最后一个对象作为后续断点校验样本。使用支持 `--if-none-match` 的 AWS CLI 和一次性测试桶。

```bash
for mib in 4 16; do
  probe=$(mktemp -d "$OUT/external-${mib}MiB.XXXXXXXX")
  key="rpc-check/${probe##*/}"
  dd if=/dev/urandom of="$probe/body" bs=1048576 count="$mib"
  dd if="$probe/body" of="$probe/expected" bs=1 skip=10 count=90
  aws --endpoint-url "https://${nodes[0]}" s3api put-object --bucket "$PROBE_BUCKET" \
    --key "$key" --body "$probe/body" --if-none-match '*' > "$probe/put.json"
  verify_probe
  for n in "${nodes[@]}"; do
    aws --endpoint-url "https://$n" s3api get-object --bucket "$PROBE_BUCKET" \
      --key "$key" --range bytes=1048576-2097151 "$probe/middle" > "$probe/range.json"
    dd if="$probe/body" bs=1048576 skip=1 count=1 | cmp - "$probe/middle"
  done
done
```

以上是正文探针。吞吐测试另建数据集，复用 P0 排程并把 `--workload` 的名称和长度一起改为实际值。按并发 1、16、64 逐级增加，分别测整读、随机 Range、连续 Range、新建和覆盖，分开冷连接与连接复用。单独加入短 RPC、锁和 32 KiB GET 作干扰观测。每个组都要验证实际数据分布和远端字节，记录请求有效字节与网络总字节两个分母。

| 对照证据 | 决策 |
|---|---|
| GET 从内联或缓存返回，远端文件字节接近零 | 改变数据集和预热条件后重测。该组只能验证没有意外进入文件路径 |
| 服务器 CPU 剖析、磁盘延迟、网络利用率和分阶段计时指向磁盘、EC、锁、TLS 或 S3 客户端瓶颈 | 保留 HTTP，独立验证主因。避免把服务器解码或磁盘等待一并归为 HTTP 开销 |
| 多组有效窗口反复出现显著的 HTTP 帧处理、复制、分配或流控等待，排除网络饱和和压测机瓶颈 | 先用相同字节校验和内存限制优化现有实现。仍有余量才试只读原型。记录吞吐、首字节、p99、每 GiB CPU 秒、RSS 峰值、在途字节及控制面延迟 |
| 候选吞吐上升但出现截断、错读、内存失控、控制面饥饿、回退不安全或失败恢复退化 | 停止推广，恢复 HTTP 并复验。任何一项都不能靠均值改善抵消 |

### 3. 只有证据支持时才开发新后端

1. **先读后写。** 在 `InternodeDataTransport` 边界加入独立、默认关闭的只读候选。保持既有 HTTP 方法、老节点和分块读取接口。握手协商能力与限制，绑定身份、磁盘、版本、范围、传输 ID 和代际。禁止让旧的未实现接口在无协商时改变语义。
2. **约束数据与结束。** 分别限制帧大小、每流和节点总字节、通道数、空闲及进度超时。每块校验顺序、偏移、有效长度与完整性。区分有凭证的完成、主动取消和传输中断。保留分片 bitrot 校验。交付部分数据后不能从头拼接其他版本或无条件重试。
3. **先通过读负例。** 注入零长度、末字节、跨块、越界、重叠、空洞、乱序、迟到帧、短读、篡改、缺失终态、断连和慢消费者。要求无早成功、无跨请求泄漏、剩余流可推进、取消后释放预算。分别核查旧对端、证书轮换和正常关机。
4. **独立评审写候选。** 只写临时目标，绑定预期长度、摘要、帧序号与明确结束证明。验证通过才完成文件写入，然后仍由既有 Rename 和写仲裁决定发布。区分打开前可重试失败、已交付数据、落盘后丢确认和明确中止。任何可能已写入的操作都不能通过重连透明重放。
5. **复验写故障。** 在第一块、最后一块、终态前后及发布后中断并重开。核实成功写入可读、部分文件不可见、旧版本受保护、临时资源可回收。以 HTTP 为 A 分别比较读候选和写候选。提前记录收益门槛，采用与 P0 相同的漂移和完整性规则。缺少证据或仅一侧通过时，不扩大到另一侧。

回退先停止新传输，让在途工作完成或明确中止，登记可能落盘但未完成的文件。恢复原 HTTP 配置，滚动重启后复验完整 GET、Range、PUT 和 P1 的不确定写入清单。P2 可以在取得充分证据后以“保留 HTTP”结束，不要求为完成阶段而增加传输实现。

## 结果归档与清理

每次运行在仓库外保留以下材料。结论要写明覆盖范围、未通过原因与下一步，引用可复算的原始文件。禁止将历史构建的数值套用到不同提交。

| 材料 | 必填信息 |
|---|---|
| 构建与部署 | 完整提交、构建参数、实际进程的产物校验、拓扑与盘身份、配置白名单、进程代际、TLS 代际、工作集和工具版本 |
| 每个有效窗口 | 阶段、模式、leg、轮次、开始结束时间、有效时长、大小、并发、成功和失败数、吞吐、p50、p99、CPU、内存、方法覆盖与维护证据 |
| 每次故障 | 注入点和命中证据、预期与实际响应、已经确认和未决的操作、恢复用时、重启后内容和版本、队列与资源回落、是否发生重放 |
| 决策 | 重复基线、ABBA 原值和漂移、候选差异、安全门槛、保留或推广的理由、回退结果。明确标注未测、证据无效或验证失败 |

先停止负载和注入，恢复网络、证书及服务配置，核对未决操作并完成最终读回。只清理本次创建的测试桶、版本、未完成上传和专属目录，逐项核对所有权。释放测试锁和临时凭据，核实临时实例、独立数据盘及分发对象已按预算和保留策略回收。不得清理其他工作树、共享卷或无关测试结果。
