# 桶复制与站点复制下的删除传播

**适用场景：** 修改删除的判定、登记、投递、副本接收、重试或修复逻辑，或者排查某次删除为什么没有到达全部站点。

**事实来源：** [删除处理器](../../rustfs/src/app/object/delete.rs)、[删除判定](../../crates/ecstore/src/bucket/replication/replication_object_config.rs)、[删除重试日志](../../crates/ecstore/src/bucket/replication/replication_delete_retry.rs)、[复制池与重放循环](../../crates/ecstore/src/bucket/replication/replication_pool.rs)、[删除 worker](../../crates/ecstore/src/bucket/replication/replication_resyncer.rs)、[删除工作项](../../crates/replication/src/delete.rs)、[站点复制规则构造](../../crates/site-replication/src/hooks.rs)。

[English](replication-delete-flow.md)

## 站点复制就是桶复制

站点复制没有独立的数据通道。它在每个桶上为每个对端站点派生一条桶复制规则（`build_site_replication_rule`、`build_site_replication_config`）。规则 id 以 `SITE_REPLICATION_RULE_ID_PREFIX` 开头，后接对端的 deployment id，目标 ARN 里带同一个 deployment id。删除标记复制、删除复制、存量对象复制、副本修改四项全部开启。

拓扑是全互联：每个站点对其他每个站点各有一条规则。接收客户端删除的站点自己负责把删除投递给每个对端。对端收到后不再沿站点复制规则转发。

所以下文同样适用于运维自己写的桶复制规则，有差异的地方会单独说明。

## 两种删除

| | 不带版本号的删除 | 带版本号的删除 |
|---|---|---|
| 源端效果 | 新建删除标记 | 移除该版本 |
| 源端记录的逐目标状态 | 复制状态（`targets`） | 清除状态（`purge_targets`） |
| 发给目标的请求 | 不带 `versionId` 查询参数，源版本号放在内部头里 | 带 `versionId` 查询参数 |
| 目标端效果 | 用源端同一版本号建删除标记 | 移除该版本 |
| 完成后的源端 | 标记保留，状态变为 `COMPLETED` | 全部目标完成后才物理移除该版本 |

带版本号的删除在全部目标完成之前，源端把该版本以待清除状态留在 `xl.meta` 里，客户端看不到它。

## 正常路径

```mermaid
sequenceDiagram
    participant C as 客户端
    participant A as 站点 A（接收删除）
    participant J as A 上的删除重试日志
    participant B as 站点 B
    participant S as 站点 C
    C->>A: DELETE 对象
    A->>A: 鉴权,加载桶配置快照
    A->>A: 持对象锁逐目标判定,本地提交为 PENDING
    A->>J: 登记持久记录
    A-->>C: 204
    J->>A: 唤醒重放循环
    par 每个对端一个请求
        A->>B: 带副本头的 DELETE
        B->>B: 用同一版本号提交为 REPLICA,不转发
        B-->>A: 204
    and
        A->>S: 带副本头的 DELETE
        S->>S: 用同一版本号提交为 REPLICA,不转发
        S-->>A: 204
    end
    A->>A: 回写 COMPLETED
    A->>J: 删除记录
```

### 1. 鉴权并加载桶配置快照

`execute_delete_object_owned` 把带有 `x-amz-bucket-replication-status: REPLICA` 的请求视为副本删除，并额外要求 `s3:ReplicateDelete`。它一次性加载版本控制和复制配置（`load_delete_config_snapshot`），判定和提交都用这份快照，中途的配置变更不会让两者不一致。

### 2. 判定并本地提交

判定在存储层、持有对象锁时完成（`check_replicate_delete_with_config`，由 `set_delete_replication_state` 写入）。它按规则匹配对象，得出每个目标是否复制这次删除。三种情况一律不复制：请求本身是复制请求、桶未开版本控制、桶没有复制配置。

逐目标状态随删除一起按写入法定数落盘，初始为 `PENDING`。落盘的只有逐目标状态。判定字符串不写入 `xl.meta`，下游任何逻辑都不能假设以后还能把它读回来。

### 3. 登记删除重试日志

客户端的实时删除先登记到删除重试日志（`admit`）。记录放在系统桶的 `RETRY_PREFIX` 下，路径里含桶代次、版本号和时间戳。记录里保存每个待投目标的指纹，之后重放时据此识别某个 ARN 背后的目标是否被换掉。

记录落盘后唤醒重放循环，然后应答客户端。复制是异步的：客户端收到应答时，对端还没有执行删除。

以下任一情况 `admit` 不接收，删除改走内存 worker 队列：

- 按版本号删除一个已复制的删除标记（`journaled_version` 的注释说明了重放为何无法重建它）；
- 前缀强制删除，或者删除不带标记修改时间或桶代次；
- 某个待投目标无法对应到仍在配置里的已存目标；
- 规则只复制删除标记的创建、不复制标记的清除；
- 目标给删除标记自行分配版本号。

日志本身不可用时，实时删除回退到内存 worker。此时源端元数据已提交为 `PENDING`，scanner 之后仍能发现它。

批量删除（`DeleteObjects`）通过 `schedule_replication_deletes` 逐个键走同一条路径，登记并发有上限。

### 4. 重放循环投递删除

`replay_mrf_journal` 在全集群同一时刻只跑一轮，由一把恢复锁保证。一轮重放会处理遗留的 `mrf.bin` 条目，并分页遍历删除重试日志，并发有上限（`REPLAY_PAGE_SIZE`、`REPLAY_CONCURRENCY`）。

对每条记录，`replay_one` 依次取得：复制锁、桶代次围栏、桶元数据事务守卫、对象读锁。随后读取源端版本历史，确认这次删除仍然有效，并从源端状态重建删除，而不是只凭记录。

`replicate_delete_attempt_inner` 对每个目标并发发送一个请求。发送之前：

- 被心跳标为离线的目标直接记为 `FAILED`，不发网络请求（`target_is_offline`）；
- 已记录为 `COMPLETED` 的目标跳过；
- 对删除标记，先对目标做一次带版本号的 `HEAD`。目标上已有该版本的标记算完成，是普通对象则按失败处理不覆盖，结果含糊则记 `FAILED`。自己分配版本号的目标，则查询它上次收到该标记时分配的版本号（`assigned_marker_version`）；没有记录就无从查询。

`build_remove_object_headers` 设置使请求成为副本删除的头：复制请求标志、`REPLICA` 状态、源版本号、源修改时间、是否在创建删除标记。`resolve_delete_api_version_id` 在创建标记时去掉 `versionId` 查询参数。

### 5. 接收站点提交副本

`del_opts_with_versioning` 从内部头取出源版本号和修改时间。接收方用同一版本号写入删除标记，并把自己的状态记为 `REPLICA`。

重复送达是幂等的（`redelivers_replica_delete_marker_create`）：再次发送同一个标记创建请求，不会把它删掉重建。

接收方不沿站点复制规则转发。`replica_delete_fanout_state_from_config` 跳过所有指向当前站点对端的规则，因为发起站点已经向全部对端投递，再转发会把删除回传。运维自己写的、开启了副本修改的规则仍会转发，A → B → C 的链式布局靠的就是这一点。

复制过来的版本删除在接收方仍受对象锁约束。只有复制凭据持有 `s3:BypassGovernanceRetention` 时才绕过 governance 保留（`delete_may_bypass_governance`），见[复制目标权限](../operations/replication-target-permissions.zh-CN.md)。

### 6. 回写并销账

worker 汇总各目标的结果，用一次只更新复制状态的删除把结果写回源端。

- 全部目标完成：状态变为 `COMPLETED`，发出 `ObjectReplicationComplete`，删除日志记录。带版本号的删除在这一步才物理移除源端版本。
- 有目标失败：状态变为 `FAILED`，发出 `ObjectReplicationFailed`，日志记录保留。

对删除标记的一次尝试可能只覆盖其中部分目标，所以它以源端保存的各目标状态为起点（`current_marker_state`），在持有复制锁时、联系任何目标之前读取。源端已记为 `COMPLETED` 的目标不会再次收到删除标记（resync 除外），结果也并入同一份状态。日志重放则在围栏内读取。只靠工作项自带的副本不够：scanner 的快照可能已过时，`mrf.bin` 的条目则根本不带状态。发给哪些目标也在锁内决定：不再被欠的目标不发送，也不进入结果，不论规则是在等锁之前还是等锁期间移除的。配置读不到时，标记上有状态的目标照常发送；没有状态的目标不发送，这次删除留给之后的尝试。一个目标都不剩时，只丢弃已放弃目标的状态。如果等锁期间标记已被删除或替换，就不再发送，也不写回；标记已被删除时，还会清除目标端已有的副本。如果写回之前丢了锁，结果不会写入，这次删除留给之后的尝试。

## 异常处理

```mermaid
flowchart TD
    D[删除已在源端提交为 PENDING] --> Q{登记进重试日志了吗?}
    Q -- 是 --> R[重放]
    Q -- 否 --> W[内存 worker]
    R --> T{待投目标全部完成?}
    W --> T
    T -- 是 --> OK[COMPLETED，记录删除]
    T -- "否：离线、被拒、对象锁" --> K[回写 FAILED]
    K -- 已登记 --> R
    K -- 未登记 --> H
    R -- "目标已不在配置里" --> X[记录退场]
    X --> H[scanner 修复每个周期重新判定]
    W -- "源端读不到" --> M[快速重试，然后写 mrf.bin]
    M --> W
    H --> W
```

### 目标不可达或拒绝

目标心跳（桶目标系统里的 `heartbeat`）按 `RUSTFS_REPL_HEALTH_CHECK_INTERVAL_MS` 设定的间隔探测，有目标离线时探测更频繁。目标恢复在线会唤醒重放循环。

没有销账的记录会继续重放。有新记录时循环在 `MRF_WAKE_REPLAY_DEBOUNCE` 之后被唤醒，有残留记录时退避至多到 `MRF_RETAINED_RETRY_MAX_INTERVAL`，空闲时按 `MRF_REPLAY_INTERVAL` 兜底。

只要记录还在，scanner 看到 `FAILED` 状态也不会为记录持有的目标再排一次：`queue_replica_delete_task` 向日志查询这些目标（`held_targets`）并唤醒重放循环。版本删除整体留给日志。删除标记的修复则保留判定中记录未持有且尚未完成的目标（`heal_targets_outside_journal`），一个不剩时才跳过。删除之后才加入的目标就是这样收到删除标记的，即使日志仍在重试更早的目标。被对象锁拒绝的版本删除有独立退避，不会每个 scanner 周期都重发。

### 源端暂不可用

这一支针对内存 worker 队列里的删除。拿不到复制锁或读不到源端状态时，worker 不碰目标（`process_replication_operation`）。

- 删除标记先在内存里快速重试几次（`SOURCE_DEFERRED_FAST_RETRY_MAX`、`spawn_fast_delete_retry`），之后写入 `mrf.bin`。
- 版本删除立即写入 `mrf.bin`，崩溃也不会丢。
- worker 队列满时同样回退到 `mrf.bin`。这些条目由同一个重放循环重新入队。

已登记日志的删除遇到同样情况，保留记录等下一轮即可。

### 目标被移除或替换

源端是否还欠某个目标，由同一条规则判定（`owed_target_arns`）。有启用的规则复制到该目标时，或者有禁用的规则点名该目标且目标仍然定义着时，源端仍然欠它。禁用规则只是暂停：已经为该目标登记的删除仍会继续投递，重新启用规则后其余部分继续。除此之外的目标都视为运维已放弃，不论目标定义是否保留。

| 目标的规则 | 目标 | 是否仍欠 | 对象版本或删除标记上保存的状态 | 待完成的版本删除 |
|---|---|---|---|---|
| 启用 | 已定义 | 是 | 保留 | 继续投递 |
| 禁用 | 已定义 | 是 | 保留 | 继续投递 |
| 禁用 | 已删除 | 否 | 丢弃 | 放弃 |
| 已移除 | 已定义或已删除 | 否 | 丢弃 | 放弃 |

这条规则既管删除的按目标状态，也管对象版本的按目标状态，在三处生效：

- 复制尝试回写状态时，丢弃不再被欠、且本次尝试没有触达的目标的已存状态（`deleted_target_arns`）。
- 日志重放跳过记录里不再被欠的目标，没有目标剩下时记录退场。删除重试日志、`mrf.bin` 里的对象条目（`mrf_entry_for_owed_targets`）和删除标记条目都如此，也包括还要从目标上清掉标记的条目。否则，一个不可达但仍然定义着的目标，每次重放都会把它的失败写回去。对象条目还可能携带同一次写入的同步目标尚未存下的结果。这份结果的去留只看它自己的目标，与条目要重放的目标无关。
- 删除 worker 把挂在这种目标上的版本删除结算为已放弃。

丢弃一个目标不算新的复制代次。其他尝试、内存重试或日志条目在丢弃之前得出的结果，仍会为仍被欠的目标记录下来（`ObjectInfo::is_replication_generation`），并且不会把已丢弃的目标写回去，除非那时该目标又重新被欠。结果落盘时按目标逐个合并状态（`merge_replication_target_statuses`）：结果没有点名的目标，只有确知不再被欠时才去掉它的状态，因此其间规则已恢复或配置读不到时会保留。此后新增的目标也不会使结果作废。结果点名的目标已有更新的状态，或者版本自身发生变化，才会使它作废。

因此，已存状态是在配置变更后第一次没有触达该目标的尝试时消失，而不是在变更的那一刻。配置或目标定义读不出来时不丢弃，丢弃后会让版本不剩任何状态时也不丢弃。在被丢弃之前，已放弃目标留下的 `FAILED` 会让版本状态保持 `FAILED`，scanner 每一轮都会重新排入该版本。当前没有任何规则复制的版本不会有尝试，状态会一直保留。

规则重新点名一个已放弃的目标时，已丢弃的状态不会恢复，除非规则恢复时该版本还有排队中或已入日志的工作，由它写回。这样的版本对该目标没有状态，与规则缺席期间写入的版本一样：存量对象复制把它当作存量对象处理，没有开启存量对象复制的规则则需要 resync。

重放时发现目标已不再被欠，按删除形态处理。删除标记跳过该目标，没有目标可投时记录退场。如果记录还在等另一个目标时规则恢复了，标记上已没有该目标的状态。修复会把记录里的所有目标都留给日志，因此重放把它当作待处理，由重放投递。版本删除把该目标结算为已放弃，让源端版本得以释放。

ARN 相同但指纹变了（例如端点被修改）时，记录保留并打告警日志。重放绝不向登记时没有认可的端点发送。

记录退场后，源端仍标着 `PENDING` 或 `FAILED` 的版本交给 scanner。

### Scanner 修复

scanner 里的 `heal_replication` 对每个复制未完成的版本调用 `queue_replication_heal_internal`。对删除来说，修复判定是按当前状态算出来的，不是读回来的（`heal_delete_decision`）：

- 删除标记投向当前配置下这次删除应复制到的目标。
- 版本删除只投向仍记录为 `PENDING` 或 `FAILED` 的清除目标，不投其他目标。

已记录的清除目标就是这次版本删除被接收时的完整目标清单。之后才配置的目标从未持有该版本。把清除发给它并非无害：自行分配版本号的目标会按内容查找未知版本，可能删掉内容相同但无关的版本；目标不可达时又会把源端的隐藏版本一直钉住。只有完全没有记录清除目标的版本删除才回退到当前配置。

工作项把这份判定带在 `heal_target_arns` 上（`heal_deleted_object_replication_info`），worker 就投这些目标。一个删除标记如果记录的状态里只有已被移除的目标，靠的就是这一点才能到达替换它的目标。欠着已移除目标的版本删除同样会被点名，由 worker 结算为已放弃，与日志重放的处理一致。

`admitted_target_arns` 按固定顺序解析一个删除工作项的目标，每类生产者各用一个来源：

1. 单个指定目标（resync）；
2. 修复判定（scanner 修复）；
3. 前缀强制删除捕获的目标；
4. 已持久化的逐目标状态表的键（其他所有生产者）。

生产者需要投递到状态键之外的目标时，必须显式指明。落到第四个来源会悄悄把 worker 限制在已有记录状态的目标上。

### Resync

resync 针对某一个目标遍历全部版本并逐个重推，包括删除标记和待清除的版本（`resync_existing_delete_replication_info`）。它自己指定目标，不依赖已记录的状态。删除没有收敛时，这是运维的最后手段。

## 已知边界

- 应答先于复制。一个站点上已确认的删除，其他站点此时还看不到。
- 源端删除标记创建后很快又被删掉时，由一个分离的后台任务（`watch_and_purge_source_delete_marker`）清掉已投到目标上的标记。它的意图在进程退出后不保留。
- 重放在全集群同一时刻只有一轮。大批量删除积压的追平速度受它限制。
- 如果删除标记记录的唯一目标已经不在，且桶里没有任何规则再复制这次删除，它会一直保持 `FAILED`。删除标记如果被写回成不带任何复制状态，会从源端被移除，所以宁可保留这个过期状态。
- 从 `mrf.bin` 重放前缀强制删除时，按条目里记录的目标投递，不查「是否仍欠」这条规则。
- scanner 修复按当前配置判定。因此 `PENDING` 或 `FAILED` 的删除标记也会到达删除之后才加入的目标。在已记录目标上都已 `COMPLETED` 的删除标记不会被修复，要到达之后加入的目标需要 resync。
