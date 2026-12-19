# Object I/O (GET/PUT) tuning A/B matrix runbook

**Use this when:** you want to measure the effect of changing one `RUSTFS_*` runtime knob at a time against a fixed binary, or you need the catalog of GET/PUT tuning knobs, their defaults, and the stage metric that validates each.
**Source of truth:** `crates/io-metrics/src/lib.rs` (stage histogram names and stage tokens); `crates/config/src/constants/object.rs` and `crates/ecstore/src/erasure/coding/encode.rs` (knob defaults); `crates/ecstore/src/set_disk/mod.rs` (codec-streaming rollout and engine defaults); `rustfs/src/app/object/get.rs` (GET experimental switches); `rustfs/src/main.rs` (Linux mimalloc purge-delay fallback, removed by #10124).

Scope: **parameter tuning** with a fixed binary. The code-change A/B gate that compares a baseline binary against a candidate binary is [`hotpath-warp-ab-runbook.md`](hotpath-warp-ab-runbook.md); when a knob change turns out to need a code change, validate it there and come back here for the knob-level sweep.

## 1. Questions this runbook answers

1. Which stage is actually slow — `set_disk_encode`, `set_disk_rename`, `metadata_fanout`, `bitrot_verify`, ...?
2. Is the knob the real bottleneck, or is the stage slow for another reason?
3. Does widening the knob buy throughput without an unacceptable memory (RSS) or tail-latency regression?

For a main-effect comparison, vary one factor per A/B cell. The fsync worker experiment below also includes a declared two-factor combination to measure interaction after both individual factors have been compared.

## 2. Prerequisites

Host, `warp`, and the no-log / no-monitor baseline environment are as in [`hotpath-warp-ab-runbook.md`](hotpath-warp-ab-runbook.md). Two additions: the observability metrics runtime must be **enabled** (the stage histograms are not emitted when `RUSTFS_OBS_METRICS_EXPORT_ENABLED=false`), and the data set must be disposable — recreate the bucket per run.

Load driver and gate are reused, not reimplemented:

| Script | Role |
| --- | --- |
| `scripts/run_object_batch_bench_enhanced.sh` | warp driver with rounds, median aggregation, `baseline_compare.csv`, Prometheus service-metric capture |
| `scripts/hotpath_warp_ab_gate.sh` | relative budget gate over the deltas |
| `scripts/run_hotpath_warp_ab.sh` | orchestrator when a knob needs the full baseline-vs-candidate treatment (e.g. two different defaults) |

## 3. Fixed test conditions (lock before you start)

Record these per run; a result without them is not reproducible:

```text
nodes, disks_per_node, total_disks, cpu_per_node, mem_per_node,
network, erasure_set_drive_count, endpoint_mode (direct|lb),
rustfs_commit_sha, warp --version, durability mode
```

| Workload | mode | sizes |
| --- | --- | --- |
| small-fixed | put / get | 4KiB, 100KiB |
| ec-boundary | put / get | 1MiB, 4MiB |
| large-stream | put / get | 10MiB, 16MiB, 32MiB |
| mixed | mixed | 256KiB |

Concurrency ladder `8, 16, 32, 64` (add `96, 128` on a bigger rig); duration `120s`, `--rounds >= 3`, cooldown `>= 30s`. Record whether scanner deep-verify, heal, replication, lifecycle transition, and periodic capacity refresh are on rather than assuming they are off.

## 4. Measurement stack

Drive each cell with the stage histograms emitted by `crates/io-metrics/src/lib.rs`; the stage and path label tokens are defined there and are not repeated here.

| Metric | Labels | Use |
| --- | --- | --- |
| `rustfs_s3_put_object_stage_duration_ms` | `stage` | P50/P95/P99 per PUT stage (`app_*`, `ingress_prepare`, `set_disk_*`, `multipart_*`) |
| `rustfs_io_get_object_stage_duration_seconds` | `path`, `stage` | Per GET stage, split by read path (`legacy_duplex`, `codec_streaming`, ...) |
| `rustfs_ec_encode_inflight_bytes_current` | — | EC encode memory pressure; pair with node RSS and CPU |

Host telemetry, collected alongside every cell:

```bash
pidstat -durh 5 > telemetry/pidstat.txt &
mpstat 5 > telemetry/mpstat.txt &
iostat -xz 5 > telemetry/iostat.txt &
```

## 5. Tuning knob catalog

### 5.1 PUT

| Knob | Default | Controls | Validating stage | Risk if widened |
| --- | --- | --- | --- | --- |
| `RUSTFS_ERASURE_SHARD_BYTES` | `0` | `erasure_block_size_for` in `crates/filemeta/src/fileinfo.rs` derives a new user-object block from data-shard count times this byte value. Zero selects the historical 1 MiB block. Validation limits live in `crates/config/src/constants/object.rs`. Cached at first use. | Stripe count, `erasure_encode_cpu`, GET path, range bytes, TTFB and RSS | Changes geometry across pools and storage classes, direct-write eligibility and bitrot frame size |
| `RUSTFS_ERASURE_ENCODE_MAX_INFLIGHT_BYTES` | 32 MiB without an automatic profile | Fixed per-stream encode queue capacity input in integer bytes. An explicit valid value overrides the automatic profile. | `set_disk_encode` P95 + `rustfs_ec_encode_inflight_bytes_current` | RSS growth under high concurrency |
| `RUSTFS_ERASURE_ENCODE_BYTESMUT_INGEST` | `true` | Streaming encode reads into an owned, EC-sized buffer, avoiding the input-to-encoder block copy. Set `false` to select the previous streaming Vec ingest path; batched encode always uses owned buffers. Cached at first use. | `erasure_encode_cpu`, PUT throughput and RSS | No disk-format change; queue budget does not bound total process memory |
| `RUSTFS_OBJECT_IO_BUFFER_SIZE` | 128KiB (`crates/config/src/constants/object.rs`) | Streaming read-in / write-out block size | `ingress_prepare`, `set_disk_encode` | Larger buffers = fewer polls, more resident memory |
| `RUSTFS_OBJECT_DUPLEX_BUFFER_SIZE` | 4MiB (`crates/config/src/constants/object.rs`) | Duplex pipe capacity (shared; PUT uses it less than GET) | `set_disk_encode` feed smoothness | Memory per in-flight request |
| `RUSTFS_DURABILITY_MODE` / `RUSTFS_DRIVE_SYNC_ENABLE` | mode-dependent | Per-shard fsync/sync discipline on commit | `set_disk_rename` P99 | Weakening it changes the durability contract — a deliberate tradeoff, never a free win |
| `RUSTFS_RUNTIME_WORKER_THREADS` / `RUSTFS_RUNTIME_MAX_BLOCKING_THREADS` | Tokio defaults | Async workers + `spawn_blocking` pool feeding per-block encode | `set_disk_encode` P95 + mpstat | Oversubscription |

#### Automatic encode queue sizing

Leave `RUSTFS_ERASURE_ENCODE_MAX_INFLIGHT_BYTES` unset and set all three profile inputs to positive integers before starting RustFS. For example, set `RUSTFS_ERASURE_ENCODE_AUTO_STREAM_MIB_PER_SEC=70`, `RUSTFS_ERASURE_ENCODE_AUTO_BUFFER_MS=80`, and `RUSTFS_ERASURE_ENCODE_AUTO_PEAK_STREAMS=24`. Measure sustainable logical MiB/s per stream with the intended CPU quota, disks, peer network, EC layout, and write concurrency. Use a short producer stall you intend to buffer for the window, and count peak simultaneous EC encode streams across the process, including all pools, PUTs, and multipart parts.

Storage startup snapshots the profile and effective host or cgroup memory. The per-stream allowance is the smaller of 5% of effective total memory and half of available memory, divided by peak streams. Each streaming or batched pipeline converts the target window into blocks using its actual logical block size, then limits the selected tier using the encoded shard size and space for the queue, producer, writer, and ingest buffer. Automatic sizing keeps at least one slot even when the estimate cannot fit. Overall process memory also includes codec workspace, transport buffers, allocators, and other workloads.

An incomplete, zero, or invalid profile or unavailable memory detection uses the historical 32 MiB input. A malformed explicit byte override likewise falls back to 32 MiB. An explicit zero keeps the historical one-slot behavior. Restart to apply changes and check the `ec_encode_queue_budget` startup event for the selected automatic allowance. To return to fixed sizing, set the byte override or remove the automatic profile.

Set `RUSTFS_ERASURE_ENCODE_AUTO_ADAPTIVE=true` alongside a complete automatic profile to refresh the budget for new encode streams. When writes arrive, the first stream after a two-second sampling interval schedules a refreshed host or cgroup memory observation off the async executor. Each new stream divides the budget by the larger of configured peak streams and the current active count. The startup node allowance remains the ceiling.

At 10% memory headroom or below, with an unavailable sample, or while the last observation is six seconds old, new streams use one slot. Two sends that each waited at least 50 ms on a full queue in a sampling window halve the logical buffering target. Three consecutive observations with at least 20% memory headroom and lower pressure restore the corresponding tier. Existing streams keep the capacity selected when they opened. The estimate leaves admission and total process memory to their respective controls. An explicit byte override also takes precedence over adaptive mode.

The `ec_encode_queue_pressure` event records pressure changes. Enable debug logging for `rustfs_ecstore::erasure::coding::encode` to see `ec_encode_queue_capacity` with the selected blocks for each new adaptive stream.

#### Per-disk fsync worker concurrency

`RUSTFS_FSYNC_WORKERS_PER_DISK` sets how many workers of each disk's foreground Fsync lane can wait in `fsync` at once (1 to 128). Unset, RustFS derives it on Linux from the block device queue of the disk: one worker per eight entries of `queue/nr_requests` (of the partition's disk for a partition), between 8 and 64. Where the device cannot be read, the default stays at 8. The process reads it when it registers each disk.

Every metadata barrier of PUT and DELETE runs on this lane, and the filesystem journal commits all waiting `fsync` callers together. The worker count is therefore how many barriers one journal commit can carry. With 8, sixteen concurrent deletes queued behind eight commits at a time: on a virtio disk with `nr_requests=256` (default 32), DELETE went from ~850 to ~1,150 obj/s one by one and from ~1,000 to ~1,800 obj/s in batches of 100, with the same `fsync` calls in the same order. Compare caps with the same build and the same start-of-round disk state, and look at end-to-end latency as well as throughput: a lower cap moves time from filesystem waits into the worker queue.

#### Fsync worker idle policy experiment

The disk fsync queue exposes two independent experimental controls for measuring idle CPU cost. Both are cached at first queue creation and require restarting every participating server when changed. The default spin budget is 256 iterations per empty-queue episode, with multiple idle workers allowed.

| Variable | Default | Values and effect |
| --- | --- | --- |
| `RUSTFS_EXPERIMENTAL_FSYNC_WORKER_IDLE_SPIN_ITERS` | `256` | Spin budget per empty-queue episode, clamped to `0..=1024`. `0` immediately rechecks retirement under the queue mutex. Invalid values use the default. Set `1024` to restore the longer spin budget. |
| `RUSTFS_EXPERIMENTAL_FSYNC_WORKER_KEEP_MULTIPLE_IDLE` | `true` | `false` retires an empty fsync worker when another idle/reserved worker already exists. Invalid values use the default. |

These controls affect the foreground fsync lane's idle policy. Keep its worker cap at eight per disk for the idle policy experiment. The queue's internal idle count includes worker reservations awaiting execution, so measure actual worker and spin activity through the diagnostics below.

Use one fixed binary and the four cells below to distinguish the two factors and their interaction. Keep effective bucket durability at `strict`, and record inline admission, versioning, EC layout, CPU quota, storage mapping, background activity and build identity for each run. A historical release comparison also requires fixing that release's source and build inputs.

| Cell | Spin iterations | Keep multiple idle workers |
| --- | --- | --- |
| Current default | 256 | true |
| Longer spin | 1024 | true |
| Single idle reservation | 256 | false |
| Longer spin, single idle reservation | 1024 | false |

Before A1, record the acceptable baseline drift, minimum gain above measurement noise, and p99, RSS and error limits. Verify A/A stability, then compare each candidate with the default through A1/B1/B2/A2. Include sustained fresh 100 KiB PUT and short burst/idle/burst traffic. Track the dev-to-1.0.5 change and the beta.10 gap as separate outcomes.

Collect detailed diagnostics in dedicated rounds with `RUSTFS_OBS_PUT_STAGE_METRICS_ENABLED=true` and metrics export enabled. Include `app_put_commit_owner_submit_to_start`, the `set_disk_rename_remote_client_*` preparation stages and encoded-byte histograms, `disk_prepared_metadata_fdatasync` for inline `xl.meta`, `disk_fsync_worker_dispatch_wait`, `disk_fsync_worker_execute`, destination and ancestor directory sync stages, and actual worker/spin activity. The app owner timer includes submission and runtime scheduling before the outer spawned commit task starts. The lower `put_object_commit_submit_to_closure_enter` timer covers a different ECStore owner, so the two timers must not be added as one wait. Remote-client preparation is split into JSON compatibility encoding, msgpack encoding, client acquisition, and canonical request-body/digest preparation. The JSON and msgpack byte histograms record successfully encoded field values prepared for the sender. A zero-byte JSON value is evidence only when the histogram sample count increased; it proves that msgpack-only selected an empty compatibility field during preparation for that request, but does not by itself prove the RPC was sent or accepted. Completed errors are included in the four duration sub-stage samples, while cancellation can drop an in-flight timer. Request construction and metric publication remain in the preparation total outside the four sub-stages, so their histograms can have different sample counts and must not be added or subtracted to reconstruct an unmeasured residual. Operation execution timers cover the job closure; idle-spin diagnostics cover the loop between jobs. Heavy syscall tracing and on/off-CPU profiling belong in these diagnostic rounds. Use the same lightweight observation settings for all acceptance rounds.

| Metric | Meaning |
| --- | --- |
| `rustfs_disk_fsync_workers_current` / `rustfs_disk_fsync_workers_peak` | Actual started fsync workers across the process, including workers executing or waiting inside a job and workers spinning between jobs. Queued worker reservations are excluded. |
| `rustfs_disk_fsync_spinning_workers_current` / `rustfs_disk_fsync_spinning_workers_peak` | Workers in the measured idle-spin phase across all disk fsync lanes. A zero spin budget bypasses this phase. |
| `rustfs_disk_fsync_idle_spin_episodes` / `rustfs_disk_fsync_idle_spin_iterations` | Completed measured spin episodes and actual `spin_loop` calls, aggregated once per episode. |
| `rustfs_disk_fsync_idle_spin_duration_ms` | Elapsed time in the spin loop, including any descheduling. Interpret alongside on-CPU profiles. |

These metrics cover the disk queue's Fsync lane. Direct fsync dispatches and cleanup work on the Isolated lane require their own stage observations. Peak gauges are process-lifetime high-water marks for workers whose diagnostics started while the detailed PUT gate was enabled, including startup and warmup. A retiring closure and its replacement can briefly overlap in this count while execution concurrency remains bounded. Restart each server per leg to establish a fresh lifetime. Guards finish accounting on normal exit and panic, including when the gate is disabled while a measured worker remains alive. Diagnostics use atomic accounting and cached metric handles outside the disk queue mutex; the recorder may acquire its own publication locks. Hold this observation overhead consistent within diagnostic comparisons.

#### Erasure block geometry experiment

The [isolated Docker inline lab](../../.docker/inline-lab/README.md) provides a frozen-source image and an owned external deployment adapter for the existing ABBA runner.

Freeze the inline per-shard budget, durability mode, codec mode, queue budget, and binary before changing `RUSTFS_ERASURE_SHARD_BYTES`. Use integer bytes for this setting. `configured_erasure_shard_bytes` validates its alignment and upper bound and caches the result. Restart the tested processes and create each leg's measurement dataset after the new geometry is active. Existing versions and active multipart uploads retain their recorded geometry, so pre-existing GET data cannot establish the new-write behavior.

The setting applies to every newly constructed user-object geometry. A fixed shard value produces different block sizes for different data-shard counts, including different storage classes in one pool. Record the persisted block size in each test cell. The per-shard placement budget and body materialization limits are separate contracts. Verified inline body reuse is bounded to 2 MiB and 32 frames. Trace metadata body verification and subsequent body decoding together, including reuse within the selected version snapshot.

Use one candidate shard value per ABBA run, starting with a small change appropriate to the target geometry. Include full GET, PUT, small Range GET, versioned objects, multipart, transformed objects, degraded reads and a reader rollback fixture. Large blocks reduce stripe transitions while expanding read/verification granularity and the maximum single-block direct-write input. The streaming queue has a minimum of one expanded block, and direct paths have their own buffering. Validate RSS, CPU scheduling, first-byte latency and error counts alongside throughput.

The pinned MinIO Community comparison uses a 1 MiB block for new objects. Its inline buffer writers can accumulate multiple blocks while the total erasure shard remains within the storage-class budget. RustFS supports bounded multi-block inline for known-length unprotected PUTs at its default 1 MiB block. The accumulated data-shard budget is 128 KiB, reduced to 16 KiB for versioned writes. EC12+4 therefore admits up to 1,572,856 logical bytes, with each bitrot frame header additionally charged to the bounded writer. Transformed and proof-protected writes retain their existing single-block admission contract. A geometry override is an independently measured configuration experiment with its own read-path and compatibility results. [MinIO object geometry](https://github.com/minio/minio/blob/7aac2a2c5b7c882e68c1ce017d8256be2feea27f/cmd/storage-datatypes.go#L388-L399) and [inline writer selection](https://github.com/minio/minio/blob/7aac2a2c5b7c882e68c1ce017d8256be2feea27f/cmd/erasure-object.go#L1398-L1440).

For transport comparisons, keep geometry fixed and independently evaluate JSON compatibility mode and the existing MessagePack-only flag pair. Inline RenameData carries its data through metadata RPCs, so JSON serialization and duplicate payloads can outweigh the saved part-file I/O. The Docker lab pins and checks both transport flags on every node. Use its version, geometry and multipart manifests for mixed-reader and full-reader rollback checks before a performance run. Restore JSON compatibility mode before introducing an older peer and record the oldest reader actually tested.

#### Borrowed inline verification kernel

The inline verifier operates on already loaded frame slices. Its manual ABBA comparison exercises the streaming verifier and the borrowed verifier over identical 4 KiB and 128 KiB shard payloads. Capture the reported debug/release profile, iteration counts, elapsed times and baseline drift. This measures frame verification CPU and copying costs. End-to-end acceptance uses the fixed-condition Docker ABBA matrix with request errors, throughput and tail latency recorded for every leg.

```bash
cargo test -p rustfs-ecstore --lib --features test-util \
  inline_bitrot_borrowed_verification_benchmark -- --ignored --nocapture --test-threads=1
```

For batch-delete codec acceptance, run `delete_versions_request_encoding_preserves_batches_and_fleet_guards` to verify the emitted fields, named-map options and encoded byte counts. Run `delete_versions_wire_roundtrip_preserves_json_and_binary_only_batches` in the `rustfs` library tests to exercise the actual remote sender, protobuf handler and disk mutation with both codec modes. Its retained-object oracle protects against deleting an unselected entry. Deploy JSON compatibility mode during mixed-version and old-reader tests, then confirm the homogeneous upgraded fleet before enabling binary-only batches as described in the [codec convergence runbook](internode-msgpack-json-convergence-runbook.md).

```bash
cargo nextest run -p rustfs-ecstore --lib --features test-util --no-tests fail \
  -E 'test(delete_versions_request_encoding_preserves_batches_and_fleet_guards)'
NO_PROXY='*' no_proxy='*' cargo nextest run -p rustfs --lib --no-tests fail \
  -E 'test(delete_versions_wire_roundtrip_preserves_json_and_binary_only_batches)'
```

### 5.2 GET

| Knob | Default | Controls | Validating stage | Risk if enabled |
| --- | --- | --- | --- | --- |
| `RUSTFS_GET_CODEC_STREAMING_ROLLOUT` | `off` (`crates/ecstore/src/set_disk/mod.rs`) | Switches the read path from `legacy_duplex` to the pull-based `ErasureDecodeReader` (`codec_streaming`) | `path="legacy_duplex"` vs `path="codec_streaming"` for `decode`/`emit`/`output_lock_wait`/`stripe_read` | Behavioral change to the read path |
| `RUSTFS_GET_CODEC_STREAMING_ENGINE` | `legacy` | `legacy` vs `rustfs` decode engine under the streaming reader | `reconstruct`/`decode` per `path` | Engine swap on a correctness-critical path |
| `RUSTFS_GET_CODEC_STREAMING_MULTIPART_ENABLE` | `false` | Multipart objects on the streaming reader | Same, multipart cells | Wider format coverage |
| `RUSTFS_GET_CODEC_STREAMING_DATA_BLOCKS_FIRST_ENABLE` (+ `_MAX_SIZE`, `_FIRST_READER_SETUP`) | `false` / 512KiB | Prefer data-shard readers before parity | `stripe_read_first_shard`/`stripe_read_quorum` | Shard-selection order change |
| `RUSTFS_OBJECT_GET_SKIP_BITROT_VERIFY` | `false` | Skip per-shard HighwayHash verify | `bitrot_verify` | **Never default on** — measures the theoretical ceiling only |
| `RUSTFS_OBJECT_DUPLEX_BUFFER_SIZE` | 4MiB | Caps the adaptive GET duplex buffer and HTTP chunk queue | `output_lock_wait`/`output_poll` | Memory per in-flight GET |
| `RUSTFS_GET_ZERO_COPY_CHUNK_SINK_ENABLE` | `true` | Passes owned shard buffers that fit the chunk queue to eligible HTTP GET bodies; larger slices keep the bounded stream fallback | GET throughput and CPU per operation | Changes buffer ownership and backpressure |
| `RUSTFS_MULTIPOOL_READ_LOCATION_HINT_ENABLE` | `false` | Opts in to probing a previously resolved pool first for eligible unversioned reads when the namespace lock fence and drive inventory still match | GET and HEAD throughput on eligible multi-pool layouts | Adds a bounded in-memory cache; requires byte-exact object paths on all Linux nodes |
| `RUSTFS_GET_SEEK_BUFFER_ENABLE` [^latched] | `false` | Serves small GETs through an in-memory seek buffer (seek support without re-reading the object); gates `should_buffer_get_object_in_memory_with_threshold` | `first_byte` | Experimental; read by `scripts/run_get_1mib_abba_stage_metrics.sh` |
| `RUSTFS_GET_OUTPUT_HANDOFF_ATTRIBUTION_ENABLE` [^latched] | `false` | Attributes output-handoff timing to the `response_handoff` stage (metrics only) | `response_handoff` | Small per-request bookkeeping cost; set by `scripts/run_get_codec_streaming_smoke.sh` and `scripts/test_get_1mib_abba_stage_metrics.sh` |

[^latched]: Both switches are startup-latched `OnceLock` booleans in `rustfs/src/app/object/get.rs` (`ENV_RUSTFS_GET_SEEK_BUFFER_ENABLE` / `is_get_seek_buffer_enabled`, `ENV_RUSTFS_GET_OUTPUT_HANDOFF_ATTRIBUTION_ENABLE` / `is_get_output_handoff_attribution_enabled`), read once via `get_env_bool(.., false)`; changing a value requires a process restart. They exist to support A/B runs, are referenced only by the harness scripts named above, and are kept deliberately — do not remove either switch or the seek-buffer path as dead code. Leave both unset in production. The codec-streaming switches above are startup-latched as well.

Set `RUSTFS_GET_ZERO_COPY_CHUNK_SINK_ENABLE=false` and restart to disable the HTTP chunk queue independently. For an A/B control, use the same binary with both the chunk queue and the pool-location hint disabled.

The HTTP chunk queue holds at most 2 MiB of payload and uses the same adaptive limit as the legacy duplex buffer when that limit is smaller. This includes the configured cap and the 256 KiB clamp for overlapping eligible local reads. Small slices copy instead of retaining much larger scratch buffers. Shard slices that do not fit use bounded stream writes.

Pool-location hints are off by default. Before opting in, verify that every participating node runs Linux and that every storage filesystem compares object paths byte for byte, without case folding or Unicode normalization. RustFS does not verify these filesystem properties. To opt in, set `RUSTFS_MULTIPOOL_READ_LOCATION_HINT_ENABLE=true` on every node and restart. If the filesystem behavior is unknown or any node cannot meet this requirement, leave the flag unset or set it to `false` on every node and restart.

A hint fill needs one live copy and absence proof from every drive in the other pools' sets for that key. Those drives must be local and match their configured format slots. Missing object metadata alone is not enough: pending delete recovery also blocks the fill. Proof failure or timeout does not change the foreground result. A drive-handle replacement invalidates prior proofs. Distributed hints also require identical namespace write voters across pools; layouts that need remote absence proofs use full pool resolution. After a validated topology reload starts, reads resolve all pools until restart, even if reload fails. Reads with a version ID, pool suspension, or decommission or rebalance history also retain full resolution. A resumed GET bypasses both read caches. The hint never replaces object metadata or its validity checks. On local stores, a mutation retires only the affected key's hint and pending fill.

For eligible streaming GETs with a producer status, RustFS withholds the final body byte until that status succeeds. This keeps an HTTP/1 `Content-Length` from ending the response before a late producer error can reach the client.

#### Allocator purge delay for page-cached range GETs

On Linux releases through 1.0.7, including the commits before [PR #10124](https://github.com/rustfs/rustfs/pull/10124), `rustfs/src/main.rs` sets mimalloc's purge delay to `0` with `MiMalloc::option_set_default`, so free arena ranges return to the kernel immediately unless `MIMALLOC_PURGE_DELAY` overrides the fallback at startup. PR #10124 removes that override on main and lets the bundled allocator use its native 1000 ms delay; check the running release before applying this section. A workload that repeatedly serves multi-MiB range GETs from the OS page cache allocates and frees multi-MiB buffers per request; immediate purging makes the next request fault in and zero fresh pages. The single-host A/B reported on [issue #10059](https://github.com/rustfs/rustfs/issues/10059) measured this on RustFS 1.0.7, a 4-core Intel N100, Ubuntu 22.04, cgroup v2, one disk, and 100% page-cache hits.

| `MIMALLOC_PURGE_DELAY` | Minor faults per 4 MiB GET | Minor faults per range (736-GET trace) | System CPU at 0.75 CPU | Anonymous RSS |
| --- | ---: | ---: | ---: | ---: |
| `0` (default) | ~4,700 | 1,230 | 3,304 ms | 25-27 MiB |
| `100` | 123 | 24 | 1,192 ms | ~52 MiB |
| `1000` | 67 | 9 | 1,207 ms | 45-47 MiB |

The default's roughly 4,700 faults per 4 MiB GET represent about 18 MiB of zeroed pages for a 4 MiB response. Values `100` and `1000` removed 97%-99% of the faults and about 64% of system CPU in that cell; object CPU fell from 5,592 ms to 3,235-3,435 ms against MinIO's 4,216 ms in the same cell. Anonymous RSS rose by about 20-25 MiB, still far below MinIO's 253-267 MiB. Across the tested cells the reporter measured 56%-64% less system CPU.

`MIMALLOC_PURGE_DELAY` is read by mimalloc before startup, and the RustFS fallback does not overwrite an explicit environment value; restart the process to change it. The value is in milliseconds: `0` purges immediately, `-1` disables purging entirely and retained 96-117 MiB anonymous RSS in the reported cells, and mimalloc's own default is `1000`. The reported run could not distinguish `100` from `1000`: `10` returned memory within 20-40 s idle but was slower on the 4 MiB sweep, and neither `100` nor `1000` returned memory within a 60 s idle window. Whether the periodic `allocator_reclaim` path lowers RSS after longer idling was not measured.

Set `MIMALLOC_PURGE_DELAY=100` or `1000` only when the workload matches this profile and the running release still forces immediate purging: repeated 1-4 MiB range GETs on page-cached objects, kernel CPU dominated by page faults, and 20-25 MiB of added anonymous RSS acceptable. The evidence comes from one host and one release, so mixed, write-heavy, or cold-cache workloads may show a different balance. This is an operator workaround for affected releases pending a buffer-pool decision; after #10124 the main default is mimalloc's 1000 ms, and this section does not change any default.

#### Single-drive Range GET

For plain single-part objects on one local drive (EC:0), ordinary 1–4 MiB Range GETs without a specific version or part number use a single-shard range reader when the on-disk stripe is at most 1 MiB and the shard has no legacy padding. It uses the existing shard open strategy and reads only the covering authenticated frames from the persisted layout. When an object uses smaller read-quantum frames, range edges are aligned to those frames. Verified slices can then be served directly from owned buffers. Set `RUSTFS_GET_MID_SIZE_STREAMING_ENABLE=false` at startup to restore the legacy range reader. This switch also controls the existing bounded reader for whole objects larger than 128 KiB and up to 512 KiB.

#### Runtime workers for small-object GETs

RustFS sizes its default Tokio worker pool from the effective CPU count, capped at 16. On a four-node cluster with four effective CPUs per node, try `RUSTFS_RUNTIME_WORKER_THREADS=3` as a deployment override for a workload dominated by 32 KiB GETs. The [four-node worker-count experiment](https://github.com/rustfs/backlog/issues/3418#issuecomment-7439441894) used a diagnostic build at 1,500 GET/s across the cluster, balanced across all four ingress nodes, with 64 clients reading 64 fixed objects and ReadVersion coalescing disabled.

1. Keep the binary, topology, workload, coalescing mode, and all other settings fixed. Restart each test instance to apply its worker setting. Check `rustfs_runtime_worker_threads` on every node before and after each run.
2. Run four independent deployments with four workers per node. For the reference workload, warm each deployment with 180,224 GETs, then measure 196,608 GETs with the same clients and reused connections. Require achieved rates within 1% of the target and of each other, and p50 and p99 within 10% of the first run. Once that baseline passes, repeat with four, three, three, and four workers per node. Check the two four-worker anchors against the same latency drift limit.
3. Compare achieved throughput, GET p50 and p99, process CPU time, and peak RSS. Use the same CPU accounting window in every run and record whether it includes warm-up. Verify response bytes and keep the results with the experiment issue.

Before rolling out the override, repeat the comparison with the production build, including PUTs, mixed GET/PUT traffic, and peak load. To roll back, restore the previous worker setting or remove the override to use automatic sizing, then restart and verify the worker gauge.

## 6. A/B matrix

Run each row as an independent cell. Baseline is the shipped default; candidate is one knob moved. Everything else (topology, sizes, concurrency, rounds, durability) stays fixed.

### 6.1 PUT

| # | Knob | Baseline | Candidates | Signal metric | Judgement |
| --- | --- | --- | --- | --- | --- |
| P1 | encode in-flight | 32MiB | 48MiB, 64MiB, 96MiB | `set_disk_encode` P95 + throughput + RSS | throughput up AND `set_disk_encode` down AND RSS tolerable → budget was the binding constraint |
| P2 | object I/O buffer | 128KiB | 256KiB, 512KiB, 1MiB | `ingress_prepare` + `set_disk_encode` | encode smooths with bounded RSS → upstream feed was too small |
| P3 | duplex buffer | 4MiB | 8MiB, 16MiB | `set_disk_encode` feed variance | lower priority than P1/P2 |
| P4 | blocking threads | default | 512, 768, 1024 | `set_disk_encode` P95 + mpstat | per-block `spawn_blocking` is scheduler-bound if P95 falls |
| P5 | durability | current mode | weaker/stronger mode | `set_disk_rename` P99 | only as a **deliberate durability tradeoff**, never a silent default change |
| P6 | set drive count | current | other valid widths | all PUT stages | highest cost — only after P1–P5, and only on a rebuildable topology |

### 6.2 GET

| # | Knob | Baseline | Candidates | Signal metric | Judgement |
| --- | --- | --- | --- | --- | --- |
| G1 | codec streaming rollout | `off` | `on` (pct ramp 10/50/100) | `path="legacy_duplex"` vs `path="codec_streaming"` for `decode`/`emit`/`output_lock_wait`/`stripe_read` + throughput | streaming beats duplex on `decode`+`output_lock_wait` and byte-for-byte output matches → candidate for default |
| G2 | codec streaming engine | `legacy` | `rustfs` | `reconstruct`/`decode` per `path` | engine swap is neutral-or-better on CPU with identical bytes |
| G3 | multipart streaming | `false` | `true` | multipart GET cells | only after G1 is stable on single-part |
| G4 | data-blocks-first | `false` | `true` | `stripe_read_first_shard`/`stripe_read_quorum` | fewer shard reads without a correctness regression |
| G5 | duplex buffer | 4MiB | 8MiB, 16MiB | `output_lock_wait`/`output_poll` (legacy path) | only if still on `legacy_duplex` |
| G6 | skip bitrot verify | `false` | `true` | `bitrot_verify` | **ceiling measurement only**; do not carry into production |

## 7. Execution and interpretation

1. Freeze the conditions in §3 and record the provenance block.
2. Run the baseline cell (all defaults) and capture stage histograms plus host telemetry.
3. Pick the **one** most-likely knob from the decision table below (large-object PUT is almost always `set_disk_encode` → P1; GET is G1), sweep its candidate column one value at a time on the same workload, and stop widening as soon as the stage stops moving — the knob is then not the bottleneck.
4. Keep `baseline_compare.csv`, `median_summary.csv`, stage histograms, and host telemetry per cell; the conclusion must trace back to them. Record results in the issue tracker, not the repo.

Driver invocation for one PUT cell:

```bash
scripts/run_object_batch_bench_enhanced.sh \
  --tool warp --endpoint http://127.0.0.1:9000 \
  --access-key "$RUSTFS_ACCESS_KEY" --secret-key "$RUSTFS_SECRET_KEY" \
  --bucket rustfs-put-tuning --warp-mode put \
  --sizes 16MiB,32MiB --concurrency 32 --duration 120s --rounds 3 \
  --out-dir target/bench/put-tuning-p1-64mib
```

| Stage high | Most likely cause | Next action |
| --- | --- | --- |
| `set_disk_encode` | per-block EC encode scheduling + in-flight budget | P1 → P4 → P2, in that order |
| `set_disk_rename` | commit tail (rename fan-out / RPC / fsync) | P5 (durability) and cluster tail analysis, not encode |
| `set_disk_writer_setup` | per-disk `BitrotWriter` + temp-file create | disk/filesystem metadata; per-disk fan-out cost |
| `set_disk_old_data_cleanup` | overwrite / versioned-object directory delete | confirm overwrite-vs-new-write; defer cleanup further |
| `metadata_fanout` / `metadata_resolve` | cross-disk `xl.meta` read + quorum | metadata cache hit rate; small-object fixed cost |
| `bitrot_verify` | HighwayHash verify on the read path | G6 ceiling only; do not default on |
| `output_lock_wait` / `output_poll` | legacy duplex backpressure | G1 (move off duplex) or G5 |
| `stripe_read*` | shard concurrency / selection | G4 shard-selection, disk/network tail |

Read/write quorum, bitrot verify, `xl.meta` validation, and durability are integrity contracts, not knobs: P5 and G6 are ceiling measurements and must be labelled as such. A throughput win with unbounded RSS growth is a regression — RSS and the EC in-flight gauge are part of every PUT result.
