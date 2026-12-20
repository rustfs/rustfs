# Multipart upload memory diagnosis

**Use this when:** sustained multipart uploads increase process memory or end in an OOM kill, and you need to distinguish request buffers, background work, and allocator retention.

## Record the actual workload

Record the image digest, source revision, architecture, allocator version, I/O backend, data filesystem and mounts, container memory/swap limits, and the client version. Docker directories sharing one device are not equivalent to separate physical disks. Keep any local-test disk-check bypass out of production configuration.

Count active UploadPart requests independently from file/upload concurrency. Record part size, parts per upload, retries, completed uploads, aborted uploads, TLS, throughput, and request latency. A distributed client's concurrency applies per client. Warp multipart-put also performs create and complete operations; its PUTPART summary alone does not count successful completions.

Run a short baseline followed by a sustained isolated run long enough to cross the reported growth window. Keep a defined idle observation window after uploads, completion, abort and cleanup. Bound disk use as well as memory: a successful long upload test can fill the test filesystem.

## Separate memory measurements

Collect these measurements on the same time axis:

- Process RssAnon/Pss_Anon, file RSS, swap and total RSS from Linux procfs.
- Cgroup memory.current, memory.stat anon/file and memory.events. Docker stats is not a substitute for this split.
- Allocator reserved and committed bytes, and requested bytes only when their live statistics are available.
- Active requests, EC producer/queue/writer bytes, GET buffered bytes, tasks, threads, file descriptors, and scanner/heal/replication activity.

The EC queue budget controls queued encoded blocks, not complete per-request or process memory. Admission permits constrain concurrent operations; they do not establish an RSS limit or release allocations retained by completed work.

### Allocator statistics

Mimalloc JSON count statistics have direct current, peak and total fields. Scalar counters contain only cumulative totals. In particular, a scalar malloc_requested must never be interpreted as current live bytes or a peak. The malloc_normal/huge statistics are not a reliable replacement for requested live bytes in release builds.

Use rustfs_memory_allocator_malloc_requested_bytes only when rustfs_memory_allocator_malloc_requested_bytes_available equals 1. A value of 0 for availability means the live statistic could not be established; it does not mean the heap is empty. An all-zero requested count may mean accounting was compiled out. A supported count whose current becomes zero while peak/total remain nonzero is a valid drained heap observation.

A previously published gauge can remain visible after a statistic becomes unavailable. Filter it by the availability metric. The malloc_requested_total_bytes metric is cumulative allocation activity and can grow indefinitely in a healthy process. Do not use its slope as evidence of retained memory.

The `rustfs_memory_allocator_allocated_bytes` gauge reports the allocator's `allocated.current` block accounting when `rustfs_memory_allocator_allocated_bytes_available` is one. It includes size-class rounding and can lag page or thread statistics merges. Availability means the field was present and valid, not that accounting was enabled. This observation is distinct from live requested bytes, committed bytes and RSS; zero or a change alone does not prove a drained heap or a leak.

When live requested bytes are unavailable, capture a supported heap profile or allocation/free trace. Preserve attribution to allocation stacks and lifetime; committed bytes and RSS alone cannot establish a leak. Other raw allocator statistics, including page accounting, depend on the allocator build and are not interchangeable with live application bytes.

### Diagnostic allocator and runtime metrics

Build with `--features diagnostic-allocator-live` to count live requested bytes for Rust allocations routed through the binary's MiMalloc `GlobalAlloc` wrapper. Read `rustfs_memory_allocator_rust_global_requested_live_bytes` together with `rustfs_memory_allocator_rust_global_requested_live_bytes_available`. Availability is `1` for this feature on non-Windows builds when the `hotpath` and `hotpath-alloc` combination is inactive. Direct native allocations are outside this counter. The wrapper records successful allocations, zeroed allocations, reallocations, and frees using allocation-free atomic updates. Per-allocation accounting adds overhead, so collect diagnostic and throughput measurements in separate runs.

The memory sampler also exports `rustfs_runtime_worker_threads`. With `RUSTFLAGS="--cfg tokio_unstable"`, it exports serving-runtime blocking-thread total, idle, and active gauges under `rustfs_runtime_blocking_threads_*`, with `rustfs_runtime_blocking_pool_metrics_available = 1`. An ordinary build reports availability `0`. These metrics describe the serving runtime; isolated disk fsync and cleanup runtimes have their own execution ownership. Enable the allocator feature separately when both views are needed. Tokio's `tokio_unstable` configuration uses the stable compiler and opts into Tokio's unstable telemetry API.

The same sampler records `rustfs_runtime_alive_tasks` (including tasks waiting on I/O) and `rustfs_runtime_global_queue_depth` (runnable tasks in the shared queue, excluding local worker queues). Both gauges work with stable Tokio. They are point-in-time observations taken before the sampling job enters the blocking pool. Short bursts can fall between samples.

### Serving runtime limits

The server rejects zero values for `RUSTFS_RUNTIME_WORKER_THREADS`, `RUSTFS_RUNTIME_MAX_BLOCKING_THREADS`, `RUSTFS_RUNTIME_THREAD_STACK_SIZE`, `RUSTFS_RUNTIME_GLOBAL_QUEUE_INTERVAL` and `RUSTFS_RUNTIME_EVENT_INTERVAL` before creating the runtime. The combined worker and blocking thread count must fit in a platform-sized unsigned integer. Remove the named override to restore its default. `RUSTFS_RUNTIME_THREAD_KEEP_ALIVE=0` remains valid.

`RUSTFS_RUNTIME_MAX_IO_EVENTS_PER_TICK` sets the event buffer capacity (default 1024, range 1 through 2147483647). Optional `RUSTFS_RUNTIME_MAX_IO_EVENTS_PER_BUSY_TICK` limits zero-wait polls to a smaller batch when workers have runnable tasks. It must be positive and no larger than the regular capacity. An unset or equal value reuses the regular buffer. A smaller value allocates a second event buffer and leaves excess events for subsequent polls. Waiting polls retain the full capacity. As with other numeric runtime settings, values that fail unsigned integer parsing fall back to the default.

Leave `RUSTFS_RUNTIME_MAX_IO_EVENTS_PER_BUSY_TICK` unset in normal deployments. A smaller batch can require more polls to drain a burst. Before applying an override, compare the same binary with the setting unset and set under representative load. Record GET and PUT p99, throughput, CPU and RSS. The global queue gauge omits runnable tasks on worker-local queues, so a low reading alone cannot establish that the runtime has spare capacity. Remove the override and restart to restore the shared buffer.

### Linux transparent huge pages

Linux RustFS binaries disable transparent huge pages for mimalloc by default. This reduces resident memory when reclaimable allocations occupy only part of a huge page. Check `THP_enabled` in `/proc/<pid>/status` and `AnonHugePages` in `/proc/<pid>/smaps_rollup` to verify the running process. Both values should be zero with the default. The Linux binary uses mimalloc's default purge delay (1000 ms with the bundled version) so recently freed pages can be reused between requests. Set `MIMALLOC_PURGE_DELAY` before startup to override the delay in milliseconds. Use `0` to restore immediate purging if the workload needs earlier memory return.

### Idle reclaim

With `RUSTFS_ALLOCATOR_RECLAIM_ENABLED=true` (the default), the first sample runs after one full `RUSTFS_ALLOCATOR_RECLAIM_INTERVAL_SECS` period. Each sample checks request, delete-tail, scanner, heal, EC and GET-buffer activity. An active sample clears the idle streak. The default of three consecutive idle samples (`RUSTFS_ALLOCATOR_RECLAIM_IDLE_INTERVALS=3`) at 30 seconds each allows the first collection after about 90 seconds. A delayed sample counts once. The next period starts after sampling or collection finishes. Check the activity gauges, skipped reasons and idle streak when interpreting a capture.

On the multi-threaded server runtime, Tokio can hand off scheduling while mimalloc collects the calling thread's heap and checks shared arenas. The handoff needs available blocking capacity. If all blocking threads are occupied, collection still runs on the calling worker. Other tasks on that worker may have to wait until it returns. The reclaim success counter does not establish that every worker heap was collected or that RSS decreased. Cancellation stops future samples. A collection already in progress runs to completion.

To assess the effect of an upgrade, keep the busy limit unset on both versions. Reproduce a burst after a quiet interval with the same blocking-pool load on each version. Record when collection actually ran relative to the first request, and compare the first second of the burst separately from the whole run. Use the [ABBA drift check](hotpath-warp-ab-runbook.md#gate) before attributing a difference to the upgrade.

## Isolate the retaining path

Compare the same upload ID and part number overwritten repeatedly with new upload IDs and parts. Test UploadPart without completion, complete cycles, abort, disconnect, timeout and slow storage separately. Compare TLS and plaintext only at matched workload and throughput. Correlate background activity rather than disabling durability or checksums.

A live-heap leak requires evidence that allocations stay reachable or unfreed after their owner should finish. Stable live allocations with growing committed/RSS point toward allocator retention or fragmentation. Growth tracking metadata cardinality or background queues needs a bounded-state investigation. Accept stable caches and explain their bounds; do not require every byte of RSS to disappear after idle.

Verify any fix with the same workload, failure paths and idle window. Preserve S3 part/checksum semantics, cancellation cleanup, commit fencing, write quorum and durability. Raising memory limits or reducing concurrency can be a diagnostic control, but does not prove a leak is fixed.
