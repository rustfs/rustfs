# Internode msgpack/JSON convergence runbook

**Use this when:** operating or changing the staged retirement of the JSON compatibility fields on internode gRPC metadata RPCs, deciding whether a fleet may enable `RUSTFS_INTERNODE_RPC_MSGPACK_ONLY`, or adding a new `*_bin` proto field.
**Source of truth:** `crates/config/src/constants/internode.rs` (`ENV_INTERNODE_RPC_MSGPACK_ONLY`, `ENV_INTERNODE_RPC_MSGPACK_ONLY_FLEET_CONFIRMED`, `ENV_INTERNODE_RPC_MSGPACK_PEER_CAPABILITY` and their compile-time default-off asserts; `ENV_INTERNODE_RPC_INLINE_DATA_BINARY` and its default-on assert), `crates/protos/src/node.proto` (`*_bin` fields), `decode_msgpack_or_json` in `rustfs/src/storage/rpc/node_service/disk.rs` (server side) and `crates/ecstore/src/cluster/rpc/remote_disk.rs` (client side), `crates/io-metrics/src/internode_metrics.rs` (counters).

This is a cross-version change and proceeds by observation-gated stages, never in one step. The one default-on exception, inline-data renames to proven peers ([Inline-data renames](#inline-data-renames)), has its own single-env rollback.

## Background

Internode RPCs dual-encode each metadata value as a msgpack binary field (`*_bin`, for example `file_info_bin`) and a JSON compatibility string (for example `file_info`). Decoders prefer `_bin` and fall back to JSON only when `_bin` is empty. The dual-write costs bandwidth and CPU; before the JSON fields can be dropped, the fallback branch must be proven unused across the fleet, otherwise a mixed-version rolling upgrade could read an emptied field.

## Observation counters

| Counter | Labels | Increments when |
| --- | --- | --- |
| `rustfs_system_network_internode_msgpack_json_decode_total` | `direction`, `message`, `codec` | a msgpack or JSON decode succeeded |
| `rustfs_system_network_internode_msgpack_json_fallback_total` | `direction`, `message` | a decode fell back to JSON because `_bin` was empty |
| `rustfs_system_network_internode_msgpack_json_decode_error_total` | `direction`, `message`, `codec` | either codec failed to decode (`codec` = the failed codec) |
| `rustfs_system_network_internode_msgpack_send_decisions_total` | `decision`, `reason` | an eligible RPC selected `msgpack_only` or `dual_write`; reasons are fixed to `manual_fleet`, `peer_capable`, `peer_unknown`, `peer_revoked`, or `not_requested`. With the three msgpack-only flags unset, every `peer_capable`, `peer_unknown` or `peer_revoked` decision comes from an inline-data rename |

`direction="request"` is a server decoding a peer's request (`node_service/disk.rs`); `direction="response"` is a client decoding a peer's response (`cluster/rpc/remote_disk.rs`), including the list-level `ReadMultiple` / `BatchReadVersion` fallbacks. `message` is the value name (`FileInfo`, `RawFileInfo`, `ReadMultipleResp`, ...).

Gate query template, run over the whole observation window (adjust `[30d]`):

```promql
sum by (direction, message, codec) (increase(<counter>[30d]))
```

| Counter | Required reading | Meaning of a violation |
| --- | --- | --- |
| `..._decode_total` | every convergence-ready `{direction, message}` has a non-zero `codec="msgpack"` series | no traffic, a counter reset, or scrape gaps make the gate inconclusive, not passed |
| `..._fallback_total` | `0` for every series | some peer still sends an empty `_bin` (old node, or a sender that does not fill `_bin`); investigate the labels |
| `..._decode_error_total` | `0` for every series | `codec="msgpack"`: corrupt or incompatible `_bin` bytes; `codec="json"`: corrupt legacy fallback. Either blocks convergence and rollback confidence |

Standing alerts (keep enabled through every stage):

```yaml
- alert: InternodeMsgpackJsonFallback
  expr: sum by (direction, message) (increase(rustfs_system_network_internode_msgpack_json_fallback_total[15m])) > 0
  for: 5m
  labels: { severity: warning }
  annotations:
    summary: "Internode RPC fell back to JSON decode ({{ $labels.direction }}/{{ $labels.message }})"
    description: "A peer sent an empty msgpack _bin payload. Do NOT advance msgpack-only convergence while this fires."
- alert: InternodeMsgpackJsonDecodeError
  expr: sum by (direction, message, codec) (increase(rustfs_system_network_internode_msgpack_json_decode_error_total[15m])) > 0
  for: 5m
  labels: { severity: warning }
  annotations:
    summary: "Internode RPC msgpack/JSON decode failed ({{ $labels.direction }}/{{ $labels.message }}/{{ $labels.codec }})"
    description: "A peer sent an undecodable msgpack or JSON compatibility payload. Do NOT advance msgpack-only convergence while this fires."
```

## Field → peer-decoder audit

Stage 1 may only empty a JSON field whose peer decodes `_bin` first. Any `*_bin` field not listed here must be mapped to a confirmed `_bin`-first peer decoder before it joins the convergence set.

Convergence-ready:

| Direction | Message / field | Peer decoder |
| --- | --- | --- |
| request | `WriteMetadata.file_info` | `FileInfo` (`node_service/disk.rs`) |
| request | `UpdateMetadata.file_info` | `FileInfo` |
| request | `UpdateMetadata.opts` | `UpdateMetadataOpts` |
| request | `RenameData.file_info` | `FileInfo` |
| request | `ReadMultiple.read_multiple_req` | `ReadMultipleReq` |
| request | `BatchReadVersion.batch_read_version_req` | `BatchReadVersionReq` |
| request | `Read*.opts` | `ReadOptions` |
| request | `DeleteVersions.versions` | binary-list-driven `FileInfoVersions` batch |
| request | `DeleteVersions.opts` | named-map `DeleteOptions` |
| response | `ReadVersion.file_info` | `FileInfo` (`cluster/rpc/remote_disk.rs`) |
| response | `ReadXL.raw_file_info` | `RawFileInfo` |
| response | `RenameData.rename_data_resp` | `RenameDataResp` |
| response | `ReadMultiple` response list | per-item plus list fallback |
| response | `BatchReadVersion` response list | per-item plus list fallback |

Single-version delete fields retain dual-write until their own observation window establishes fleet-wide readiness.

| Direction | Message / field | Status |
| --- | --- | --- |
| request | `DeleteVersion.file_info` (`FileInfo`) | `_bin` present; dual-write; converge after its own window |
| request | `DeleteVersion.opts` (`DeleteOptions`) | same |

`DeleteVersions` receivers select the binary list whenever `versions_bin` contains entries. That list supplies the batch length and every decoded item, including requests whose JSON `versions` list is empty or has a different length. Empty or corrupt binary items reject the complete request before disk mutation. A request with an empty binary list uses the legacy JSON list and its length. Options retain their independent binary-first decoder. The sender captures the codec policy once per complete batch. Default mode emits both lists and both option encodings. Setting both `RUSTFS_INTERNODE_RPC_MSGPACK_ONLY=true` and `RUSTFS_INTERNODE_RPC_MSGPACK_ONLY_FLEET_CONFIRMED=true` emits the binary list and named-map options, with empty JSON fields. Before confirming the fleet, deploy the corrected binary-list-driven receiver to every destination and verify the observation counters and binary-only deletion results. Rolling upgrades and rollback to a receiver that traverses the JSON list require JSON compatibility mode before replacing nodes. These fields remain in the protobuf schema for older peers.

User-object recoverable deletion uses `RecoverDeleteTransaction` and guarded mutation messages with their existing binary payloads. Measure those operations with transaction preparation, commit, rollback and cleanup stages. The `DeleteVersions` codec comparison covers the legacy/internal batch RPC and its consumers.

`DeleteVersions` binary-only sending uses the explicit fleet-confirmation gate. In per-peer capability mode, batch deletion emits both JSON and binary fields. The generic peer capability proof covers the other eligible request families; binary-list-driven deletion additionally requires the corrected batch receiver on every destination.

Still JSON-only:

| Direction | Message / field | Note |
| --- | --- | --- |
| response | `DeleteVersion.raw_file_info` | proto has no `_bin`; needs an additive proto field before it can converge |

## Stage 0 — Observe

Run the fleet with the three msgpack-only flags at their default (`false`) for at least one full observation window and evaluate the three gate rows above. All three must hold before Stage 1. Inline-data renames to proven peers already send msgpack only at this stage; that does not change what the fallback and decode-error rows measure, because receivers decode and count every request the same way.

## Stage 1 — Stop writing JSON (env-gated)

Flag semantics are defined in `crates/config/src/constants/internode.rs`; the three msgpack-only flags default off. `RUSTFS_INTERNODE_RPC_MSGPACK_ONLY=true` requests msgpack-only, and JSON stops only when either fleet confirmation is true or the peer-capability gate is true and the exact current peer boot epoch plus physical connection generation has an authenticated capability proof. Unknown, unsupported, revoked, stale, or reconnecting peers continue dual-write. Decoders keep the JSON fallback in every state.

1. Rehearse `request-only`: `RUSTFS_INTERNODE_RPC_MSGPACK_ONLY=true`, `..._FLEET_CONFIRMED=false`. Metadata behaviour is unchanged (still dual-write) and safe with old peers; inline-data renames keep their default per-peer behaviour. Any fallback or decode-error increment still blocks.
2. Canary: set both flags `true` on one node, restart that node only, and watch the fallback and decode-error counters for a soak period with real internode traffic.
3. Fleet: if the counters stay zero, enable both flags fleet-wide with a rolling restart.
4. Rollback: set either flag to `false` (or unset it) and restart; no wire format changed, so rollback is immediate. Inline-data renames return to their own default; also set `RUSTFS_INTERNODE_RPC_INLINE_DATA_BINARY=false` to restore the dual write for every request.

An alternative per-peer canary keeps `RUSTFS_INTERNODE_RPC_MSGPACK_ONLY_FLEET_CONFIRMED=false`, sets `RUSTFS_INTERNODE_RPC_MSGPACK_ONLY=true` and `RUSTFS_INTERNODE_RPC_MSGPACK_PEER_CAPABILITY=true`, and confirms `reason="peer_capable"` only for proved peers while every `peer_unknown` or `peer_revoked` decision remains `dual_write`. Enable this mode only when one client HTTP/2 connection has stable affinity to one RustFS peer process; an L7 proxy that routes streams from one connection to different backend versions invalidates the connection-generation proof. A connection-generation change may rebuild one request as dual-write only when the retained local guard proves rejection before the first payload frame; remote status text, a dispatched request, or an ordinary transport error never authorizes that compatibility retry. Disable either the base request flag or peer-capability flag to roll back immediately.

The benchmark driver pins these operator states as dry-run phases (`request-only`, `canary`, `after`), with dual-write baselines around them (`before`, `rollback`); the baselines also set `RUSTFS_INTERNODE_RPC_INLINE_DATA_BINARY=false`, so they measure the dual write for every request rather than Stage 0 as operators run it. See [internode-grpc-benchmark-runbook.md](internode-grpc-benchmark-runbook.md).

### Inline-data renames

One request family does not wait for these flags: a `RenameData` request (including its incarnation, quota-fence, pool-metadata and multipart variants) whose `FileInfo` carries a non-empty inline data buffer. JSON encodes inline data as a decimal byte array, about 3.6 wire bytes per data byte, beside its msgpack copy, so for inline objects of tens of KiB and more it is most of the internode PUT traffic. While `RUSTFS_INTERNODE_RPC_INLINE_DATA_BINARY` is `true` (the default), such a request omits `file_info` whenever the destination holds the same authenticated per-peer proof described above for the exact current boot epoch and connection generation, with the same pre-dispatch guard and one local dual-write retry. Without that proof it dual-writes exactly as before. Metadata-only renames and every other request family keep the flag-gated behaviour.

- **Proof.** Receivers that carry the `msgpack-compat-manifest-v1` capability return it, bound to their boot epoch, on authenticated responses. Until a response on the current connection generation has carried it, the sender dual-writes. Any authenticated RPC asks for the proof while none is current, so after a peer restart or reconnect it normally arrives before the first inline-data rename. Released versions that predate the proof never return it and always receive both encodings.
- **Affinity.** The precondition of the per-peer mode above (the alternative canary with `RUSTFS_INTERNODE_RPC_MSGPACK_PEER_CAPABILITY=true`) applies here too, and now by default: the per-peer mode asks the operator to assert it, while this family assumes it in every deployment. One client HTTP/2 connection must reach one RustFS peer process. Behind an L7 proxy that routes streams of one connection to different backends, a proof from an upgraded backend could be applied to a request served by a backend that reads only JSON (before 1.0.0-beta.9). That receiver rejects the empty `file_info` instead of writing the object without its data; the rename on that drive fails like any other drive error, so the PUT succeeds only if the remaining drives reach write quorum and otherwise fails with a write-quorum error. The proof stays current after such a rejection, so the renames routed to that backend keep failing while the routing persists. Set `RUSTFS_INTERNODE_RPC_INLINE_DATA_BINARY=false` on the sending nodes of deployments without that affinity.
- **Metrics.** Without the proof the decision is `dual_write` with reason `peer_unknown` (unproven, reconnecting, or a peer that never proves) or `peer_revoked`, instead of `not_requested`; with it the decision is `msgpack_only` with reason `peer_capable`. The counter has no payload label. With the three msgpack-only flags unset, every `peer_capable`, `peer_unknown` or `peer_revoked` decision comes from an inline-data rename; with the per-peer mode on, the operator has already asserted affinity for every family. So in the per-peer evidence gate below `peer_capable > 0` no longer shows by itself that the per-peer mode is active; the verifier's `not_requested` check still does, because metadata RPCs on a candidate without the gate record `not_requested`.
- **Affinity failure signature.** The decision counter cannot show a broken affinity: it is labelled by sending node, not by destination, and the sender correctly recorded `peer_capable` for the backend that proved. The rejection is the error a receiver before 1.0.0-beta.9 returns for an empty `file_info`, `decode FileInfo failed`. With default logging it appears when heal retries the object (`Heal object rename failed` on the healing node, with the destination endpoint and that error); with `RUSTFS_ISSUE3031_DIAG_ENABLE=true` the PUT path also logs the per-drive error. PUTs fail with write-quorum errors once too many drives reject. The fallback and decode-error counters stay at zero, because that receiver predates them.
- **Rollback.** Set `RUSTFS_INTERNODE_RPC_INLINE_DATA_BINARY=false` and restart: inline-data renames dual-write again and record `not_requested`, unless the operator enabled the per-peer mode above, which then also covers them. `RUSTFS_INTERNODE_RPC_MSGPACK_ONLY=true` with `RUSTFS_INTERNODE_RPC_MSGPACK_ONLY_FLEET_CONFIRMED=true` takes precedence over the switch and sends every eligible request msgpack only. The switch is read once per process and applies only to the node that sets it. Receivers and persisted data are unchanged, so no other step is needed.

### Per-peer mixed-version evidence gate

The per-peer gate is not qualified by a successful command transcript alone. Record three ordered four-node measurement phases: `mixed-old-peer` (three candidate nodes and one previous-version node), `all-new` (four candidate nodes), and `rollback-old-peer` (replace one candidate with the previous-version image and verify readback). Every candidate node uses `MSGPACK_ONLY=true`, `MSGPACK_PEER_CAPABILITY=true`, and `MSGPACK_ONLY_FLEET_CONFIRMED=false`; previous-version nodes use all three false. Each phase must run real PUT/GET/metadata traffic and retain the exact candidate/baseline revisions, topology, timestamps, workload result, environment, and raw Prometheus HTTP API JSON.

Assign one unique `msgpack-<32-hex>` cluster ID for this run, set `OTEL_RESOURCE_ATTRIBUTES=rustfs.cluster.id=<id>` on every node, and retain the collector’s resource-to-telemetry conversion so Prometheus exposes `rustfs_cluster_id`. Capture these PromQL vectors over each non-overlapping phase window and store the complete HTTP API response, not extracted numbers:

```promql
sum by (decision, reason) (increase(rustfs_system_network_internode_msgpack_send_decisions_total{rustfs_cluster_id="$CLUSTER_ID"}[$WINDOW]))
sum(increase(rustfs_system_network_internode_msgpack_json_fallback_total{rustfs_cluster_id="$CLUSTER_ID"}[$WINDOW])) or vector(0)
sum(increase(rustfs_system_network_internode_msgpack_json_decode_error_total{rustfs_cluster_id="$CLUSTER_ID"}[$WINDOW])) or vector(0)
(sum(increase(rustfs_system_network_internode_operation_errors_total{rustfs_cluster_id="$CLUSTER_ID",backend="grpc",operation!="grpc_read_version"}[$WINDOW])) or vector(0)) + (sum(increase(rustfs_system_network_internode_operation_classified_errors_total{rustfs_cluster_id="$CLUSTER_ID",backend="grpc",operation="grpc_read_version",classification!="remote_response"}[$WINDOW])) or vector(0))
```

Build a schema-1 manifest with `scope="internode-msgpack-peer-canary"`, `source_revision`, `baseline_revision`, `stable_connection_affinity=true`, `max_metric_lag_secs`, `cluster_id`, an `images` path to sanitized image inspections, and the three phase records. Each phase records integer `start_unix`/`end_unix`, exact topology counts plus a `node1..node4` revision map, the new/old node environment maps, the exact four PromQL strings with a window equal to the phase duration, an `images` path to the verified per-node image ID/revision map, a relative workload JSON path, and relative paths for `decisions`, `fallback`, `decode_errors`, and `rpc_errors`. The workload artifact records `status`, a non-zero integer `requests`, and `rollback_readback` (true only for `rollback-old-peer`). Validate without rewriting raw evidence:

```bash
python3 scripts/check_internode_msgpack_peer_canary.py \
  --manifest /path/to/evidence/manifest.json \
  --out /path/to/evidence/verification.json
```

The verifier rejects reused/escaping/overwritten artifacts, duplicate or non-exact decision labels, labeled scalar queries, mismatched PromQL windows, wrong per-node revisions, missing peer-capable traffic, missing mixed/rollback dual-write traffic, manual-fleet or not-requested leakage, failed workload/readback, non-zero fallback/decode/gRPC transport-or-protocol errors, stale timestamps, invalid topology, and candidate/baseline identity reuse. The gRPC error query checks every operation except `grpc_read_version` through the total error counter. Read-version uses its classified counter and excludes only `remote_response`, because a successful gRPC exchange can carry an expected application-level disk response; `grpc_status` and `response_decode` still block the gate. TCP/HTTP operation outcomes remain outside this msgpack gRPC compatibility gate and the workload's zero-error contract remains independently enforced. The workload artifact binds its raw benchmark `summary.csv` by relative path and SHA-256; rollback also records equal source/download content hashes. Verifier output includes SHA-256 receipts for every raw query, workload, and summary artifact. Passing this gate is compatibility evidence only; production soak and ABBA performance drift gates remain separate.

Use the orchestration runner to create the isolated Compose project, execute the three phases, preserve a known object across node2 rollback, capture the four raw Prometheus responses, build the manifest, and invoke the verifier. Without `--execute` it prints a redacted plan and makes no external changes. The runner verifies distinct immutable image IDs and full `vcs-ref` or OCI revision labels against the requested revisions, pins Compose to those IDs, and checks each running container’s image and telemetry identity in every phase. If an image backend omits both recognized labels from `image inspect`, the runner queries `image history` by the already resolved immutable image ID and accepts only a canonical 40-hex revision from the newest matching `LABEL` instruction; an existing mismatched config label never falls back. Images without matching full revision evidence are rejected. It records whether each sanitized identity receipt came from config labels or immutable history without retaining container credentials or unrelated history. Execution refuses an existing Compose project/volume set and removes its isolated containers and volumes on exit unless `--keep-up` is explicit.

```bash
scripts/run_internode_msgpack_peer_canary.sh \
  --candidate-image rustfs/rustfs:candidate \
  --baseline-image rustfs/rustfs:previous \
  --candidate-revision <40-hex-candidate-commit> \
  --baseline-revision <40-hex-previous-commit> \
  --prometheus-query-url http://127.0.0.1:9090/api/v1/query \
  --out-dir /path/to/evidence \
  --execute
```

The runner requires Docker Compose, AWS CLI, curl, Warp through `run_object_batch_bench.sh`, Python, the four-node local cluster compose file, prebuilt candidate/baseline images, and an already reachable Prometheus/OTLP pipeline. It never builds, pulls, or starts observability images implicitly. Execution rejects reused Compose resources or a non-empty evidence directory and performs a Prometheus vector preflight before starting the cluster. The workload summary must contain only successful zero-error rows with parseable request rates; the rollback phase must read byte-identical object data written before the version replacement.

## Stage 2 — Remove the proto JSON fields

Only after Stage 1 has been stable fleet-wide for a full window with the counters still zero.

1. Mark the retired text fields `reserved` in `crates/protos/src/node.proto` (never reuse field numbers) and delete the JSON read-fallback branches.
2. This is a hard wire-format change: it requires the mixed-version upgrade rehearsal (four-node scripts) to pass and cannot be rolled back by env alone.

## Rollback matrix

| Stage | Wire format broken? | Rollback |
| --- | --- | --- |
| 0 Observe | no | n/a for the msgpack-only flags (metrics only); inline-data renames: set `RUSTFS_INTERNODE_RPC_INLINE_DATA_BINARY=false` and restart |
| 1 msgpack-only send | no | unset the base request flag, or unset the selected fleet/peer gate, and restart; inline-data renames as in Stage 0 |
| 2 remove fields | yes | redeploy the prior release; field numbers stay `reserved` |

## Related

- Transport and codec observability landed in `feat(internode): optimize gRPC transport (#4337)`.
