# Replication outbound transport

**Use this when:** a bucket-replication or site-replication target rejects, corrupts, or silently transforms uploads from RustFS, or you need to know which integrity headers RustFS sends to a remote target and how to change them.
**Source of truth:** `crates/ecstore/src/bucket/remote_s3_client.rs` (`replication_request_checksum_calculation`), `crates/ecstore/src/bucket/bucket_target_sys.rs` (`TargetClient::put_object`, `PutObjectOptions::header`), `crates/ecstore/src/bucket/replication/replication_resyncer.rs` (`verify_single_part_replica`).

## What a replication PUT carries by default

- A plain signed body with an exact `Content-Length`. The SDK does not add a streaming trailer checksum, so the body is never wrapped in `aws-chunked` framing (rustfs#6853: a target that does not decode that framing stored the frames verbatim while RustFS recorded COMPLETED).
- For a single-part object, the checksum the source object was uploaded with, forwarded as its `x-amz-checksum-<algorithm>` header (the value the source verified on upload). A multipart replica is rebuilt through CreateMultipartUpload/UploadPart and carries no object-level checksum header. Managed-SSE objects forward none.
- On a PUT that carries Object Lock parameters and no forwarded checksum: `Content-MD5` derived from the source ETag, or an SDK CRC32 checksum when the ETag is not the MD5 of the wire bytes (rustfs#7082).
- The source ETag, mtime and version id on `x-rustfs-source-*` headers (with `x-minio-source-*` twins), and the Object Lock mode, retain-until date and legal hold of the source version when present.
- After the PUT, the target's ETag is compared with the source ETag when both are plain single-part MD5s and the source is unencrypted; a mismatch fails the replication instead of reporting a corrupted replica as COMPLETED. A managed-SSE (SSE-S3 / SSE-KMS) or SSE-C source is not audited this way: old SSE-S3 and SSE-KMS versions can have keyed fingerprints, new SSE-S3 writes have content MD5s, and a target can return its own ETag. See `docs/operations/encrypted-etags.md`. Managed-SSE sources also forward no checksum (above), so a target that transforms their payload is not detected; an SSE-C ciphertext passthrough keeps its HEAD-back evidence audit.

## Target classes and their known requirements

| Target behavior | Effect on RustFS replication | Detected by |
| --- | --- | --- |
| Rejects or mis-stores `aws-chunked` bodies (SeaweedFS 3.97) | Handled by the plain-payload default above. | Outbound target matrix, `RejectAwsChunked` mode |
| Requires `Content-MD5` or `x-amz-checksum-*` on a PutObject with Object Lock parameters (AWS S3, MinIO, Impossible Cloud, most compatible stores) | Satisfied: a locked single PUT carries `Content-MD5` derived from the source ETag (plaintext objects whose ETag is the MD5 of the wire bytes) or an SDK CRC32 checksum (multipart-layout ETags, managed SSE, SSE-C passthrough — this one is an `aws-chunked` trailer, so a target that also rejects that framing cannot take such objects). Releases before this fix (`1.0.0-rc.5`) need `RUSTFS_REPLICATION_STREAMING_CHECKSUMS=true` as a workaround. | Outbound target matrix, `RequireChecksumWithObjectLock` mode |
| Stores `x-amz-checksum-*` from a PutObject and returns it on `HEAD ?ChecksumMode=ENABLED` (AWS S3, Wasabi, RustFS) | Satisfied for single-part objects: the replica answers with the source's checksum. Before this fix (`1.0.0-rc.5`) the checksum left the source as `x-amz-meta-<algorithm>` user metadata and no replica carried it (rustfs/backlog#2340). | Outbound target matrix, `Checksummed` shape |
| Mints its own version ids (AWS S3, Wasabi, Impossible Cloud) | Data lands, and later mutations converge through the target-version ledger: the id the target assigned is recorded on the source version (internal key `replication-target-version-<arn>`) and version deletes, tag and Object Lock updates address it (tag/retention/legal-hold through the metadata-only APIs, never a re-PUT). A replica the ledger does not name (written before the ledger existed, or a PUT whose response was lost) is located by exact key + ETag, minus the candidates other generations of the key already claim; an ambiguous remainder is refused with a one-hour backoff (`replication_purge_replica_unresolved`). An encrypted source whose ETag the target does not report is matched by size and write time instead, and only a unique match is adopted (`docs/operations/encrypted-etags.md`). `NoSuchVersion` on a version-addressed DELETE counts as purged. See rustfs/backlog#2340, rustfs/backlog#2085 and `docs/operations/replication-check.md` (VersionFidelity). | `replication-check`, outbound target matrix, `MintOwnVersionIds` mode (also models Wasabi's 404 `NoSuchVersion` on unknown ids); `matrix_mint_own_version_ids_encrypted_redrive_does_not_duplicate` for SSE-S3 on an ETag-computing target |
| Ignores `x-rustfs-source-etag` / `x-minio-source-etag` and reports the MD5 of the received plaintext as the ETag (AWS S3, generic S3 services) | Plaintext single-part replicas are verified against the source ETag. Encrypted sources skip the comparison (see above). In `1.0.2`, the first release with encrypted-ETag fingerprints, every single-part SSE-S3 object (and SSE-KMS where the target does not echo `aws:kms`) failed with `replica etag mismatch` and was retried indefinitely; the only workaround there is `RUSTFS_REPLICATION_REPLICA_ETAG_VERIFY=false`, which disables the check for every object. RustFS and MinIO targets adopt the source ETag and were not affected. | Outbound target matrix, `ComputesOwnEtags` mode, `SseS3` shape |
| Returns an ETag that is not the content MD5 without announcing SSE | Every single-part object fails ETag verification. Set `RUSTFS_REPLICATION_REPLICA_ETAG_VERIFY=false`. | Replication status FAILED with `replica etag mismatch` |

## Expired Object Lock retention

If a target explicitly rejects a version because its retain-until date has passed, RustFS records `FAILED` for that target and stops automatic retries for the same retention deadline. RustFS preserves the source retention and legal hold and continues replication to other eligible targets. A new retention deadline, a replacement destination under the same target ARN, or an explicit bucket replication resync makes the version eligible for another attempt.

## Environment knobs

| Variable | Default | Meaning |
| --- | --- | --- |
| `RUSTFS_REPLICATION_STREAMING_CHECKSUMS` | unset (plain payloads) | `true` or `1` restores SDK trailer checksums (`RequestChecksumCalculation::WhenSupported`). Every streaming upload is then `aws-chunked` with an `x-amz-trailer`, except a single-part PUT that forwards the source's `x-amz-checksum-*` header, which is sent plain so the target does not receive a second algorithm; use only when every target decodes that framing. |
| `RUSTFS_REPLICATION_REPLICA_ETAG_VERIFY` | enabled | `false` or `0` disables the post-PUT ETag comparison for targets whose 32-hex ETags are legitimately not the content MD5. |
| `RUSTFS_REPLICATION_REQUEST_TIMEOUT_SECS` | `60` | SDK operation budget for replication requests, including retries; also the response deadline after an upload finishes sending its body. Values outside `1..=86400` fall back to the default. |
| `RUSTFS_REPLICATION_COMPLETE_TIMEOUT_SECS` | `900` | Independent operation budget for multipart completion, including a target that sends keepalive whitespace without completing. Values outside `1..=86400` fall back to the default. |
| `RUSTFS_REPLICATION_MIN_TRANSFER_RATE_BYTES_PER_SEC` | `1048576` | Rate used to calculate upload transmission headroom. Zero falls back to the default; positive values are accepted. This is a timeout calculation, not a bandwidth throttle. |
| `RUSTFS_REPLICATION_MAX_UPLOADS_PER_ENDPOINT` | unset (adaptive, at most 500) | Most object versions each node uploads at once to one remote endpoint (scheme, host and port; host case, a default port and a path do not matter), shared by every bucket and target on that endpoint. Below it the number adapts to the link, see "Targets behind a slow link". A slot covers one object version's whole upload, including all its multipart parts. Further uploads wait for a slot before they open the source object or send any request, so a waiting upload holds no lock on the source object and the wait does not count against any request's operation budget. Waiting uploads do not hold the replication workers, so targets on other endpoints keep replicating; only when 100,000 operations wait for the same endpoints do workers wait as well. `0` turns the limit off and leaves uploads bounded only by the replication workers. A value that is not a non-negative integer (for example `abc` or `-1`) is logged once and treated as unset. Helm: `config.rustfs.replication.max_uploads_per_endpoint`. |

These settings are read by the RustFS process that owns the replication target, at client build time; restart the server after changing them.

PUT and UploadPart use an operation budget of the request timeout plus `ceil(body_bytes / minimum_transfer_rate) * max_attempts` seconds. The current retry policy allows three attempts; the separate response deadline still starts after each upload finishes sending. Multipart completion uses its own completion budget. These defaults apply to every replication target class, including custom S3-compatible endpoints; increase them when a supported target needs longer to acknowledge a request.

### Targets behind a slow link

The upload budget assumes each upload moves at least about `minimum_transfer_rate / max_attempts` bytes per second (about 341 KiB/s by default). The fixed request timeout lowers that for smaller objects: about 152 KiB/s for a 16 MiB object, 57 KiB/s for 4 MiB and 17 KiB/s for 1 MiB. Concurrent uploads share the node's uplink, so with too many in flight over a slow link each one falls below that rate and fails at its deadline, and the partial transfer is wasted. The SDK also abandons an upload whose connection takes nothing of its body for 20 seconds (`ThroughputBelowMinimum`). RustFS raises this from the SDK's 5 seconds, because on a slow link the kernel can pause for longer than that while the send buffer drains.

Each node therefore adapts the number of uploads to each endpoint to the rate they reach. It starts at 4 and compares, every 5 seconds, the rate per upload with the rate that the most demanding running upload needs:

| Rate per upload | Effect |
| --- | --- |
| Below 1.25 times the needed rate for 10 seconds, or at once if an upload ran out of its budget | The number is lowered to where each upload should reach twice the needed rate. If that does not make the uploads faster, the earlier number is restored and kept for 60 seconds. |
| 1.25 to 3 times, uploads waiting | A higher number is tried. It is kept if the total rate rises with it, otherwise the earlier number is restored and kept for 60 seconds. When a higher number could bring the uploads close to the needed rate, one more upload is added shortly before a running one ends, and the number rises only if the others keep their rate. |
| 3 times or more, uploads waiting | The number rises, at most doubling. |
| 1.25 times or more, or not known because the bodies leave at once, but an upload ran out of its budget | The target itself does not keep up. The number is halved and does not rise for 60 seconds. |
| An upload starts that needs more than each upload got in the last 5 seconds | The number is lowered within a second to where each upload should reach twice the new needed rate. |

Objects small enough to leave at once show no rate. While uploads of such objects wait, the number doubles up to once per second, each time after as many uploads as the current number have finished within a third of their budget. A target that does not answer therefore gets no more uploads. Neither do attempts that find the object already in place raise the number, so a resync that finds mostly existing replicas checks about 4 objects at a time per node. After a start, a node reaches 128 concurrent uploads of small objects within about 5 seconds. The number is kept in memory and starts from 4 again after a restart.

The number counts uploads, not bytes. When a queue of objects too small to show a rate turns into many large ones at once, the first of those can start together under a number that suited the small ones and miss their deadlines over a slow link. They are retried, and the number comes down. If that happens often, set the bound described below.

Lowering is logged at `info` level with the event `replication_upload_limit_changed`, the endpoint and both numbers; raising is logged at `debug` level. The limit is per node and not shared, but nodes that replicate over one uplink each see the rate that the others leave them. Uploads to a target with a replication bandwidth limit are slow by request: their rate does not count as evidence about the link, and they raise the number only while they finish within a third of their budget.

Set `RUSTFS_REPLICATION_MAX_UPLOADS_PER_ENDPOINT` to a positive number to bound the uploads from above, for example to leave room on the uplink or to protect a small target. The number still adapts below that bound, so it is not a way to fix it. A low bound limits the object rate to the endpoint: each object costs about two round trips, so at most about `bound / (2 * round_trip_time)` objects per second replicate to it from each node.

Set it to `0` to turn the limit off. Each node then uploads up to 100 object versions under 128 MiB at once, and 10 larger ones (`WORKER_AUTO_DEFAULT`, `LARGE_WORKER_COUNT` and `MIN_LARGE_OBJ_SIZE` in `crates/replication/src/runtime.rs`). A backlog fits its budgets only if the node's uplink carries that many uploads at the rates above: about 240 Mbit/s for objects just under 128 MiB, 125 Mbit/s for 16 MiB objects, 48 Mbit/s for 4 MiB objects and 14 Mbit/s for 1 MiB objects. Below that the uploads fail in rounds, and each failed version stays `FAILED` until a retry delivers it: the retry journal replays such failures one at a time, and the scanner queues them again on a later cycle.

A failed upload does not by itself mark the target offline: a network-class failure (timeout, dispatch failure, refused or reset connection) marks the target offline only when the target also fails the health check (`HeadBucket` within 3 seconds) that the heartbeat uses. That check crosses the same link as the uploads. With the limit turned off it can itself take longer than 3 seconds over a saturated link, and the reachable target is then offline until a check succeeds again (retried every 2 seconds while a target is offline); every version a worker picks up in that window is skipped and reported `FAILED`.

If the source host itself shapes its uplink, for example with `tc htb` or `tc tbf`, give the shaped class a queue that serves connections fairly, such as `fq_codel` or `sfq`. With a single FIFO there, a long-lived connection sends in much larger packets than a new one and can take more than ten times its bandwidth, so new uploads can miss their deadlines even when only a few run at once. RustFS retries them, at the cost of time and of the bytes already sent. Neither the adaptive number nor a bound prevents this.

No number of uploads helps when a single upload cannot reach its needed rate, for example one large part over an uplink below 341 KiB/s. Lower `RUSTFS_REPLICATION_MIN_TRANSFER_RATE_BYTES_PER_SEC` then, which lengthens every upload budget and lowers the needed rates that the adaptation aims for.

### Remote tier transport timeouts

Remote tier S3-compatible clients use separate transport budgets. These settings do not change bucket or site replication clients.

| Variable | Default | Meaning |
| --- | --- | --- |
| `RUSTFS_TIER_REMOTE_CONNECT_TIMEOUT_SECS` | `10` | Maximum time to establish the remote tier TCP connection. |
| `RUSTFS_TIER_REMOTE_REQUEST_TIMEOUT_SECS` | `86400` | Maximum time for a remote tier request to reach response headers. The long default preserves large transition-upload headroom. |
| `RUSTFS_TIER_REMOTE_RESPONSE_BODY_IDLE_TIMEOUT_SECS` | `60` | Maximum time without a non-empty response-body chunk. Empty HTTP/2 frames do not count as progress. |

All three values must be positive integers. Zero fails tier client initialization instead of silently disabling the boundary. An invalid integer is logged and falls back to the default; very large values are accepted and provide a correspondingly long effective budget. The values are read when the tier client is built; recreate or reload the tier configuration after changing them.

## Before changing any of this

Follow the SOP in `docs/postmortems/2026-09-03-replication-checksum-default-regression.md`: inventory the target-side rules the current default satisfies, run the outbound target matrix, and document any new knob here in the same PR.
