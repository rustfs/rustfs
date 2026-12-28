# S3 Express append-reset evidence

Use this test hook only with an isolated S3Chaos CHAOS-01 deployment. It actively exercises the storage heal path, adds I/O to writes and assumes exclusive use of one local erasure set with four drives. An incomplete or ambiguous observation must fail the run.

Build the server with `cargo build --locked --bin rustfs --features e2e-test-hooks`. Normal builds have no observer. On a fresh test cluster where this binary is the only reader and writer, enable `RUSTFS_SHARD_INTEGRITY_WRITE=true` and `RUSTFS_SHARD_INTEGRITY_FLEET_CONFIRMED=true` before the first write. Never attest compatibility on an unverified fleet.

Create an empty, private directory owned by the server user with mode 0700. Set `RUSTFS_EXPRESS_CHAOS_TRACE_DIR` to its absolute path on both the server and the colocated runner. Its last path component must equal the configured Spot node ID. Use a new directory for every suite run. Keep it outside all data volumes. The runner requires read access. Do not expose this directory over HTTP.

Set `RUSTFS_EXPRESS_APPEND_OBSERVE_CMD="python3 /absolute/path/to/scripts/express_append_observe.py"` in the runner. The runner supplies `S3CHAOS_NODE`, `S3CHAOS_BUCKET` and `S3CHAOS_KEY`. The hook observes the two S3Chaos keys under `chaos01/run-<uuid>` in a dedicated directory bucket. Missing or duplicated events, an incorrect prefix byte count, nonce reuse, unknown attempts, stale identities, a mismatched checkpoint or residual staging shards invalidate the observation.

The gateway records a failed request body read after a partial prefix. Each successful seal records the SHA-256 fingerprint of the nonce only. During the retry the server runs a deep heal scan against the original immutable physical segment. The scan must verify integrity and drive coverage, even if the healthy segment requires no repair. Following the third publication the observer reloads the durable checkpoint and inventories physical attempts and the four local staging trees. The final ETag and committed attempt order come from that checkpoint. The client independently checks the wire response, readback, ranges, history and cleanup receipts.

Run `python3 -B -m unittest discover -s scripts -p test_express_append_observe.py` and `cargo test --locked -p rustfs --lib --features e2e-test-hooks -- append_reset_ chaos_heal:: chaos_staging::`. After artifact validation, collect the private evidence, stop the test services and destroy the dedicated fixture. Remove the trace variable or use a normal build to disable the hook.
