# Heal scheduler failure diagnostics

**Use this when:** a heal task keeps failing or retrying and you need the bucket, object and version it belongs to, or you are correlating a scheduler failure with the keyed storage repair event.
**Source of truth:** `crates/heal/src/heal/manager/scheduler.rs` (`EVENT_HEAL_SCHEDULER_STATE`) and `crates/heal/src/heal/storage.rs` (`EVENT_HEAL_STORAGE_REPAIR_OP`). The recovery procedures that consume the same evidence are in [delete-transaction-recovery.md](delete-transaction-recovery.md) and [mrf-responsibilities.md](mrf-responsibilities.md).

## Event shape

Every dispatched heal task emits `event=heal_scheduler_state` on target `rustfs::heal::manager`, component `heal`, subsystem `manager`. The stable fields are:

| Field | Meaning |
|---|---|
| `task_id` | The heal task. A task is one admission of a request; retries keep the same task and bump `retry_attempt`. |
| `heal_type` | The task kind: `object`, `metadata`, `ec_decode`, `delete_marker_purge`, `bucket`, `prefix`, `erasure_set`, or `cluster`. |
| `set` | The pool/set metric label the task runs against. |
| `bucket`, `object`, `version_id` | The key the task belongs to. Per-key tasks fill all three; `bucket` and `prefix` tasks fill only `bucket`; `erasure_set` and `cluster` tasks leave them empty. `version_id` is the debug rendering of an optional version (`Some("…")` or `None`). |
| `state` | The transition; see the table below. |
| `retry_attempt` | Present on `task_retrying`: the attempt number after this failure. |
| `error` / `detail` | The failure text on `task_failed` / `verification_unavailable`. |

## States and levels

| `state` | Level | When |
|---|---|---|
| `task_started`, `task_completed`, `task_rescanning` | `debug` | Lifecycle only; aggregate counts are the operator signal, not per-entry lines. |
| `task_retrying` | `warn` for aggregate kinds, `debug` for per-key kinds | The task will be retried. Per-key retries stay at `debug` so a large MRF or read-repair loop cannot amplify into per-object `warn` lines. |
| `task_failed` | `error` unless suppressed | The final failure. Suppressed to `debug` when the error is a `slow_down` from the scanner source, or when the legacy delete-recovery ambiguity gate has already logged this key within its 15-minute window. |
| `blocked_delete_generation_conflict` | `error` | A committed delete conflicts with the live object generation; it carries `bucket`, `object` and `transaction` instead of `heal_type`/`set`. |
| `blocked_delete_legacy_ambiguous` | `error` unless suppressed | Delete recovery found ambiguous legacy residue requiring operator inspection; carries `task_id`, `heal_type`, `set`, `bucket`, `object`, `version_id` and `error`, and is suppressed to `debug` when the legacy delete-recovery ambiguity gate has already logged the key within its 15-minute window (such as from `heal_storage_repair_op`). Durable MRF partial-write responsibilities park in `blocked_delete_legacy_ambiguous` and stop re-dispatching until operator `recheck` or restart. |
| `verification_unavailable` | `warn` | The attempt finished without independent verification; the task is not treated as repaired. |

A `task_failed` line being absent is **not** proof that the task succeeded: it may have been suppressed, or the task may still be retrying.

## Correlating a scheduler failure to a key

1. Take `bucket`, `object` and `version_id` from the `task_failed` (or `task_retrying`) line, and note the task's `heal_type`.
2. Search the same time window for `event=heal_storage_repair_op` on target `rustfs::heal::storage` with `result=failed` and the same `bucket`/`object`/`version_id`. That event is emitted across ordinary, incarnation-fenced, replacement, and MRF object repair paths, including inner `DeleteRecoveryLegacyAmbiguous` verdicts.
3. If the scheduler line is absent because the failure was suppressed, the keyed storage event or the task status endpoint is the remaining evidence. Do not infer success from the missing scheduler line.
4. For an aggregate task (`cluster`, `erasure_set`), the scheduler line has no key; use the task's status and the per-disk/object events to locate the failure.

The same `bucket`/`object`/`version_id` fields are emitted by both events deliberately, so a join on those fields works without a separate task-to-key lookup. This is the correlation the reporters in #9554 and #9669 were missing when only `task_id`, `heal_type` and `set` were available.

## Limits

- These are logs, not a metrics contract. Their presence depends on the configured log level and on the suppression rules above.
- Per-key failures of MRF, scanner, read-repair and autoheal admissions can be numerous; aggregate them before treating the rate as a defect, and use `rustfs diagnose` for offline bundles (see [log-diagnose.md](log-diagnose.md)).
- The keyed storage event covers the object repair path. A failure before that path (admission, lock, quorum) may appear only on the scheduler event and the task status.
