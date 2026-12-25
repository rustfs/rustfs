# Internode RPC secret

RustFS servers of one cluster authenticate the calls between them with a shared secret. A server signs with one value, the signing secret. It verifies against the signing secret and, when one is configured, against a second value, the accept-only secret. A server never signs with its accept-only secret.

Accepting two values is what makes it possible to change the value that servers sign with without downtime: every server first accepts the new value, then every server signs with it. In the last step every server stops accepting the old value. That step has a condition, described under "Replacing the secret".

One path does not accept two values. Where a server is started with an external peer stream provider, which needs a build with the `internode-transport` feature, the key of an external stream is derived from the signing secret alone. Two servers whose signing secrets differ derive different keys for the same stream until every server has switched, so a provider that authenticates the stream with that key cannot do so between them. A server without such a provider is not affected.

## Sources

The secrets are resolved once per process. A server does not read them again while it runs, so a changed file or variable takes effect at the next start.

| Order | Source | Signing secret | Accept-only secret |
|---|---|---|---|
| 1 | `RUSTFS_RPC_SECRET_FILE` (path of the RPC secret file) | from the file | from the file, optional |
| 2 | `RUSTFS_RPC_SECRET` | the value, trimmed | none |
| 3 | Root credentials | derived from the access key and secret key | none |

- When `RUSTFS_RPC_SECRET_FILE` is set, the file is the only source. `RUSTFS_RPC_SECRET` is ignored, with one notice in the log, and nothing is derived from the root credentials.
- A program that embeds the server and sets the RPC secret in code before the start keeps that secret. The file is then not read.
- When the file is set and is missing, unreadable or invalid, the server refuses to start. This holds for every topology, including a single node. It does not fall back to sources 2 or 3.
- An empty or whitespace-only `RUSTFS_RPC_SECRET_FILE` means not set. Sources 2 and 3 then behave as they did before the file existed.
- The path may be a symlink. A Kubernetes Secret volume mounted as a directory works; a `subPath` mount also works but is never updated by the kubelet.
- `RUSTFS_RPC_SECRET_FILE` is read from the environment only; there is no command-line flag. It differs from `RUSTFS_ACCESS_KEY_FILE` and `RUSTFS_SECRET_KEY_FILE`, whose file holds one raw value and which cannot be combined with the direct setting: this file is JSON, because it carries two values with different roles, and it replaces `RUSTFS_RPC_SECRET` when both are set.

## The RPC secret file

```json
{"version": 1, "signing": "<value>", "accept_only": "<value>", "phase": 1}
```

| Field | Required | Meaning |
|---|---|---|
| `version` | yes | Must be `1`. |
| `signing` | yes | The signing secret. |
| `accept_only` | no | The accept-only secret. Absent or `null` means none. Must differ from `signing`. |
| `phase` | no | A non-negative integer, or `null`. Reserved for whoever writes the file, to record which step of a replacement the file is in. The server checks its type and otherwise ignores it. It is part of version 1 because unknown fields are rejected: a field added later would make servers of an earlier release refuse the file. |

- The file is one UTF-8 JSON object of at most 4096 bytes.
- Any other field, a repeated field, a missing or unsupported `version`, and a value of the wrong type are rejected.
- A secret value is 1 to 128 printable ASCII characters without spaces (`0x21` to `0x7E`) and is not a built-in default credential. It is used exactly as written: a value with surrounding whitespace is rejected, not trimmed.
- There is no minimum length, so that the value a cluster already uses can be written to the file. A random value of 32 characters or more is recommended.

A rejected file is reported by category, with the field and the position where they are known, for example `invalid_schema: not an object with the expected fields at line 1 column 58`, `invalid_value in field signing: value has surrounding whitespace` or `invalid_json: malformed JSON at line 3 column 14`. The categories are `missing`, `unreadable`, `invalid_json`, `invalid_schema`, `unsupported_version` and `invalid_value`. The content of the file is never logged.

## Moving a running cluster onto the file

A server that takes its secret from `RUSTFS_RPC_SECRET` or from the root credentials accepts that one value only. To move a cluster onto the file without rejected calls between servers, write the value the cluster uses now as `signing` in the first file, then restart the servers one at a time with `RUSTFS_RPC_SECRET_FILE` set. The servers keep signing with the same value, and from then on the secret can be replaced through the file.

- `RUSTFS_RPC_SECRET` is used after trimming, so write the trimmed value.
- A value that the file rules reject, such as one with a space, cannot be moved this way. The secret derived from the root credentials is not configured anywhere, so it can only be moved this way if its value is computed first. Otherwise the first file carries a new secret, and every server has to restart onto it together, as for any change of `RUSTFS_RPC_SECRET`.

## Replacing the secret

Every server of the cluster must run a release that reads the RPC secret file before the servers sign with different values. A replacement then takes three files. Roll the first two out to every server, restarting them one at a time, each before writing the next. The third has a condition, described below.

| Step | `signing` | `accept_only` | Effect |
|---|---|---|---|
| 1 | old value | new value | Every server accepts the new value. |
| 2 | new value | old value | Every server signs with the new value and still accepts the old one. |
| 3 | new value | absent | Every server stops accepting the old value. Apply it only under the condition below. |

- Finish a step on every server before starting the next. Otherwise a server can sign with a value that another server does not accept yet, or no longer accepts.

### Before step 3: multipart recovery and abort records

In a cluster with more than one server, a multipart upload whose completion failed and went into recovery, or whose abort did not finish, keeps signed records (recovery and abort certificates) in its staging directory. Each signature in a record was made with the signing secret its server had at the time and is never made again, also when the record is later copied to another disk of the same upload. Once no server accepts that value, the records no longer verify: the upload cannot finish its abort or recovery, its staged parts stay on disk, and deleting its bucket can fail.

Let T be the time at which the last server had restarted with the step 2 file; note it then, for example with `date +%s`. From T on, no server signs with the old value, so only an upload that started before T can hold a record signed with it. Step 3 is safe only when no such upload holds a record on any data directory.

The search below shows such records, but it is not a snapshot. While servers run, an abort or a recovery in progress can copy a record to a data directory that was already searched and remove it from one that was not. A search can therefore show that such records exist, but not that none do, even when it is repeated. The server does not report these records itself.

Do not remove the old value on the result of searches alone. A running cluster offers no way to confirm that no such record exists, so stay in step 2. Searching one stopped server at a time does not change this: the other servers keep moving records. The old value therefore cannot be retired with confidence on a running cluster with more than one server. A cluster can stay in step 2 for as long as needed. Every server keeps accepting the old value until step 3.

Starting another replacement also removes the old value. The file holds one accept-only value, so the step 1 file of the next replacement no longer contains the previous old value. The same condition applies before that file is rolled out, so it limits a second replacement in the same way.

Restarting a server during steps 1 and 2 does not affect these records: every server still accepts the old value, so they still verify.

To search, run this on every server for each of its data directories (the local paths in `RUSTFS_VOLUMES`), as the user the server runs as or as root:

```bash
find <data-dir>/.rustfs.sys/multipart \
  \( -path '*/.mpu-recovery/*/negative.msgpack' -o -path '*/.mpu-recovery/*/ready.msgpack' \
  -o -path '*/.mpu-completions/*/abort-[01].msgpack' -o -path '*/.mpu-completions/*/abort-v2-[01].msgpack' \) -print
```

- A result means that a record exists. No output does not show that none exists, for the reason above.
- Each result is below an upload directory: the path component just before `.mpu-recovery` or `.mpu-completions`, named `<id>x<time>`. The time is in nanoseconds since 1970, so its first ten digits are the seconds that `date +%s` prints. It is the start of the upload, except where the upload takes the modification time of an existing object: an upload created by bucket replication takes that of the source object, and one created by restoring a transitioned object takes that of the object. Such a time can be long before the upload started. Ignore a result only when that time is after T by more than the clocks involved can differ, including the clock of a replication source. Treat a directory without that suffix as started before T.
- A listed record may not depend on the old value, and its upload may already be completed. Treat every record in an upload that started before T as if it depends on the old value.
- Do not delete or move the listed files or their directories by hand.
- `ListMultipartUploads` is not a substitute. It can omit an upload whose abort is unfinished.

The records go away with the staging directory of their upload. It is removed when the upload is aborted, and normally when the upload is completed. An upload that nobody finishes is aborted by the stale-upload cleanup once it is older than `RUSTFS_API_STALE_UPLOADS_EXPIRY` (24 hours by default, counted from the start of the upload); the cleanup runs every `RUSTFS_API_STALE_UPLOADS_CLEANUP_INTERVAL` (6 hours by default). A cleanup that cannot finish tries again at its next run; [scanner runtime controls](scanner-runtime-controls.md) describes what can block it. A later search shows whether records are still present, and nothing more.

## Log lines

| Event | Level | Meaning |
|---|---|---|
| `rpc_secret_file_loaded` | info | The file was loaded at start. Fields: `path`, `accept_only_configured`. |
| `rpc_secret_env_ignored` | warn | `RUSTFS_RPC_SECRET` holds a value that is ignored because the file is set. |
| `rpc_secret_file_rejected` | error | The file cannot be used and the server stops. The message starts with `RPC auth secret resolution failed`. Fields: `path`, `category`. |
