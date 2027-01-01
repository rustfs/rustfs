# Two-Factor Authentication

Use this guide when changing the Console login flow, V5 account security controls or the `AssumeRole` gate. Operators can inspect enrollment with `rc admin account mfa status local`. Administrator actions on a named user are a separate permission boundary.

**Source of truth:** `crates/iam/src/mfa/` (`record.rs` `MAX_FAILED_ATTEMPTS`, `totp.rs` `TOTP_SKEW_STEPS`, `challenge.rs` `CHALLENGE_TTL_SECONDS`, `recovery.rs` `RECOVERY_CODE_COUNT` / `RECOVERY_CODE_ENTROPY_BITS`), `crates/credentials/src/credentials.rs` (root credential `OnceLock`), `crates/iam/src/root_credentials.rs` (`token_signing_key`), `rustfs/src/admin/route_policy.rs` (`CredentialOnly` routes).

## What is protected

TOTP gates session minting: the `AssumeRole` call that turns a long-term credential into a short-lived STS session. That is the only interactive login RustFS has; the Console holds nothing but an STS session, obtained by signing an `AssumeRole` request with the access key the user typed.

When an identity has an active enrollment:

```text
access key + secret key
        │
        ▼
Begin the V5 MFA challenge on the management listener (signed)
        │  required: true
        ▼
POST /  Action=AssumeRole
        SerialNumber=<challenge>
        TokenCode=<6-digit TOTP | recovery code>
        │
        ▼
STS credentials, with the claim  x-rustfs-mfa-verified: true
```

Without a `TokenCode`, `AssumeRole` fails with `AccessDenied` and a message carrying the `MultiFactorAuthRequired` marker. Clients match on that marker to prompt for a code rather than reporting a failed login; the password was accepted. `SerialNumber` and `TokenCode` are `AssumeRole`'s own parameters, so an SDK or script authenticates the same way the Console does, with no RustFS-specific protocol.

## What is deliberately not protected

| Boundary | Rationale |
| --- | --- |
| A request signed directly with a long-term access key is not gated. | Gating it would break every script, SDK client, and `rc` invocation the moment a human enabled 2FA on their own account, and it would add no protection: whoever holds the secret key already has full access and never needs to mint a session. AWS draws the same line: MFA gates `AssumeRole` and is enforced for API calls through the `aws:MultiFactorAuthPresent` policy condition, not by refusing signed requests. |
| OIDC and Keystone sessions are not gated. | Those identities are authenticated by their provider; a RustFS-side enrollment would not be consulted at login and would give a false impression of protection. `CallerIdentity` reports such sessions as `FederatedIdentity` and refuses enrollment. |
| Service-account credentials cannot manage their parent's factor. | A machine credential must not be able to take over the human identity it was minted from. |
| Sessions restricted by a session policy cannot manage their parent's factor. | A session minted by `AssumeRole` with a `Policy` parameter is a delegated subset of the parent's rights and must not enroll, replace, or disable the parent's factor. `CallerIdentity` reports such sessions as `RestrictedSession` and refuses enrollment; a plain unrestricted Console session is unaffected. |

Consequence to state plainly: 2FA raises the cost of a stolen password; it does not contain a stolen secret key. Because in RustFS the password is the S3 secret key (below), those are the same string, so 2FA protects the console login path against credential reuse and phishing, and API access can only be constrained through policy. The `aws:MultiFactorAuthPresent` condition key is `true` for temporary STS sessions carrying the verified `x-rustfs-mfa-verified` claim and `false` for anonymous, long-term-key, service-account, OIDC, and Keystone callers, so an operator can require or deny actions with a policy condition such as `"Bool": {"aws:MultiFactorAuthPresent": "true"}`. Because RustFS always emits `"false"` for callers without a verified session claim, `Null` condition checks on this key behave differently from AWS IAM, where the key is absent for long-term credentials.

## Password reality: there is no password hash

RustFS is an S3 server. SigV4 requires the server to know the secret key itself to recompute a request signature, so secret keys cannot be hashed, here or in any S3-compatible implementation. The "password" a user types into the Console is their S3 secret key.

| Protection | Mechanism |
| --- | --- |
| At rest | `RUSTFS_IAM_MASTER_KEY` + `encrypt_stream_io` (Argon2id -> AES-GCM / ChaCha20-Poly1305) |
| Length floor | `is_secret_key_valid` (`SECRET_KEY_MIN_LEN`) |
| Maximum length | No credential-specific maximum; request and import resource limits still apply. |
| Rotation | `rc admin account passwd`, requiring the current secret |
| Session cleanup | Every STS session minted from the identity is revoked on rotation |

For regular IAM users, the secret and its STS generation change in the same storage write. A node checks that generation against shared storage when using a session; it rejects the session if it cannot read the parent. A session created before generation tracking remains usable with its unversioned parent until rotation. An unchanged-secret user upsert preserves the generation.

Upgrade all nodes that serve credentials before relying on this check. Older binaries do not enforce it on lookup. Independent site-replication receivers do not receive a regular user's session generation in the STS replication payload; a receiver with a versioned parent rejects that unbound session. Obtain a new session at the destination site in that case.

Custom IAM user and service-account secret keys require at least eight UTF-8 bytes. The complete value is used for signing; it is not truncated, pre-hashed, or Unicode-normalized. Automatically generated service-account secret keys remain 40 bytes long.

Before using service-account secret keys longer than 40 bytes, upgrade the site-replication receivers that may need to create those accounts. A receiver that still enforces the old creation limit can reject a new account even when the source created it successfully. Loading an existing identity and updating an existing service account use different paths and do not imply that account creation is supported.

Do not import IAM snapshots containing these long service-account secrets into a version that still enforces the 40-byte creation limit. Such versions can delete an existing same-name account before rejecting its replacement. Keep snapshots suitable for the target version when planning a rollback.

## At-rest protection is mandatory for TOTP secrets

The TOTP secret is sufficient to mint valid codes. Enrollment requires `RUSTFS_IAM_MASTER_KEY` so the server can encrypt that secret at rest. Existing identities can remain readable for compatibility. Check the master-key configuration before enabling enrollment. Never record enrollment material in client logs.

## Root credentials cannot be changed at runtime

The root identity comes from `RUSTFS_ACCESS_KEY` / `RUSTFS_SECRET_KEY` and lands in a process-wide `OnceLock` (`crates/credentials/src/credentials.rs`). It cannot be rotated while the server runs, and the account surface reports this as `credentials_source: "env"` with `mutable.password: false`.

The root secret key feeds three things, so rotating it at runtime would invalidate every session cluster-wide and break node-to-node authentication:

1. STS session token signing (`root_credentials::token_signing_key`): every live session in the cluster is HMAC-signed with it.
2. The internode RPC secret (`derive_rpc_secret`), unless `RUSTFS_RPC_SECRET` or `RUSTFS_RPC_SECRET_FILE` is set.
3. Legacy IAM at-rest decryption for blobs migrated from MinIO.

Making root mutable is separate work with those three couplings as prerequisites. Operational recommendation: treat root as a bootstrap identity and create a built-in IAM user with the `consoleAdmin` policy for day-to-day administration; that identity has a working password change and full 2FA support.

## Rate limiting, replay and expiry

| Control | Value | Where / why |
| --- | --- | --- |
| Failed attempts before lockout | 5 (`MAX_FAILED_ATTEMPTS`) | `crates/iam/src/mfa/record.rs` |
| First lockout | 15 minutes, doubling per further run | `record.rs` |
| Lockout ceiling | 1 hour | A sustained attack cannot deny the owner indefinitely. |
| TOTP clock skew | +/-1 step, +/-30s (`TOTP_SKEW_STEPS`) | Three codes valid at once, no more. |
| TOTP replay | Consumed time step is a high-water mark; `step <= last_used` is refused | Closes the ~90s window a captured code would otherwise have. |
| Recovery code replay | `used_at` stamp, single use | |
| Login challenge TTL | 5 minutes (`CHALLENGE_TTL_SECONDS`) | |
| Pending enrollment TTL | 10 minutes | An abandoned enrollment leaves no usable secret. |

A wrong code, a replayed code, and a malformed code are indistinguishable on the wire: all three return `AccessDenied` with the same message. The distinction survives only in the audit trail, so an operator can tell a guessing attempt from a replay without an attacker learning that a captured code was genuine. The lockout is stored in the record and updated under an optimistic compare-and-set, so it holds across the cluster rather than per node.

## Storage

```text
.rustfs.sys/config/mfa/<access-key>/totp.json     (encrypted with the IAM master key)
```

A sibling of `config/iam/`, not a child: the IAM cache loader walks the whole `config/iam/` tree on startup and buckets what it finds by first path segment, so a new prefix under there would be swept into that walk for no benefit.

Records are not cached. Every verification reads from the store, because a cache would need cluster-wide invalidation to keep the replay mark and the lockout counter honest, and getting that wrong reopens exactly the holes this design closes. Verifications are rare enough that the read is not worth optimising. Writes are read-modify-write under an `If-Match` precondition with bounded retries, the same optimistic scheme the IAM lazy-rewrite path uses; it degrades to a retry rather than to a distributed lock a crashed node would have to time out.

## Login challenges are stateless

A challenge is `HMAC-SHA256(root_secret, "rustfs-mfa-challenge:v1" ‖ access_key ‖ issued_at)`, base64url-encoded with its payload. A node-local TTL cache (the way the OIDC flow stores PKCE verifiers) works for OIDC because the whole round trip returns to the node that started it; a second factor behind a load balancer without session affinity would issue the challenge on one node and receive the code on another. The challenge is not what makes the exchange single-use; the consumed TOTP time step is.

## Authorization model

| V5 action or client command | Gate |
| --- | --- |
| `rc admin account info` | possession of the credential |
| `rc admin account passwd` | credential + knowledge of the current secret |
| `rc admin account mfa status` | possession of the credential |
| `rc admin account mfa enroll` | credential, and the credential kind must be mutable (not a service account, federated session, table storage session, or session-policy-restricted session); with a factor already active, also a valid code from it and the account password |
| `rc admin account mfa activate` | credential + a valid code from the pending secret |
| `rc admin account mfa disable` | credential + a valid code and the account password |
| `rc admin account mfa recovery-codes` | credential + a valid code |
| `beginMfaChallenge` | possession of the credential |
| `rc admin user mfa status` | `admin:GetUser` |
| `rc admin user mfa reset` | `admin:EnableUser` |
| `rc admin user passwd` | `admin:CreateUser` |

Eligible callers need no explicit Allow to rotate their password or manage their MFA. A matching Deny on `admin:ChangeOwnPassword` or `admin:CreateUser` blocks self-rotation (including via `add-user`); a Deny on `admin:ManageOwnMFA` blocks enrollment, activation, disabling and recovery-code replacement. The checks use the signing credential, including its applicable session policy. Administrative reset routes still require their ordinary admin permission and also honor the self-service deny when targeting the caller's own identity. Allowing a self-service action grants no authority over another identity.

Password changes and disabling MFA require a proof-of-knowledge step because a signature only proves a credential was used. The Console signs with a short-lived session, so without it a hijacked browser tab could rewrite the account's credentials or strip its second factor; requiring the password makes disabling the factor as hard as the thing the factor protects. Starting a new enrollment on an identity whose factor is already active requires the same two proofs (`code` and `current_secret_key`): confirming the new secret replaces the active factor and its recovery codes, so starting a replacement without step-up would let a hijacked session displace the owner's authenticator.

For account recovery, `rc admin user mfa reset` clears another identity's factor, for a user who lost both their authenticator and their recovery codes. It is gated on `admin:EnableUser` rather than a bespoke action because that capability can already re-enable a disabled account, and anyone who can do that can already take the identity over. The record is deleted outright rather than disabled, so no stale lockout counter survives to block the user's next enrollment. The acting administrator is recorded in the audit entry.

## Recovery codes

Ten codes (`RECOVERY_CODE_COUNT`), `XXXX-XXXX-XXXX-XXXX-XXXX`, 100 bits of uniform randomness each (`RECOVERY_CODE_ENTROPY_BITS`), in a Crockford base32 alphabet with `I`, `L`, `O` and `U` removed so a handwritten code cannot be ambiguous.

Stored as domain-separated SHA-256 digests, not a password KDF. With 100 bits of uniform randomness there is no dictionary to try and no human-chosen pattern to exploit, so the attacks a slow KDF defends against do not apply, while a memory-hard KDF would have to run once per stored code on every verification attempt, turning each guess into an attacker-controlled multiple of that cost. This is the standard treatment for high-entropy bearer tokens, and the same reasoning is why there is no per-code salt.

Codes are returned in plaintext exactly once. Activation always replaces the set: reusing a previous one would leave codes valid for a secret they were never issued against. Disabling clears them, so no live bypass survives a factor the user believes is gone.

## Audit

Two `EventName` variants carry the whole surface:

| Event | Covers |
| --- | --- |
| `iam:Identity:CredentialChanged` | Password rotation, enrollment, activation, disable, recovery-code regeneration, administrative reset. |
| `iam:Identity:AuthChallenge` | Challenge issuance and second-factor verification. |

The per-operation detail lives in `api.name` and the `iamOperation` tag, which is what a SIEM filters on. The enum is coarse because `EventName::mask()` gives every variant its own bit in a `u64`; splitting these per operation needs `mask()` widened first.

Redaction: no secret key, TOTP secret, provisioning URI, submitted code, or recovery code enters an audit entry, not even hashed, and not on the failure paths where the submitted value would be the most tempting thing to record. Failures are described by a closed set of static strings (`AccountAuditFailure`), so no caller-supplied bytes can reach a log target through this module.

## Known limitations

| Limitation | Status |
| --- | --- |
| 2FA does not gate direct SigV4 access. | Design boundary (above). Require MFA in policy with the `aws:MultiFactorAuthPresent` condition key; direct long-term-key requests evaluate it as `false`. Because the key is always emitted, `Null` checks on it differ from AWS IAM. |
| Root cannot rotate its own credentials at runtime. | Design boundary (above); three couplings must be broken first. |
| GHSA-m77q-r63m-pj89 is unaffected. | STS session tokens are signed with the root secret key, so anyone holding it can still forge a session token, including one carrying `x-rustfs-mfa-verified`. A dedicated STS signing key closes this; tracked separately. |
| Username changes are not supported for anyone. | The access key is the primary key for policy mappings, group membership, service-account parents, and bucket-policy principals. A rename is a migration that orphans service accounts and silently breaks bucket-policy ARNs; `mutable.username` is `false` for every identity. |
