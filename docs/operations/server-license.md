# Buy and install a RustFS server license

A paid subscription covers one RustFS deployment, including every node and pool in it. Community builds remain usable without a paid license. The server license is independent of the credentials used by an agent to connect to RustFS Connect.

## Before checkout

Use a version of RustFS and the RustFS CLI (`rc`) that supports server licenses. On standalone and distributed servers, Admin API v5 needs an explicit [management listener setting](../architecture/readiness-matrix.md#management-listener-migration). If `RUSTFS_ADMIN_LEGACY_ON_S3` is unset, v5 is disabled. Set it to `true` to keep legacy admin clients working on S3 during migration or `false` for separate management only. Check the management address, TLS and firewall rules before restarting the nodes. The license import itself does not require a restart.

Use an authenticated alias and the HTTPS **management** address of any node or the cluster proxy. For an existing alias, replace `prod` and the example URL below. For an environment alias set `RC_ADMIN_ENDPOINT_prod` alongside `RC_HOST_prod`. Confirm that `GetServerLicense` and `ImportServerLicense` are both advertised before buying. The account needs `admin:ServerInfo` to inspect the deployment and `admin:ConfigUpdate` to install a license.

```bash
rc alias migrate prod --admin-endpoint https://admin.example.com
rc admin capabilities prod
rc admin license show prod
```

Copy the **Deployment ID**. This is the cluster UUID. Do not use a node ID, an alias or a Connect organization ID. Compare the **Trusted key ID** with the signing key ID under **My licenses** in Connect. Resolve any mismatch or `UNCONFIGURED` status before purchase.

## Purchase

1. Open [My licenses](https://connect.rustfs.com/buy). New customers can [register with an email address](https://connect.rustfs.com/register), follow the verification link, set a password and name their organization. Existing customers can sign in by email or with a linked GitHub account.
2. Select the organization that will own the subscription. An owner or admin enters the deployment ID and continues to Stripe to review the price and renewal terms.
3. Wait for payment confirmation. You can close the page and return via the email. An open checkout can be resumed. A pending payment can take longer than the return from Stripe.
4. Under **My licenses**, choose **Download file** or **Copy signed link** for the target deployment. Treat both as private. The link lasts up to five minutes and never past the paid period.

## Install once

Run one of the following commands on any node or an admin workstation. For a downloaded file, substitute the exact filename from Connect.

```bash
rc admin license import prod ./rustfs.license
```

For a signed HTTPS link, run the command below and paste the link on a single line. Press Enter. This keeps the link out of the shell history and command arguments.

```bash
rc admin license import prod -
```

For automation, pipe the URL or file bytes to standard input. The CLI also accepts a quoted URL argument where the process list is private.

```bash
printf '%s\n' "$SIGNED_LICENSE_URL" | rc admin license import prod -
rc admin license import prod "$SIGNED_LICENSE_URL"
```

The CLI fetches the file itself, without redirects or cluster credentials. It reads `GET /rustfs/admin/v5/serverLicense` and imports the signed token as JSON through `POST /rustfs/admin/v5/serverLicense:import`. The v5 capability names are `GetServerLicense` and `ImportServerLicense`. If a write is interrupted, check the installed license before retrying. The node verifies the signature, issuer, server feature, time interval and deployment binding before storing the license in shared cluster configuration. The maximum file size is 64 KiB. Importing the same valid file again is safe.

## Confirm and renew

```bash
rc admin license show prod --json
```

Look for `data.status` equal to `ACTIVE`, the expected deployment and license IDs, and `data.expiresAt` in UTC. The receiving node updates after the shared write succeeds. Other nodes reload on startup and poll about every 30 seconds. They check once a second within a minute of the cached expiry. Allow time for propagation and verify each node before the previous grant expires. Inspecting a node also refreshes its status from shared storage.

Keep node clocks synchronized. If a peer sees a renewal before its start time, it keeps using the verified grant in memory until the renewal starts or the old grant expires, whichever comes first. A storage timeout also leaves that cache intact. Neither case extends the signed period. A restarted node needs to read the installed grant from shared storage.

Use **Manage billing** in Connect to manage the subscription. After renewal, download and import the new license before the old one expires. An earlier expiry or a change of organization during an active period is rejected. Refunds and cancellations can stop new downloads. A previously installed offline file remains valid until its signed expiry.

| Status or error | What to check |
| --- | --- |
| `UNCONFIGURED` | Check the server trust configuration and provider on every node. |
| `MISSING` | No server license is installed. Check the deployment ID before importing. |
| `NOT_YET_VALID` or `EXPIRED` | Check the node's UTC clock and download the latest paid period. |
| Download failed | Generate a new link or download the file in Connect. |
| Import rejected | Check the alias, IAM permissions, deployment ID, trusted key ID, validity and current installed period. Keep the file intact. |
| Service unavailable | Check cluster quorum, the signing key and the installed license. Do not edit internal storage objects. |

## Operator configuration

Distributors can pin `RUSTFS_SERVER_LICENSE_PUBLIC_KEY` when building RustFS. Without a build pin the built-in provider reads this variable at runtime. Use the same 32-byte Ed25519 verification key encoded as unpadded base64url on every node. Obtain it through a trusted release channel. The key ID is the lowercase SHA-256 hex digest of the raw public key. Never give the signing seed to a server or client. The public key differs from the RSA key used for legacy licenses.

The built-in provider checks the paid grant for `rustfs.server` in builds that enforce the `license` feature. Community builds can inspect and install a signed license without changing their existing storage access rules. A custom license provider retains its own policy. Maintain a stable trust key for the lifetime of installed grants and plan any key migration with the distributor before replacing it.
