# Show purchased support in RustFS Console

A support subscription covers one deployment, including all its nodes and pools. The signed file records the service plan and its paid period. Importing it, renewing it or letting it expire never changes S3 access, available features or storage capacity.

Private editions can enforce their own feature and capacity limits through the existing license provider and Permitry. Keep that license and any legacy AppAuth settings in place. The support file is separate from those licenses and from a Connect agent's credentials.

## Before checkout

Use a version of RustFS and the RustFS CLI (`rc`) that supports service credentials. On standalone and distributed servers, Admin API v5 needs an explicit [management listener setting](../architecture/readiness-matrix.md#management-listener-migration). If `RUSTFS_ADMIN_LEGACY_ON_S3` is unset, v5 is disabled. Set it to `true` to keep legacy admin clients working on S3 during migration or `false` for separate management only. Check the management address, TLS and firewall rules before restarting the nodes. The credential import itself does not require a restart.

Use an authenticated alias and the HTTPS **management** address of any node or the cluster proxy. For an existing alias, replace `prod` and the example URL below. For an environment alias set `RC_ADMIN_ENDPOINT_prod` alongside `RC_HOST_prod`. Confirm that `GetServerLicense` and `ImportServerLicense` are both advertised before buying. In a distributed cluster, v5 advertises the methods only when every peer confirms support. If a node is offline or on an older release, restore the cluster and recheck discovery before importing. The account needs `admin:ServerInfo` to inspect the deployment and `admin:ConfigUpdate` to install a credential.

```bash
rc alias migrate prod --admin-endpoint https://admin.example.com
rc admin capabilities prod
rc admin license show prod
```

Copy the **Deployment ID**. This is the cluster UUID. Do not use a node ID, an alias or a Connect organization ID. Compare the **Trusted key ID** with the signing key ID under **My services** in Connect. Resolve any mismatch or `UNCONFIGURED` status before purchase.

## Purchase

1. Open [My services](https://connect.rustfs.com/buy). New customers can [register with an email address](https://connect.rustfs.com/register), follow the verification link, set a password and name their organization. Existing customers can sign in by email or with a linked GitHub account.
2. Select the organization that will own the subscription. An owner or admin enters the deployment ID and continues to Stripe to review the price and renewal terms.
3. Wait for payment confirmation. You can close the page and return via the email. An open checkout can be resumed. A pending payment can take longer than the return from Stripe.
4. Under **My services**, choose **Download file** or **Copy signed link** for the target deployment. Treat both as private. The link lasts up to five minutes and never past the paid period.

## Import the service period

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

The CLI fetches the file without redirects or cluster credentials. The maximum file size is 64 KiB. The node checks the signature, issuer, audience, time interval and deployment ID before writing a separate record in shared cluster configuration. Repeating the same valid import is safe.

## Confirm and renew

```bash
rc admin license show prod --json
```

Open **License** in Console or check `data.status` for `ACTIVE`, `data.planCode` for the plan and `data.startsAt` and `data.expiresAt` for the paid period in UTC. The start of the billing period can precede payment. A credential becomes active at its issue time and expires at the end of the paid period.

Imports require namespace locks on every node so two renewals cannot overwrite a newer period with an older one. If a node runs with `RUSTFS_LOCK_ENABLED=false`, v5 omits `ImportServerLicense` and a direct import returns HTTP 503. You can still inspect the stored period. This check does not change S3 access.

Every node reads the shared record on demand. The two Admin API v5 operations are `GET /rustfs/admin/v5/serverLicense` and `POST /rustfs/admin/v5/serverLicense:import`. If an import is interrupted, read the status before retrying. Startup and object requests do not load the service record or contact Connect.

Use **Manage billing** in Connect to manage the subscription. On renewal, download and import the new file. A different file must have a later expiry, a new ID and an issue time no earlier than the installed one. The organization cannot change while the current period is unexpired. Refunds and cancellations can stop new downloads. The local display reflects the last imported file until its signed expiry. Check Connect for the current billing status.

| Status or error | What to check |
| --- | --- |
| `UNCONFIGURED` | Configure the trusted service verification key on every node. |
| `MISSING` | No support credential is installed. Check the deployment ID before importing. |
| `NOT_YET_VALID` or `EXPIRED` | Check the node's clock and download the latest paid period. |
| Download failed | Generate a new link or download the file in Connect. |
| Import rejected | Check the alias, IAM permissions, deployment ID, trusted key ID, validity and current installed period. Keep the file intact. |
| Service unavailable | Check cluster quorum, the verification key and the installed file. Do not edit internal storage objects. |

## Operator configuration

Distributors can pin `RUSTFS_SERVER_LICENSE_PUBLIC_KEY` when building RustFS. Without a build pin the admin endpoint reads this variable at runtime. Use the same 32-byte Ed25519 verification key encoded as unpadded base64url on every node. Obtain it through a trusted release channel. The key ID is the lowercase SHA-256 hex digest of the raw public key. Never give the signing seed to a server or client. The public key differs from the RSA key used for legacy licenses.

The service file is an Ed25519-signed JWT with type `rustfs-service-credential+jwt`, issuer `https://connect.rustfs.com` and audience `rustfs.support`. It contains no feature grants or capacity limits. Maintain a stable trust key for the lifetime of installed credentials and plan any key migration with the distributor before replacing it.
