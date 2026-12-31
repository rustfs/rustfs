# Decommission Validation

This helper covers a practical decommission smoke flow against a disposable multi-pool cluster that is already running and reachable via `mc`.

## What It Covers

- Versioned object rewrite
- Multipart object rewrite
- Delete-marker preservation
- Object-lock bucket readability after decommission
- Admin decommission start/status/cancel command flow

## What It Does Not Cover Automatically

- Remote tier object migration
- Lifecycle-expired object skipping
- Replication target side-effects
- Cross-node failure injection during decommission

Those scenarios still need cluster-specific setup and should be verified manually after the smoke flow passes.

## Prerequisites

- `mc` installed and configured with an alias that points to the cluster's S3 endpoint
- curl with `--aws-sigv4` support, jq and Python 3 for RustFS management requests
- A disposable cluster with at least two pools
- A pool cmdline string that matches the admin API input, for example:
  `http://server{5...8}/disk{1...4}`

Set `DECOM_ADMIN_ENDPOINT` to the RustFS management URL before running the admin commands. The S3 alias supplies credentials and remains the target for object operations. For a MinIO deployment, select `DECOM_ADMIN_API=mc` explicitly.

The helper matches the exact pool command line against `endpointSetHash` across all pages of the V5 operations inventory. It uses the snapshot ETag for admission and the selected decommission ETag for cancellation. Supply a pool command line for both operations. Save the printed request ID. If a response is lost, inspect status before submitting another operation.

## Recommended Flow

1. Prepare data:
   `./scripts/test/decommission_validation.sh prepare <alias>`
2. Start decommission:
   `./scripts/test/decommission_validation.sh start <alias> '<pool-cmdline>'`
3. Wait for completion:
   `./scripts/test/decommission_validation.sh wait <alias> '<pool-cmdline>' 900`
4. Verify readable data and version listings:
   `./scripts/test/decommission_validation.sh verify <alias>`

## Optional Cancel Check

1. Start decommission on a disposable pool.
2. Run:
   `./scripts/test/decommission_validation.sh cancel <alias> '<pool-cmdline>'`
3. Confirm status shows `canceled=true` and not `complete=true`.

## Manual Extension For Tiered Objects

If the cluster already has a configured remote tier and ILM transition rule:

1. Upload an object that matches the transition rule.
2. Wait until the object is transitioned remotely.
3. Run the decommission flow above.
4. Confirm:
   - the object is still readable after decommission
   - decommission completes without a `FAILED` or `CANCELLED` state
   - no residual object/version remains on the source pool
