# Site Replication Docker Compose Test

## Purpose

This directory contains a local three-site RustFS site replication check. It is intended to verify the admin site-replication flow against real containers:

- three independent RustFS sites start successfully
- `rc admin replicate add` registers both endpoints for each deployment and configures all three sites
- a bucket and object written to site 1 are replicated to site 2 and site 3
- `rc admin replicate status` can read the resulting site-replication state

The compose file uses named volumes so the test does not require preparing host bind-mount directories.
Because Docker named volumes usually share the same physical device in local desktop environments, this test compose defaults `RUSTFS_UNSAFE_BYPASS_DISK_CHECK=true`. Keep that setting limited to local test and CI environments.

## Files

- `docker-compose.yml`: three RustFS sites, a volume permission helper, and a one-shot setup/check container
- `run-object-flow-check.sh`: host-side upload/download verification for replicated 10 MiB to 100 MiB objects

## Ports

Each container listens on 9000 for S3 and 9001 for management. The test sets `RUSTFS_ADMIN_LEGACY_ON_S3=false` to catch management requests sent to S3. The host publishes management on loopback by default. Set `RUSTFS_MANAGEMENT_HOST_IP` to an explicit private host address if a management client runs on another host. Recreate the containers with `docker compose up -d` after changing the mappings.

Each embedded Console uses the matching site's published S3 port for STS and object requests. For remote browser access, override both browser endpoints and the allowed Console origin separately for each site. Keep the internal deployment addresses for peer traffic.

Default host endpoints:

- Site 1 API: `http://127.0.0.1:9000`
- Site 1 management and Console: `http://127.0.0.1:9001`
- Site 2 API: `http://127.0.0.1:9010`
- Site 2 management and Console: `http://127.0.0.1:9011`
- Site 3 API: `http://127.0.0.1:9020`
- Site 3 management and Console: `http://127.0.0.1:9021`

Default credentials are `rustfsadmin` / `rustfsadmin`. These are for local testing only.

## Run

Set `RUSTFS_SITE_REPL_IMAGE` and `RUSTFS_SITE_REPL_RC_IMAGE` to a matching pair of RustFS and `rc` images that support registering separate S3 and management endpoints. The setup image needs `/bin/sh` and `rc alias set --admin-endpoint`. For the optional lifecycle check, the CLI must also support `rc admin replicate add --replicate-ilm-expiry`. Keep both variables exported for all Compose commands, including cleanup.

From the repository root, with a matching [CLI](https://github.com/rustfs/cli) checkout in `../cli`, build and select both local images:

```bash
docker build -f Dockerfile.source -t rustfs-site-repl-local:latest .
docker build -t rc-site-repl-local:latest ../cli
export RUSTFS_SITE_REPL_IMAGE=rustfs-site-repl-local:latest
export RUSTFS_SITE_REPL_RC_IMAGE=rc-site-repl-local:latest
```

Start the three sites:

```bash
docker compose -f .docker/test/site-replication/docker-compose.yml up
```

For a detached run:

```bash
docker compose -f .docker/test/site-replication/docker-compose.yml up -d
docker compose -f .docker/test/site-replication/docker-compose.yml logs -f site-replication-setup
```

## Test Flow

The compose stack performs these steps:

1. `site-replication-volume-permission-helper` fixes ownership on all named volumes for the RustFS runtime user.
2. `rustfs-site1`, `rustfs-site2`, and `rustfs-site3` start as separate RustFS sites.
3. Health checks wait for `/health/ready` on each S3 listener.
4. The setup container configures each `rc` alias with both internal addresses, for example `http://rustfs-site1:9000` for S3 and `http://rustfs-site1:9001` for management.
5. It lists buckets over S3 and checks `rc admin replicate info` over the management listener at each site.
6. `rc admin replicate add site1 site2 site3` registers the addresses by deployment ID and joins the sites. Use the internal service names here so peers can reach each other.
7. It creates the test bucket on site 1 and uploads `from-site1.txt` over S3.
8. It polls site 2 and site 3 until the replicated object is visible.
9. It prints `rc admin replicate status site1` over the management listener.

The setup container exits with status `0` only after the object replication check passes.

## Object Flow Check

The larger object flow check requires `mc` on the host and a few GiB of free space for Docker volumes. After the Compose setup succeeds, run it from the repository root:

```bash
.docker/test/site-replication/run-object-flow-check.sh
```

The script creates five local files and uploads them from different sites:

- 10 MiB from site 1
- 25 MiB from site 2
- 50 MiB from site 3
- 75 MiB from site 1
- 100 MiB from site 2

For each uploaded object, the script waits for replication to the other two sites, downloads the object from those sites, and verifies both byte size and SHA-256 checksum. It also creates and deletes an empty bucket and checks for `NoSuchBucket` at all three sites. It uses a temporary `mc` config directory, so it does not overwrite existing host aliases.

The default bucket is `site-repl-flow-check`. Override it when needed:

```bash
RUSTFS_SITE_REPL_FLOW_BUCKET='site-repl-large-flow' \
.docker/test/site-replication/run-object-flow-check.sh
```

The script keeps uploaded objects under a timestamped prefix. Override the prefix for repeatable runs:

```bash
RUSTFS_SITE_REPL_FLOW_PREFIX='manual-check-001' \
.docker/test/site-replication/run-object-flow-check.sh
```

If replication is slow on the local machine, increase polling:

```bash
RUSTFS_SITE_REPL_WAIT_ATTEMPTS=180 \
RUSTFS_SITE_REPL_WAIT_SLEEP_SECONDS=2 \
.docker/test/site-replication/run-object-flow-check.sh
```

## Optional Settings

Override local test credentials:

```bash
RUSTFS_SITE_REPL_ACCESS_KEY='localadmin' \
RUSTFS_SITE_REPL_SECRET_KEY='localadmin-secret' \
docker compose -f .docker/test/site-replication/docker-compose.yml up
```

Use a different test bucket:

```bash
RUSTFS_SITE_REPL_BUCKET='site-repl-check' \
docker compose -f .docker/test/site-replication/docker-compose.yml up
```

Enable ILM expiry rule replication during site setup:

```bash
RUSTFS_SITE_REPL_ENABLE_ILM_EXPIRY=true \
docker compose -f .docker/test/site-replication/docker-compose.yml up
```

Use this only when the test needs lifecycle expiry metadata included in site replication.

## Manual Checks

After the setup container succeeds, you can inspect the sites with `rc` from the host:

```bash
rc alias set site1 http://127.0.0.1:9000 rustfsadmin rustfsadmin --admin-endpoint http://127.0.0.1:9001
rc alias set site2 http://127.0.0.1:9010 rustfsadmin rustfsadmin --admin-endpoint http://127.0.0.1:9011
rc alias set site3 http://127.0.0.1:9020 rustfsadmin rustfsadmin --admin-endpoint http://127.0.0.1:9021

rc admin replicate info site1
rc admin replicate status site1
rc stat site2/site-repl-demo/from-site1.txt
rc stat site3/site-repl-demo/from-site1.txt
```

After larger object flow checks, replication should converge without a growing queue:

```bash
rc admin replicate status site1
rc admin replicate status site2
rc admin replicate status site3
```

Useful Docker commands:

```bash
docker compose -f .docker/test/site-replication/docker-compose.yml ps
docker compose -f .docker/test/site-replication/docker-compose.yml logs --no-color --tail=200
docker compose -f .docker/test/site-replication/docker-compose.yml logs --no-color site-replication-setup
```

## Cleanup

Remove containers and named volumes:

```bash
docker compose -f .docker/test/site-replication/docker-compose.yml down -v
```

Use `down -v` before rerunning the full setup from scratch. Site replication state is persisted in the named volumes, so rerunning without deleting volumes may attempt to add an already-configured replication topology.
