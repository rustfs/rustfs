# RustFS Service Installation Guide

## 1. Prerequisites

### 1.1 Create System User

```bash
# Create rustfs system user and group without login shell
sudo useradd -r -s /sbin/nologin rustfs
```

### 1.2 Create Required Directories

```bash
# Create program directory
sudo mkdir -p /opt/rustfs

# Create data directories
sudo mkdir -p /data/rustfs/vol{1..4}

# Create log directory
sudo mkdir -p /var/log/rustfs

# Set directory permissions
sudo chown -R rustfs:rustfs /opt/rustfs /data/rustfs /var/log/rustfs
sudo chmod 755 /opt/rustfs /data/rustfs /var/log/rustfs
```

## 2. Install RustFS

These steps are for a new installation from the repository root. Preserve existing credentials, volume paths, and queue locations on upgrades.

```bash
# Copy RustFS binary
sudo install -m 0755 target/release/rustfs /usr/bin/rustfs

# Replace the credential placeholders and configure or remove the optional TLS path.
sudo install -o root -g rustfs -m 0660 deploy/config/rustfs.env /etc/default/rustfs
sudoedit /etc/default/rustfs
```

For the embedded Console, set both [browser endpoints](../../crates/config/README.md#browser-endpoints-for-the-embedded-console) in `/etc/default/rustfs` and allow the exact Console origin in `RUSTFS_CORS_ALLOWED_ORIGINS` when the data listener has a separate origin. Use HTTPS URLs covered by the server certificate when TLS is enabled.

## 3. Configure Systemd Service

```bash
# Copy service unit file
sudo cp deploy/build/rustfs.service /etc/systemd/system/

# Reload systemd configuration
sudo systemctl daemon-reload
```

### 3.1 Custom mounts and upgrades

`ProtectSystem=strict` makes most of the filesystem read-only, while the unit keeps `/opt/rustfs` writable so the default `/opt/rustfs/events` and `/opt/rustfs/audit` queues and relative volume paths under the working directory keep working after an upgrade. For DEB and RPM packages, the package post-install script reads the existing `/etc/default/rustfs` and writes `/etc/systemd/system/rustfs.service.d/10-rustfs-package-paths.conf` with `ReadWritePaths` entries for configured local volumes, `RUSTFS_TARGET_STORE_DIR`, queue directories including suffixed `RUSTFS_*_QUEUE_DIR_*` variables, `RUSTFS_KMS_KEY_DIR`, `RUSTFS_OBS_LOG_DIRECTORY`, and a custom non-protected `RUSTFS_CONFIG_FILE` path; it uses the last assignment of each key and prefers `RUSTFS_*` over the matching `MINIO_*` alias, paths are prefixed with `-` so a missing mount does not block startup, and uninstall removes the managed drop-in. Check every local volume, queue, log, and external config file path in the existing configuration and keep existing data in place.

On a package installation, if `/etc/default/rustfs` is configured after installation or its paths subsequently change, an administrator must refresh the drop-in before starting or restarting the service:

```bash
sudo /usr/lib/rustfs/refresh-systemd-paths
sudo systemctl restart rustfs.service
```

The refresh reloads systemd when needed but does not restart the service. It fails without changing the existing drop-in when a configured path is unsupported, unsafe, or symlinked, or when that drop-in is not package-managed. If a configured path cannot be accepted automatically, manage the paths with an administrator-owned drop-in instead, or adjust the configuration to use supported locations. The helper requires `flock` from util-linux and holds a shared lock on the configuration file while reading it and publishing the drop-in, coordinating with RustFS in-place writes. Atomic replacement and writers that do not honor this lock are not coordinated; do not change the configuration concurrently with a refresh. It does not create configured directories or grant Unix filesystem permissions. Create and mount required paths and grant the `rustfs` user access before starting; an optional `ReadWritePaths=-...` entry for a path missing at service start does not make its parent writable.

The helper accepts no arguments except `-h` or `--help`; unrecognized arguments fail without refreshing. It checks relative volumes under `/opt/rustfs` and paths under the unit's existing writable directories for symlinks before deciding that no additional drop-in entry is needed. This is a point-in-time check and does not prevent later changes to those directories. Package post-install also leaves an unmanaged file at the package drop-in path untouched and emits a warning. Do not modify that file concurrently with a package upgrade or refresh: the ownership check and replacement are not atomic.

The package post-install script and the administrator-invoked refresh both derive writable paths from `/etc/default/rustfs`, which is writable by the service for pool reloads. The advisory lock does not prevent a noncooperating writer from changing that file or prove that an administrator approved its contents. This authority limitation also applies to a new installation if an untrusted process can write the configuration before either operation.

For a manual installation with `RUSTFS_VOLUMES="/mnt/disk{1...4}/rustfs"`, mount the drives, create each data directory, and give the `rustfs` user write access. Run `sudo systemctl edit rustfs.service` and add the following drop-in. Keep the original `/data/rustfs` directory present because the unit lists it as a required path.

```ini
[Service]
ReadWritePaths=/mnt/disk1/rustfs /mnt/disk2/rustfs /mnt/disk3/rustfs /mnt/disk4/rustfs
```

Add only the required paths. The packaged unit already allows `/opt/rustfs`, `/data/rustfs`, `/var/lib/rustfs`, `/var/log/rustfs`, and `/etc/default/rustfs`; queue directories stored in cluster target metadata outside those paths and a custom `RUSTFS_CONFIG_FILE` path still need an explicit `ReadWritePaths` drop-in. For new installations the example sets `RUSTFS_TARGET_STORE_DIR=/var/lib/rustfs` to use the writable state directory. Run `sudo systemctl daemon-reload` and restart the service during the deployment window to apply the sandbox changes.

Zero-downtime pool expansion sends `SIGHUP` to the running service, which keeps the systemd sandbox from its last start. New drives must be mounted under a directory already covered by a `ReadWritePaths=` entry (for example a shared parent such as `/mnt/rustfs` listed in the drop-in). Mounting a new drive outside the existing entries fails with read-only filesystem errors until you add the path and restart the unit, because systemd applies `ReadWritePaths=` changes only on restart; plan parent paths with future expansion in mind.

The packaged unit enables `PrivateUsers=true`, which maps only the `rustfs` user and group into the service user namespace and unmaps supplementary groups. TLS keys or other files that rely on supplementary group access such as `ssl-cert` are therefore unreadable even when group-readable. Keep TLS material owned by `rustfs` and point `RUSTFS_TLS_PATH` at it (recommended), or add a drop-in with `PrivateUsers=no` when supplementary-group access is required. Hosts without user namespaces (for example unprivileged LXC containers) also need `PrivateUsers=no`.

## 4. Service Management

### 4.1 Start Service

```bash
sudo systemctl start rustfs
```

### 4.2 Check Service Status

```bash
sudo systemctl status rustfs
```

### 4.3 Enable Auto-start

```bash
sudo systemctl enable rustfs
```

### 4.4 View Service Logs

```bash
# View real-time logs
sudo journalctl -u rustfs -f

# View today's logs
sudo journalctl -u rustfs --since today
```

## 5. Verify Installation

```bash
# Check service ports
ss -tunlp | grep 9000

# Test service availability
curl -I http://localhost:9000
```
