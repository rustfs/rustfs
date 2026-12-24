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

## 3. Configure Systemd Service

```bash
# Copy service unit file
sudo cp deploy/build/rustfs.service /etc/systemd/system/

# Reload systemd configuration
sudo systemctl daemon-reload
```

### 3.1 Custom mounts and upgrades

`ProtectSystem=strict` makes the service working directory read-only. Before upgrading, check every local volume, queue and log path in the existing configuration. Keep existing data in place. If a volume uses a relative path, resolve it against `/opt/rustfs` and allow that same absolute directory.

For example, if `RUSTFS_VOLUMES="/mnt/disk{1...4}/rustfs"`, mount the drives, create each data directory and give the `rustfs` user write access. Run `sudo systemctl edit rustfs.service` and add the following drop-in. Keep the original `/data/rustfs` directory present because the unit lists it as a required path.

```ini
[Service]
ReadWritePaths=/mnt/disk1/rustfs /mnt/disk2/rustfs /mnt/disk3/rustfs /mnt/disk4/rustfs
```

Add only the required paths. Existing notification and audit queues using the default directories need `ReadWritePaths=/opt/rustfs/events /opt/rustfs/audit`. Create those directories first. For new installations the example sets `RUSTFS_TARGET_STORE_DIR=/var/lib/rustfs` to use the writable state directory. Run `sudo systemctl daemon-reload` and restart the service during the deployment window to apply the sandbox changes.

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
