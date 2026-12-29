# Specialized Docker Compose Configurations

This directory contains specialized Docker Compose configurations for specific testing scenarios.

## ⚠️ Important Note

**For Observability:**
We **strongly recommend** using the new, fully integrated observability stack located in `../observability/`. It provides a production-ready setup with Prometheus, Grafana, Tempo, Loki, and OpenTelemetry Collector, all with persistent storage and optimized configurations.

The `docker-compose.observability.yaml` in this directory is kept for legacy reference or specific minimal testing needs but is **not** the primary recommended setup.

## 📁 Configuration Files

### Cluster Testing

- **`docker-compose.cluster.yaml`**
  - **Purpose**: Simulates a 4-node RustFS distributed cluster.
  - **Use Case**: Testing distributed storage logic, consensus, and failover.
  - **Nodes**: 4 RustFS instances.
  - **Storage**: Uses local HTTP endpoints.
  - **Upgrade note**: RustFS images run as UID/GID `10001:10001`; named volumes created by older root-running images stay root-owned. Remove those volumes or chown them to `10001:10001` before restarting the cluster.

### Legacy / Minimal Observability

- **`docker-compose.observability.yaml`**
  - **Purpose**: A minimal observability setup.
  - **Status**: **Deprecated**. Please use `../observability/docker-compose.yml` instead.

## 🚀 Usage Examples

### Cluster Testing

To start a 4-node cluster for distributed testing:

```bash
# From project root
docker compose -f .docker/compose/docker-compose.cluster.yaml up -d
```

The cluster examples publish S3 on their existing host ports and publish each management endpoint on loopback. Use the explicit addresses below for admin clients and the Console. A management client inside the Compose network uses the node service name and port `9001`.

| Compose file | Node order | S3 host ports | Management URLs |
| --- | --- | --- | --- |
| `docker-compose.cluster.yaml` | `node0`–`node3` | `9000`, `9001`, `9002`, `9003` | `http://127.0.0.1:19000`, `http://127.0.0.1:19001`, `http://127.0.0.1:19002`, `http://127.0.0.1:19003` |
| Local build and profiling | `node1`–`node4` | `9000`, `9001`, `9002`, `9003` | `http://127.0.0.1:19001`, `http://127.0.0.1:19002`, `http://127.0.0.1:19003`, `http://127.0.0.1:19004` |
| `docker-compose.observability.yaml` | `node1`–`node4` | `9001`, `9002`, `9003`, `9004` | `http://127.0.0.1:19001`, `http://127.0.0.1:19002`, `http://127.0.0.1:19003`, `http://127.0.0.1:19004` |

For the cluster, local build and profiling examples, open `/rustfs/console/` on the listed management URL. Each node uses its own published S3 port for browser requests to S3 and STS and allows the matching `127.0.0.1` Console origin. For remote access or TLS, set both [browser endpoints](../../crates/config/README.md#browser-endpoints-for-the-embedded-console) and `RUSTFS_CORS_ALLOWED_ORIGINS` to match the actual URLs.

Set the corresponding `RUSTFS_NODE0_MANAGEMENT_PORT` through `RUSTFS_NODE4_MANAGEMENT_PORT` variable if a loopback port is in use. Apply a port change with `docker compose up -d` and keep the existing volumes. For remote administration, put a trusted proxy on the private network and point clients at the proxy's explicit management URL.

### Script-Based 4-Node Validation (Recommended)

Use the local validation script when you need local-source image build, failover checks,
and benchmark workflow in one command:

```bash
# Default mode: WAIT_PROBE_MODE=service
# This avoids false negatives where /health/ready remains 503 locally
# while the service path is already available.
./scripts/run_four_node_cluster_failover_bench.sh
```

Strict mode is available when you explicitly want `/health/ready == 200` as the gate:

```bash
WAIT_PROBE_MODE=ready ./scripts/run_four_node_cluster_failover_bench.sh
```

### Profiling + Trace Validation

The profiling-focused 4-node compose keeps profiling enabled and points RustFS
to an OTLP/HTTP collector endpoint:

```bash
docker compose -f .docker/compose/docker-compose.cluster.local-build.profiling-amd64.yml up -d
```

Important behavior notes:

- `RUSTFS_OBS_ENDPOINT` is the OTLP/HTTP base URL. RustFS automatically sends
  traces to `/v1/traces`, metrics to `/v1/metrics`, and logs to `/v1/logs`.
- Startup usually produces logs and metrics first. That does not guarantee
  visible traces yet.
- Trace data becomes obvious only after real HTTP/S3/gRPC requests hit RustFS.
- `RUSTFS_OBS_LOGGER_LEVEL=info` keeps the top-level request span but filters
  many nested `debug` spans. If Tempo/Jaeger looks sparse, retry with
  `RUSTFS_OBS_LOGGER_LEVEL=debug` before suspecting the collector.

Minimal trace verification flow:

```bash
# 1. Start the profiling compose with richer span visibility.
RUSTFS_OBS_LOGGER_LEVEL=debug \
docker compose -f .docker/compose/docker-compose.cluster.local-build.profiling-amd64.yml up -d

# 2. Generate real request traffic after startup.
curl -I http://127.0.0.1:9000/health
curl -I http://127.0.0.1:9000/health/ready

# 3. Then inspect Tempo or Jaeger.
# Grafana: http://localhost:3000
# Jaeger:  http://localhost:16686
```

If logs and metrics are present but traces are sparse, the most common cause is
"no real request traffic yet" or "`info` level filtered nested spans", not an
OTLP routing failure.

### (Deprecated) Minimal Observability

```bash
# From project root
docker compose -f .docker/compose/docker-compose.observability.yaml up -d
```
