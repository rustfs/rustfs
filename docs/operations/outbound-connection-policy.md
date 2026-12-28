# Outbound Connection Policy

**Use this when:** a webhook, audit target, OIDC provider, or object-lambda endpoint on a private or container network (Compose service names, `host.docker.internal`, RFC 1918 addresses) is not being reached, or you need to know which server-initiated connections RustFS restricts and how to allowlist one.
**Source of truth:** `crates/utils/src/egress.rs` (`OutboundPolicy`, `OutboundDnsResolver`, `validate_outbound_url`, `validate_outbound_url_allow_private`, `ENV_OUTBOUND_ALLOW_ORIGINS`).

RustFS validates every operator-configured outbound destination to close a server-side request forgery (SSRF) class. Two layers exist:

| Layer | What it checks | Escape hatch |
| --- | --- | --- |
| Literal URL check (`validate_outbound_url`) | Host is not `localhost`, loopback, private, link-local, unspecified, or a known cloud metadata endpoint; alternate IPv4 notation (decimal, octal, hex, and short forms) and IPv4-mapped/compatible, `::ffff:0:0/96`, NAT64, and 6to4 embedded IPv4 literals are classified by the embedded IPv4 address for every scheme | None |
| Full policy (`OutboundPolicy` + `OutboundDnsResolver`) | HTTP(S) URL without embedded credentials; additional shared, reserved, and known metadata address checks, plus re-validation of DNS answers on each new connection. Non-HTTP target URLs and endpoints use the same literal IP classification and exact-origin allowlist | `RUSTFS_OUTBOUND_ALLOW_ORIGINS` for the loopback, private, shared, and reserved classes |

## Which subsystem uses which layer

| Subsystem | Layer | Notes |
| --- | --- | --- |
| Event-notification webhooks (`RUSTFS_NOTIFY_WEBHOOK_*`) and audit webhooks (`RUSTFS_AUDIT_WEBHOOK_*`) | Full policy | Proxies disabled and redirects not followed, so the endpoint must be reachable directly (`crates/targets/src/target/webhook.rs`) |
| Target configuration validation (startup and admin API) | Full policy for HTTP webhooks; literal host policy for non-HTTP targets | `crates/targets/src/config/common.rs` `validate_outbound_http_url` and `validate_target_outbound_url`; `rustfs/src/admin/handlers/target_descriptor.rs`. Non-HTTP notification/audit targets (MQTT, NATS, AMQP, Kafka, Redis, MySQL, PostgreSQL, Pulsar) reject loopback, private, shared, reserved, link-local, unspecified, translation, and metadata literals, including alternate IPv4 notation and embedded-IPv6 forms, at configuration validation and again at startup target construction, hot reload, `SetConfigKV`, and Admin target writes before any connectivity probe. Exact origins for the supported target schemes can be added to `RUSTFS_OUTBOUND_ALLOW_ORIGINS` to permit loopback, private, shared, or reserved literals. Their protocol clients resolve configured hostnames through the system resolver, so connection-time DNS filtering does not apply to those hostnames. |
| OIDC discovery, JWKS, and token requests | Full policy | Direct requests enforce target DNS filtering; requests routed via `HTTP_PROXY` / `HTTPS_PROXY` / `ALL_PROXY` validate the target URL up front and enforce proxy-hop egress rules (see below). Startup logs `OIDC provider discovery blocked by outbound policy` naming either the origin to allowlist or the rejected proxy (`crates/iam/src/oidc/provider.rs`, `crates/iam/src/oidc/transport.rs`) |
| Object Lambda targets | Full policy | `rustfs/src/admin/router.rs` `outbound_policy` |
| Bucket replication targets and on-demand migration sources | Storage endpoint policy | Filters the configured URL and DNS answers. Private storage addresses are supported. Loopback requires `RUSTFS_REPLICATION_ALLOW_LOOPBACK_TARGET=true`. |
| Site replication peers | Literal check | `crates/site-replication/src/transport.rs` |
| Self-hosted S3, MinIO and RustFS tiers | Storage endpoint policy | Checks DNS answers on each connection. Exact origins in `RUSTFS_OUTBOUND_ALLOW_ORIGINS` can admit shared and reserved addresses; loopback rules stay tier-specific (RustFS also has a debug-only loopback setting). |
| Azure Blob, Aliyun, legacy Azure, Tencent, Huawei and R2 tiers | Full policy | Filters DNS on direct connections. Private virtual-hosted tiers need exact origins for both the endpoint and the bucket hostname, including any non-default port. Wasabi requires its canonical provider endpoint. |
| Native GCS tier | Fixed service endpoint | Both data and control clients use `https://storage.googleapis.com`. Omit the tier endpoint or specify that HTTPS origin. The Google SDK manages DNS for this origin. |
| Keystone identity service | Full policy | Connects directly to the configured identity endpoint and disables redirects. |

Before upgrading a deployment that uses Object Lambda, set `RUSTFS_OBJECT_LAMBDA_SOURCE_ORIGIN` on every RustFS node to the S3 origin reachable from the transform webhook, for example `https://s3.example.com:9443`. Use an HTTP or HTTPS origin without credentials, a path prefix, a query, or a fragment. RustFS signs the event's `getObjectContext.inputS3Url` with this origin regardless of the incoming request host or proxy headers. If the origin is missing or invalid, Object Lambda returns `ServiceUnavailable` before sending the event. The webhook target's outbound policy remains unchanged.

S3, MinIO and RustFS tiers accept RFC 1918 and ordinary IPv6 ULA addresses. Exact origins in `RUSTFS_OUTBOUND_ALLOW_ORIGINS` can also admit shared (CGNAT) and reserved addresses for a self-hosted tier endpoint, including answers returned for its hostname at connection time. Known metadata, link-local, unspecified, and translation addresses remain forbidden even when allowlisted. The RustFS tier supports `RUSTFS_TIER_RUSTFS_ALLOW_LOOPBACK_ENDPOINT` in debug builds. Replication, migration and self-hosted storage tiers keep their own loopback rules independently of `RUSTFS_OUTBOUND_ALLOW_ORIGINS`.

OIDC requests honor standard HTTP(S) forward-proxy environment variables while keeping redirects disabled: direct connections (including hosts matched by `NO_PROXY` and loopback OIDC URLs, which always bypass proxies) re-validate target DNS answers on every connection and use `RUSTFS_OUTBOUND_ALLOW_ORIGINS` for private or loopback OIDC origins; when `HTTP_PROXY`, `HTTPS_PROXY`, or `ALL_PROXY` routes an OIDC request through an HTTP(S) forward proxy (SOCKS proxy schemes are rejected), RustFS validates the target URL shape and literals up front, permits private, shared, and loopback addresses on the operator-configured proxy hop (still blocking metadata, link-local, unspecified, translation, and reserved addresses), and delegates remote target DNS resolution and egress filtering to the proxy. Multi-node clusters using process-wide proxy variables should list cluster peers in `NO_PROXY` or set `RUSTFS_INTERNODE_HTTP_PROXY=off`.

S3, MinIO, and RustFS tiers accept RFC 1918 and ordinary IPv6 ULA addresses without an environment switch. The private-address exception retains the literal guard's other rejections and does not allow the known IPv6 metadata endpoints `fd00:ec2::254`, `fd00:ec2::23`, or `fd20:ce::254`. Every new connection re-validates the resolved addresses against this storage endpoint policy. `RUSTFS_REPLICATION_ALLOW_LOOPBACK_TARGET` has no effect on tiers. RustFS's `RUSTFS_TIER_RUSTFS_ALLOW_LOOPBACK_ENDPOINT` remains a debug-build-only exception; release builds reject literal loopback endpoints, and `RUSTFS_OUTBOUND_ALLOW_ORIGINS` never overrides the tiers' loopback rules.

Before upgrading a cluster with native GCS tiers, check each tier’s endpoint. A custom hostname, IP address or emulator endpoint will prevent the tier from opening, including reads of objects already transitioned there. Verify that the same objects and generations are available through Google’s service endpoint before switching. If the backing store requires its custom endpoint, migrate the data while the previous release can still read it. `RUSTFS_OUTBOUND_ALLOW_ORIGINS` cannot enable a custom native GCS tier endpoint.

Keystone, native Azure Blob tiering and native Azure/GCS migration connect directly so RustFS can filter the destination at connection time. Nodes that previously used an HTTP forward proxy for these services need direct egress to the configured endpoints. For a Keystone installation at `http://keystone:5000` on a private network, include that exact origin in `RUSTFS_OUTBOUND_ALLOW_ORIGINS` before upgrading.

The same tier endpoint check runs when constructing a driver from an existing configuration. Keep the original tier name and endpoint when recovering an upgrade that blocked a private IP; changing them can break existing destination bindings. Restoring the connection does not repair missing legacy cleanup metadata. See [tier free-version recovery](tier-ilm-debugging.md#free-version-recovery-controls).

On-demand migration sources share the replication egress guard exactly: the source endpoint an operator saves through `PUT /rustfs/admin/v3/on-demand-migration/{bucket}` goes through the same `validate_remote_endpoint` in `crates/ecstore/src/bucket/remote_s3_client.rs`, so private addresses are accepted (a source on the same private network is the normal migration case), loopback is refused unless `RUSTFS_REPLICATION_ALLOW_LOOPBACK_TARGET=true`, and metadata, link-local and unspecified addresses stay blocked. The variable is named for replication because it is one switch over one shared guard; setting it for a single-host migration also relaxes loopback for replication targets, so prefer a real hostname or private address for the source and keep the switch for lab and e2e hosts. `RUSTFS_OUTBOUND_ALLOW_ORIGINS` does not apply here. Two migration-specific rules sit on top of the endpoint guard and are enforced by the config validator, not by the egress layer: a source that names this bucket on this deployment is rejected as a self-reference, and a source matching one of the bucket's own replication targets is rejected as a replication loop. See [on-demand-migration.md](on-demand-migration.md).

## Symptoms

- Bucket event rules and webhook configuration look correct and uploads succeed, but no POST reaches the receiver.
- Target validation reports `<field> is not allowed: ...` with a reason such as `private address` or `loopback host`; when an exact-origin allowlist entry would fix it, the message says so.
- An OIDC login button is missing and startup logs `OIDC provider discovery blocked by outbound policy`.

## `RUSTFS_OUTBOUND_ALLOW_ORIGINS`

A comma-separated list of exact HTTP(S) or supported non-HTTP target origins permitted to resolve or connect to otherwise-restricted literal addresses. It is a process-level setting read once at startup; individual target configuration cannot extend it.

```bash
# exact scheme://host:port — comma-separate multiple origins
RUSTFS_OUTBOUND_ALLOW_ORIGINS=http://logstash:8080,http://host.docker.internal:3020
# self-hosted private-network notification/audit targets use their origin only
RUSTFS_OUTBOUND_ALLOW_ORIGINS=mqtt://broker.internal:1883,redis://cache.internal:6379,postgres://db.internal:5432
```

| Rule | Detail |
| --- | --- |
| Exact origin | `scheme://host:port`. `http://logstash:8080` does not authorize `http://logstash:9090` or `https://logstash:8080`; the same applies to every non-HTTP target scheme |
| Scheme | `http` or `https`, plus non-HTTP target schemes `mqtt`, `mqtts`, `tcp`, `tcps`, `ssl`, `tls`, `ws`, `wss`, `nats`, `amqp`, `amqps`, `kafka`, `pulsar`, `pulsar+ssl`, `redis`, `rediss`, `valkey`, `valkeys`, `postgres`, `postgresql`, and `mysql` |
| Default port | If omitted, the HTTP(S) scheme default (`80` / `443`) applies. Target schemes with a standard default match that port (MQTT 1883, MQTTS 8883, AMQP 5672, AMQPS 5671, Redis 6379, PostgreSQL 5432, MySQL 3306, NATS 4222, Kafka 9092, Pulsar 6650, Pulsar TLS 6651); specify the explicit port for `ws`, `wss`, and `tls` origins and whenever the destination uses a non-default port |
| Origin only | A trailing `/` is accepted; any path, query, or fragment (`http://logstash:8080/events`, `amqp://broker:5672/%2f`) is rejected. Paths such as AMQP virtual hosts, Redis database numbers, and PostgreSQL database names belong in the target URL, not the allowlist entry |
| No userinfo | `http://user:pass@host` and credentialed non-HTTP target origins like `redis://user:pass@host:6379` are rejected. Target URLs may still carry protocol credentials; only their origin is matched |
| No empty entries | A trailing or doubled comma is rejected |
| Fail closed | An invalid list yields `invalid outbound policy` / `invalid origin at position N` and the affected subsystem does not start with a partially applied allowlist |

### What stays blocked even when allowlisted

- Cloud metadata endpoints (`169.254.169.254`, `169.254.170.2`, `169.254.170.23`, `169.254.0.23`, Alibaba `100.100.100.200`, Azure WireServer `168.63.129.16`, and the IPv6 metadata ranges `fd00:ec2::254`, `fd00:ec2::23`, and `fd20:ce::254`).
- Link-local addresses (`169.254.0.0/16`, `fe80::/10`), the unspecified address (`0.0.0.0`, `::`), and the local-use translation prefix (`64:ff9b:1::/48`).
- IPv4-mapped, IPv4-compatible, `::ffff:0:0/96`, NAT64, and 6to4-embedded forms of the above; the embedded IPv4 address is what gets classified, so `::ffff:127.0.0.1`, `64:ff9b::169.254.169.254`, and `2002:a9fe:a9fe::1` cannot bypass the policy.
- Alternate IPv4 notations (`2852039166`, `2130706433`, `0177.0.0.1`, `0x7f000001`, `127.1`) are normalized for every scheme, including non-HTTP target schemes, before classification.

The allowlist authorizes only the exact host named. A DNS answer for a different hostname that points at a private address is still rejected for HTTP(S) subsystems, and each new connection re-validates the resolved addresses. Non-HTTP target clients do not integrate the connection-time DNS resolver, so a permitted target hostname must not resolve to an unintended address.

## Docker Compose example

```yaml
services:
  rustfs:
    image: rustfs/rustfs:latest
    environment:
      RUSTFS_NOTIFY_ENABLE: "true"
      RUSTFS_NOTIFY_WEBHOOK_ENABLE_PRIMARY: "on"
      RUSTFS_NOTIFY_WEBHOOK_ENDPOINT_PRIMARY: "http://logstash:8080/events"
      RUSTFS_NOTIFY_WEBHOOK_QUEUE_DIR_PRIMARY: "/tmp/rustfs-events"
      # Allow the webhook host to resolve to the Compose private network.
      # The allowlist takes the origin only, without the /events path.
      RUSTFS_OUTBOUND_ALLOW_ORIGINS: "http://logstash:8080"
  logstash:
    image: docker.elastic.co/logstash/logstash:8.15.0
    # ...
```

The endpoint keeps its full path (`/events`); the allowlist entry is the origin only. Restart RustFS after changing the variable — the policy is read at startup — and check the logs for `is not allowed` messages if a target still fails to activate.
