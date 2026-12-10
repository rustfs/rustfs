# HTTP Socket Buffers

**Use this when:** tuning API listener socket buffers on a wide cluster or a high-latency network.
**Source of truth:** `rustfs/src/server/http.rs` (`configure_listener_socket`) and `crates/config/src/constants/tls.rs`.

| Variable | Default | Behavior |
|---|---|---|
| `RUSTFS_HTTP_SOCKET_SEND_BUFFER_BYTES` | `4194304` (4 MiB) | Requests a fixed `SO_SNDBUF` on the listener. Set `0` to leave the kernel's send-buffer policy unchanged. |
| `RUSTFS_HTTP_SOCKET_RECV_BUFFER_BYTES` | `0` | Leaves receive-buffer autotuning enabled. A positive value requests a fixed `SO_RCVBUF`, which accepted sockets inherit and which disables receive-buffer autotuning. |

These settings take effect when the server creates its listener. Socket-option failures are logged at debug level and startup continues. The operating system may clamp or adjust the requested size; socket capacity is not a measure of allocated memory or queued request payload. Compare throughput, latency and kernel socket memory under the intended connection count before applying a fixed buffer size across a cluster.
