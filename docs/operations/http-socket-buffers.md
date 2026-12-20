# HTTP Socket Buffers

Use these settings to tune API listener socket buffers on a wide cluster or a high-latency network. See `configure_listener_socket` in `rustfs/src/server/http.rs` and the receive buffer default in `crates/config/src/constants/tls.rs`.

| Variable | Default | Behavior |
|---|---|---|
| `RUSTFS_HTTP_SOCKET_SEND_BUFFER_BYTES` | `4194304` (4 MiB) | Requests a fixed `SO_SNDBUF` on the listener. Set `0` to leave the kernel's send-buffer policy unchanged. |
| `RUSTFS_HTTP_SOCKET_RECV_BUFFER_BYTES` | `0` | Leaves receive-buffer autotuning enabled. A positive value requests a fixed `SO_RCVBUF`, which accepted sockets inherit and which disables receive-buffer autotuning. |

These settings take effect when the server creates its listener. Socket-option failures are logged at debug level and startup continues. The operating system may clamp or adjust the requested size. Socket capacity does not measure allocated memory or queued request payload. Compare throughput, latency and kernel socket memory under the intended connection count before applying a fixed buffer size across a cluster.
