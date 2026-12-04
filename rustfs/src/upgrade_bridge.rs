// Copyright 2024 RustFS Team
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

//! Zero-drop `SO_REUSEPORT` TCP listener bridge for in-place `.deb` package restarts.
//!
//! During `dpkg -i`, `DEBIAN/postinst` launches `rustfs __upgrade-socket-bridge` as user
//! `rustfs` right before `deb-systemd-invoke restart rustfs.service`. The bridge binds
//! the configured S3 port with `SO_REUSEADDR` + `SO_REUSEPORT`, queues any incoming TCP
//! connections accepted across the stop->start gap without consuming payload bytes, drops
//! its listener immediately once `rustfs.service` reports `READY=1`, and splices queued
//! connections to the new `rustfs server` instance via `tokio::io::copy_bidirectional`.

pub(crate) const SUBCOMMAND_NAME: &str = "__upgrade-socket-bridge";

#[cfg(not(unix))]
pub(crate) fn run_from_args() -> std::process::ExitCode {
    std::process::ExitCode::SUCCESS
}

#[cfg(unix)]
mod unix_impl {
    use rustfs_utils::net::parse_and_resolve_address;
    use std::io::{Error, ErrorKind, Result};
    use std::net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr};
    use std::path::{Path, PathBuf};
    use std::process::ExitCode;
    use std::time::Duration;
    use tokio::net::{TcpListener, TcpStream};
    use tokio::task::JoinSet;
    use tokio::time::Instant;

    const DEFAULT_ENV_FILE: &str = "/etc/default/rustfs";
    const DEFAULT_LISTEN_ADDRESS: &str = ":9000";
    const LISTEN_BACKLOG: i32 = 1024;
    const MAX_QUEUED_CONNECTIONS: usize = 4096;
    const MAX_HOLD_DURATION: Duration = Duration::from_secs(35);
    const STOP_POLL_INTERVAL: Duration = Duration::from_millis(20);
    const CLASSIFY_PEEK_TIMEOUT: Duration = Duration::from_millis(120);
    const BACKEND_CONNECT_ATTEMPTS: usize = 10;
    const BACKEND_CONNECT_RETRY_DELAY: Duration = Duration::from_millis(50);
    const SPLICE_TIMEOUT: Duration = Duration::from_secs(35);
    const PROCESS_SELF_TIMEOUT: Duration = Duration::from_secs(60);

    #[derive(Debug, Clone)]
    pub(super) struct BridgeConfig {
        pub(super) ready_file: Option<PathBuf>,
        pub(super) stop_file: Option<PathBuf>,
        pub(super) cleanup_dir: Option<PathBuf>,
        pub(super) env_file: PathBuf,
        pub(super) explicit_address: Option<String>,
        pub(super) max_hold: Duration,
    }

    impl Default for BridgeConfig {
        fn default() -> Self {
            Self {
                ready_file: None,
                stop_file: None,
                cleanup_dir: None,
                env_file: PathBuf::from(DEFAULT_ENV_FILE),
                explicit_address: None,
                max_hold: MAX_HOLD_DURATION,
            }
        }
    }

    pub(crate) fn run_from_args() -> ExitCode {
        let config = match parse_cli_args(std::env::args().skip(2)) {
            Ok(config) => config,
            Err(_) => return ExitCode::FAILURE,
        };
        let cleanup_dir = config.cleanup_dir.clone();
        let runtime = match tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .enable_all()
            .build()
        {
            Ok(runtime) => runtime,
            Err(_) => {
                if let Some(dir) = cleanup_dir {
                    let _ = std::fs::remove_dir_all(dir);
                }
                return ExitCode::FAILURE;
            }
        };

        let result = runtime.block_on(async { tokio::time::timeout(PROCESS_SELF_TIMEOUT, run_bridge(config)).await });
        if let Some(dir) = cleanup_dir {
            let _ = std::fs::remove_dir_all(dir);
        }
        runtime.shutdown_timeout(Duration::from_millis(100));
        match result {
            Ok(Ok(())) | Err(_) => ExitCode::SUCCESS,
            Ok(Err(_)) => ExitCode::FAILURE,
        }
    }

    fn parse_cli_args<I>(mut args: I) -> Result<BridgeConfig>
    where
        I: Iterator<Item = String>,
    {
        let mut config = BridgeConfig::default();
        while let Some(arg) = args.next() {
            match arg.as_str() {
                "--ready-file" => {
                    let value = args
                        .next()
                        .ok_or_else(|| Error::new(ErrorKind::InvalidInput, "missing value for --ready-file"))?;
                    config.ready_file = Some(PathBuf::from(value));
                }
                "--stop-file" => {
                    let value = args
                        .next()
                        .ok_or_else(|| Error::new(ErrorKind::InvalidInput, "missing value for --stop-file"))?;
                    config.stop_file = Some(PathBuf::from(value));
                }
                "--cleanup-dir" => {
                    let value = args
                        .next()
                        .ok_or_else(|| Error::new(ErrorKind::InvalidInput, "missing value for --cleanup-dir"))?;
                    config.cleanup_dir = Some(PathBuf::from(value));
                }
                "--env-file" => {
                    let value = args
                        .next()
                        .ok_or_else(|| Error::new(ErrorKind::InvalidInput, "missing value for --env-file"))?;
                    config.env_file = PathBuf::from(value);
                }
                "--address" => {
                    let value = args
                        .next()
                        .ok_or_else(|| Error::new(ErrorKind::InvalidInput, "missing value for --address"))?;
                    config.explicit_address = Some(value);
                }
                _ => {
                    if let Some(value) = arg.strip_prefix("--ready-file=") {
                        config.ready_file = Some(PathBuf::from(value));
                    } else if let Some(value) = arg.strip_prefix("--stop-file=") {
                        config.stop_file = Some(PathBuf::from(value));
                    } else if let Some(value) = arg.strip_prefix("--cleanup-dir=") {
                        config.cleanup_dir = Some(PathBuf::from(value));
                    } else if let Some(value) = arg.strip_prefix("--env-file=") {
                        config.env_file = PathBuf::from(value);
                    } else if let Some(value) = arg.strip_prefix("--address=") {
                        config.explicit_address = Some(value.to_string());
                    }
                }
            }
        }
        Ok(config)
    }

    pub(super) fn parse_rustfs_address_from_env_content(content: &str) -> Option<String> {
        let mut found = None;
        for raw_line in content.lines() {
            let line = raw_line.trim();
            if line.is_empty() || line.starts_with('#') {
                continue;
            }
            let line = line
                .strip_prefix("export ")
                .or_else(|| line.strip_prefix("export\t"))
                .map(str::trim_start)
                .unwrap_or(line);
            let Some((key, raw_value)) = line.split_once('=') else {
                continue;
            };
            if key.trim() != "RUSTFS_ADDRESS" {
                continue;
            }
            let value = unquote_env_value(raw_value.trim());
            if !value.is_empty() {
                found = Some(value);
            }
        }
        found
    }

    fn unquote_env_value(raw: &str) -> String {
        if raw.len() >= 2 && ((raw.starts_with('"') && raw.ends_with('"')) || (raw.starts_with('\'') && raw.ends_with('\''))) {
            return raw[1..raw.len() - 1].trim().to_string();
        }
        // Strip trailing inline comment for unquoted values (e.g. `0.0.0.0:9000 # comment`).
        let without_comment = match raw.find(" #") {
            Some(idx) => &raw[..idx],
            None => raw,
        };
        without_comment.trim().to_string()
    }

    pub(super) fn resolve_listen_addresses(raw: &str) -> Vec<SocketAddr> {
        let mut resolved = Vec::new();
        for token in raw.split([',', ' ', '\t']).map(str::trim).filter(|s| !s.is_empty()) {
            let normalized = if token.chars().all(|ch| ch.is_ascii_digit()) {
                format!(":{token}")
            } else {
                token.to_string()
            };
            if let Ok(addr) = parse_and_resolve_address(&normalized)
                && addr.port() != 0
                && !resolved.iter().any(|existing: &SocketAddr| {
                    existing.port() == addr.port()
                        && (existing.ip() == addr.ip() || existing.ip().is_unspecified() || addr.ip().is_unspecified())
                })
            {
                resolved.push(addr);
            }
        }
        if resolved.is_empty()
            && let Ok(default_addr) = parse_and_resolve_address(DEFAULT_LISTEN_ADDRESS)
        {
            resolved.push(default_addr);
        }
        resolved
    }

    fn load_configured_addresses(config: &BridgeConfig) -> Vec<SocketAddr> {
        let raw = config
            .explicit_address
            .clone()
            .or_else(|| {
                std::env::var("RUSTFS_ADDRESS")
                    .ok()
                    .map(|val| val.trim().to_string())
                    .filter(|val| !val.is_empty())
            })
            .or_else(|| {
                std::fs::read_to_string(&config.env_file)
                    .ok()
                    .and_then(|content| parse_rustfs_address_from_env_content(&content))
            })
            .unwrap_or_else(|| DEFAULT_LISTEN_ADDRESS.to_string());
        resolve_listen_addresses(&raw)
    }

    fn bind_reuseport_listener(mut server_addr: SocketAddr) -> Result<(TcpListener, SocketAddr)> {
        let mut socket = match socket2::Socket::new(
            socket2::Domain::for_address(server_addr),
            socket2::Type::STREAM,
            Some(socket2::Protocol::TCP),
        ) {
            Ok(socket) => socket,
            Err(err) if server_addr.is_ipv6() && server_addr.ip().is_unspecified() => {
                server_addr = SocketAddr::new(IpAddr::V4(Ipv4Addr::UNSPECIFIED), server_addr.port());
                socket2::Socket::new(socket2::Domain::IPV4, socket2::Type::STREAM, Some(socket2::Protocol::TCP))
                    .map_err(|_| err)?
            }
            Err(err) => return Err(err),
        };

        #[cfg(not(target_os = "openbsd"))]
        if server_addr.is_ipv6() && socket.set_only_v6(false).is_err() && server_addr.ip().is_unspecified() {
            server_addr = SocketAddr::new(IpAddr::V4(Ipv4Addr::UNSPECIFIED), server_addr.port());
            socket = socket2::Socket::new(socket2::Domain::IPV4, socket2::Type::STREAM, Some(socket2::Protocol::TCP))?;
        }

        configure_bridge_socket(&socket)?;

        if let Err(bind_err) = socket.bind(&server_addr.into()) {
            if server_addr.is_ipv6() && server_addr.ip().is_unspecified() {
                server_addr = SocketAddr::new(IpAddr::V4(Ipv4Addr::UNSPECIFIED), server_addr.port());
                socket = socket2::Socket::new(socket2::Domain::IPV4, socket2::Type::STREAM, Some(socket2::Protocol::TCP))?;
                configure_bridge_socket(&socket)?;
                socket.bind(&server_addr.into())?;
                socket.listen(LISTEN_BACKLOG)?;
            } else {
                return Err(bind_err);
            }
        } else {
            socket.listen(LISTEN_BACKLOG)?;
        }

        let std_listener: std::net::TcpListener = socket.into();
        let bound_addr = std_listener.local_addr().unwrap_or(server_addr);
        let listener = TcpListener::from_std(std_listener)?;
        Ok((listener, bound_addr))
    }

    fn configure_bridge_socket(socket: &socket2::Socket) -> Result<()> {
        let _ = socket.set_reuse_address(true);
        #[cfg(all(unix, not(target_os = "solaris"), not(target_os = "illumos")))]
        socket.set_reuse_port(true)?;
        let _ = socket.set_tcp_nodelay(true);
        socket.set_nonblocking(true)?;
        Ok(())
    }

    fn dial_candidates_for_bound_addr(bound_addr: SocketAddr) -> Vec<SocketAddr> {
        let port = bound_addr.port();
        if bound_addr.ip().is_unspecified() {
            if bound_addr.is_ipv6() {
                vec![
                    SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), port),
                    SocketAddr::new(IpAddr::V6(Ipv6Addr::LOCALHOST), port),
                ]
            } else {
                vec![SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), port)]
            }
        } else {
            vec![bound_addr]
        }
    }

    async fn connect_backend_with_retry(candidates: &[SocketAddr]) -> Result<TcpStream> {
        let mut last_err = None;
        for attempt in 0..BACKEND_CONNECT_ATTEMPTS {
            for &candidate in candidates {
                match TcpStream::connect(candidate).await {
                    Ok(stream) => {
                        let _ = stream.set_nodelay(true);
                        return Ok(stream);
                    }
                    Err(err) => last_err = Some(err),
                }
            }
            if attempt + 1 < BACKEND_CONNECT_ATTEMPTS {
                tokio::time::sleep(BACKEND_CONNECT_RETRY_DELAY).await;
            }
        }
        Err(last_err.unwrap_or_else(|| Error::new(ErrorKind::ConnectionRefused, "backend unreachable")))
    }

    fn stop_requested(stop_file: Option<&Path>) -> bool {
        stop_file.is_some_and(Path::exists)
    }

    fn is_internode_rpc_preface(peeked: &[u8]) -> bool {
        // HTTP/2 cleartext (h2c) preface `PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n` is used
        // exclusively by tonic internode gRPC; `/rustfs/rpc/` covers internode HTTP
        // stream transfers. Aborting these sockets immediately lets peer RPC callers
        // observe a fast transport error instead of stalling until RPC timeout and
        // tripping peer lock/disk circuit breakers during package restarts.
        peeked.starts_with(b"PRI ") || peeked.windows(b"/rustfs/rpc/".len()).any(|window| window == b"/rustfs/rpc/")
    }

    async fn classify_accepted_stream(stream: TcpStream, candidates: Vec<SocketAddr>) -> Option<(TcpStream, Vec<SocketAddr>)> {
        let mut buf = [0_u8; 64];
        if let Ok(Ok(n)) = tokio::time::timeout(CLASSIFY_PEEK_TIMEOUT, stream.peek(&mut buf)).await
            && n > 0
            && is_internode_rpc_preface(&buf[..n])
        {
            let _ = socket2::SockRef::from(&stream).set_linger(Some(Duration::ZERO));
            drop(stream);
            return None;
        }
        Some((stream, candidates))
    }

    pub(super) async fn run_bridge(config: BridgeConfig) -> Result<()> {
        let addresses = load_configured_addresses(&config);
        if addresses.is_empty() {
            return Err(Error::new(ErrorKind::InvalidInput, "no listen addresses resolved"));
        }

        let mut listeners = Vec::with_capacity(addresses.len());
        for addr in addresses {
            let (listener, bound_addr) = bind_reuseport_listener(addr)?;
            listeners.push((listener, dial_candidates_for_bound_addr(bound_addr)));
        }

        if let Some(ready_file) = &config.ready_file {
            if let Some(parent) = ready_file.parent() {
                let _ = std::fs::create_dir_all(parent);
            }
            std::fs::write(ready_file, b"ready\n")?;
        }

        let hold_deadline = Instant::now().checked_add(config.max_hold).unwrap_or_else(Instant::now);
        let mut queued: Vec<(TcpStream, Vec<SocketAddr>)> = Vec::new();
        let mut classify_tasks: JoinSet<Option<(TcpStream, Vec<SocketAddr>)>> = JoinSet::new();

        // Accept incoming TCP connections without consuming payload bytes until
        // `--stop-file` appears (meaning the new `rustfs.service` MainPID is FullReady)
        // or the safety hold window expires.
        loop {
            while let Some(res) = classify_tasks.try_join_next() {
                if let Ok(Some(item)) = res {
                    queued.push(item);
                }
            }
            if stop_requested(config.stop_file.as_deref()) || Instant::now() >= hold_deadline {
                break;
            }
            let poll_deadline = (Instant::now() + STOP_POLL_INTERVAL).min(hold_deadline);
            let total_tracked = queued.len().saturating_add(classify_tasks.len());
            if listeners.len() == 1 {
                tokio::select! {
                    biased;
                    _ = tokio::time::sleep_until(poll_deadline) => {}
                    accepted = listeners[0].0.accept(), if total_tracked < MAX_QUEUED_CONNECTIONS => {
                        if let Ok((stream, _)) = accepted {
                            let _ = stream.set_nodelay(true);
                            let candidates = listeners[0].1.clone();
                            classify_tasks.spawn(classify_accepted_stream(stream, candidates));
                        }
                    }
                }
            } else {
                // Multi-address configuration: poll each nonblocking listener alongside the stop timer.
                tokio::time::sleep_until(poll_deadline).await;
                for (listener, candidates) in &listeners {
                    while queued.len().saturating_add(classify_tasks.len()) < MAX_QUEUED_CONNECTIONS {
                        match std::future::poll_fn(|cx| std::task::Poll::Ready(listener.poll_accept(cx))).await {
                            std::task::Poll::Ready(Ok((stream, _))) => {
                                let _ = stream.set_nodelay(true);
                                classify_tasks.spawn(classify_accepted_stream(stream, candidates.clone()));
                            }
                            _ => break,
                        }
                    }
                }
            }
        }

        // CRITICAL: Drop all SO_REUSEPORT listeners FIRST so every subsequent incoming
        // connection (and our own local splice connects!) routes 100% to the new server.
        drop(listeners);

        while let Some(res) = classify_tasks.join_next().await {
            if let Ok(Some(item)) = res {
                queued.push(item);
            }
        }

        let mut splice_tasks = JoinSet::new();
        for (mut inbound, candidates) in queued {
            splice_tasks.spawn(async move {
                if let Ok(mut backend) = connect_backend_with_retry(&candidates).await {
                    let _ = tokio::time::timeout(SPLICE_TIMEOUT, tokio::io::copy_bidirectional(&mut inbound, &mut backend)).await;
                }
            });
        }
        while splice_tasks.join_next().await.is_some() {}

        Ok(())
    }
}

#[cfg(unix)]
pub(crate) use unix_impl::run_from_args;

#[cfg(all(test, unix))]
mod tests {
    use super::unix_impl::{BridgeConfig, parse_rustfs_address_from_env_content, resolve_listen_addresses, run_bridge};
    use std::net::{IpAddr, Ipv4Addr, SocketAddr};
    use std::time::Duration;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::TcpStream;

    #[test]
    fn env_parser_handles_comments_exports_and_quotes() {
        let content = r#"
            # Example configuration
            RUSTFS_VOLUMES="/data/rustfs"
            export RUSTFS_ADDRESS = "0.0.0.0:9000"
        "#;
        assert_eq!(parse_rustfs_address_from_env_content(content).as_deref(), Some("0.0.0.0:9000"));

        let unquoted = "RUSTFS_ADDRESS=:9100 # custom port\n";
        assert_eq!(parse_rustfs_address_from_env_content(unquoted).as_deref(), Some(":9100"));
    }

    #[test]
    fn address_resolver_normalizes_wildcard_and_ports() {
        let resolved = resolve_listen_addresses(":9000");
        assert_eq!(resolved.len(), 1);
        assert_eq!(resolved[0].port(), 9000);

        let bare_port = resolve_listen_addresses("9005");
        assert_eq!(bare_port.len(), 1);
        assert_eq!(bare_port[0].port(), 9005);
    }

    #[tokio::test]
    async fn upgrade_bridge_queues_gap_connection_and_splices_to_replacement_listener() {
        let probe = match std::net::TcpListener::bind("127.0.0.1:0") {
            Ok(listener) => listener,
            Err(err) if err.kind() == std::io::ErrorKind::PermissionDenied => return,
            Err(err) => panic!("ephemeral port reservation should succeed: {err}"),
        };
        let port = probe.local_addr().expect("local addr").port();
        drop(probe);

        let temp = tempfile::tempdir().expect("tempdir");
        let ready_file = temp.path().join("ready");
        let stop_file = temp.path().join("stop");
        let addr_str = format!("127.0.0.1:{port}");

        let bridge_cfg = BridgeConfig {
            ready_file: Some(ready_file.clone()),
            stop_file: Some(stop_file.clone()),
            cleanup_dir: None,
            env_file: temp.path().join("nonexistent.env"),
            explicit_address: Some(addr_str),
            max_hold: Duration::from_secs(5),
        };
        let bridge_task = tokio::spawn(run_bridge(bridge_cfg));

        for _ in 0..100 {
            if ready_file.exists() {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        if !ready_file.exists() {
            // Platform/sandbox denied SO_REUSEPORT; clean up and skip.
            bridge_task.abort();
            return;
        }

        // Client connects during the restart gap (before replacement server binds!)
        // and immediately writes an HTTP-like request into the kernel buffer.
        let mut gap_client = TcpStream::connect(SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), port))
            .await
            .expect("client must connect to bridge during restart gap");
        gap_client
            .write_all(b"GET /health HTTP/1.1\r\nHost: localhost\r\n\r\n")
            .await
            .expect("client write into buffered bridge socket");

        // Replacement server binds the same 127.0.0.1:port with SO_REUSEADDR + SO_REUSEPORT.
        let backend_sock = socket2::Socket::new(socket2::Domain::IPV4, socket2::Type::STREAM, Some(socket2::Protocol::TCP))
            .expect("backend socket");
        backend_sock.set_reuse_address(true).expect("reuse_address");
        #[cfg(not(any(target_os = "solaris", target_os = "illumos")))]
        backend_sock.set_reuse_port(true).expect("reuse_port");
        backend_sock.set_nonblocking(true).expect("nonblocking");
        backend_sock
            .bind(&SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), port).into())
            .expect("backend bind alongside bridge");
        backend_sock.listen(128).expect("backend listen");
        let backend_listener = tokio::net::TcpListener::from_std(backend_sock.into()).expect("tokio backend listener");

        let backend_task = tokio::spawn(async move {
            let (mut stream, _) = backend_listener.accept().await.expect("accept spliced stream");
            let mut buf = vec![0_u8; 64];
            let n = stream.read(&mut buf).await.expect("read spliced request");
            assert!(std::str::from_utf8(&buf[..n]).unwrap_or_default().starts_with("GET /health"));
            stream
                .write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 2\r\n\r\nOK")
                .await
                .expect("write backend response");
            stream.shutdown().await.expect("shutdown backend stream");
        });

        // Signal Ready -> bridge drops its listener and splices gap_client to backend_listener.
        std::fs::write(&stop_file, b"stop\n").expect("write stop file");

        let mut response = Vec::new();
        gap_client.read_to_end(&mut response).await.expect("read spliced response");
        assert!(
            std::str::from_utf8(&response).unwrap_or_default().ends_with("OK"),
            "unexpected spliced response: {:?}",
            String::from_utf8_lossy(&response)
        );

        backend_task.await.expect("backend task completes");
        bridge_task.await.expect("bridge join").expect("bridge exits cleanly");
    }
}
