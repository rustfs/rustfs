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

use crate::layout::{
    disks_layout::DisksLayout,
    endpoint::{Endpoint, EndpointType},
};
use rustfs_config::{
    DEFAULT_STARTUP_TOPOLOGY_RETRY_MAX_DELAY_SECS, DEFAULT_STARTUP_TOPOLOGY_WAIT_TIMEOUT_SECS, DEFAULT_UNSAFE_BYPASS_DISK_CHECK,
    ENV_KUBERNETES_SERVICE_HOST, ENV_LOCAL_ENDPOINT_HOST, ENV_MINIO_CI, ENV_STARTUP_TOPOLOGY_RETRY_MAX_DELAY,
    ENV_STARTUP_TOPOLOGY_WAIT_MODE, ENV_STARTUP_TOPOLOGY_WAIT_TIMEOUT, ENV_UNSAFE_BYPASS_DISK_CHECK,
};
use rustfs_utils::{XHost, check_local_server_addr, get_env_opt_str, is_local_ip};
#[cfg(test)]
use std::sync::{LazyLock, Mutex};
use std::{
    borrow::Cow,
    collections::{BTreeMap, BTreeSet, HashMap, HashSet, hash_map::Entry},
    future::Future,
    io::{Error, ErrorKind, Result},
    net::IpAddr,
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};
use tokio::time::{Instant as TokioInstant, sleep as async_sleep, sleep_until};
use tracing::{error, info, instrument, warn};
use url::Host;

const LOG_COMPONENT_ECSTORE: &str = "ecstore";
const LOG_SUBSYSTEM_ENDPOINT_TOPOLOGY: &str = "endpoint_topology";
const EVENT_STARTUP_ENDPOINT_DNS_FAILED: &str = "startup_endpoint_dns_failed";

/// enum for setup type.
#[derive(PartialEq, Eq, Debug, Clone)]
pub enum SetupType {
    /// starts with unknown setup type.
    Unknown,

    /// FS setup type enum.
    FS,

    /// Erasure single drive setup enum.
    ErasureSD,

    /// Erasure setup type enum.
    Erasure,

    /// Distributed Erasure setup type enum.
    DistErasure,
}

/// holds information about a node in this cluster
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Node {
    pub url: url::Url,
    pub pools: Vec<usize>,
    pub is_local: bool,
    pub grid_host: String,
}

/// list of same type of endpoint.
#[derive(Debug, Default, Clone)]
pub struct Endpoints(Vec<Endpoint>);

#[derive(Debug, Clone)]
struct LocalDiskValidationDiagnostic {
    original_path: String,
    canonical_path: Option<String>,
    device_numbers: Option<String>,
    device_ids: Option<Vec<String>>,
}

impl LocalDiskValidationDiagnostic {
    fn new(original_path: &str) -> Self {
        Self {
            original_path: original_path.to_string(),
            canonical_path: None,
            device_numbers: None,
            device_ids: None,
        }
    }

    fn summary(&self) -> String {
        let canonical_path = self.canonical_path.as_deref().unwrap_or("(unresolved)");
        let device_numbers = self.device_numbers.as_deref().unwrap_or("(unavailable)");
        let device_ids = self
            .device_ids
            .as_ref()
            .map(|ids| ids.join(","))
            .unwrap_or_else(|| "(unavailable)".to_string());

        format!(
            "path='{}', canonical='{}', st_dev='{}', device_ids=[{}]",
            self.original_path, canonical_path, device_numbers, device_ids
        )
    }
}

impl AsRef<Vec<Endpoint>> for Endpoints {
    fn as_ref(&self) -> &Vec<Endpoint> {
        &self.0
    }
}

impl AsMut<Vec<Endpoint>> for Endpoints {
    fn as_mut(&mut self) -> &mut Vec<Endpoint> {
        &mut self.0
    }
}

impl From<Vec<Endpoint>> for Endpoints {
    fn from(v: Vec<Endpoint>) -> Self {
        Self(v)
    }
}

impl<T: AsRef<str>> TryFrom<&[T]> for Endpoints {
    type Error = Error;

    /// returns new endpoint list based on input args.
    fn try_from(args: &[T]) -> Result<Self> {
        let mut endpoint_type = None;
        let mut schema = None;
        let mut endpoints = Vec::with_capacity(args.len());
        let mut uniq_set = HashSet::with_capacity(args.len());

        // Loop through args and adds to endpoint list.
        for (i, arg) in args.iter().enumerate() {
            let endpoint = Endpoint::try_from(arg.as_ref()).map_err(|err| {
                let err = std::io::Error::from(err);
                Error::new(err.kind(), format!("{err} (endpoint argument #{})", i + 1))
            })?;

            // All endpoints have to be same type and scheme if applicable.
            if i == 0 {
                endpoint_type = Some(endpoint.get_type());
                schema = Some(endpoint.url.scheme().to_owned());
            } else if Some(endpoint.get_type()) != endpoint_type {
                return Err(Error::other("mixed style endpoints are not supported"));
            } else if Some(endpoint.url.scheme()) != schema.as_deref() {
                return Err(Error::other("mixed scheme is not supported"));
            }

            // Check for duplicate endpoints.
            let endpoint_str = endpoint.to_string();
            if uniq_set.contains(&endpoint_str) {
                return Err(Error::other("duplicate endpoints found"));
            }

            uniq_set.insert(endpoint_str);
            endpoints.push(endpoint);
        }

        Ok(Endpoints(endpoints))
    }
}

impl Endpoints {
    /// Converts `self` into its inner representation.
    ///
    /// This method consumes the `self` object and returns its inner `Vec<Endpoint>`.
    /// It is useful for when you need to take the endpoints out of their container
    /// without needing a reference to the container itself.
    pub fn into_inner(self) -> Vec<Endpoint> {
        self.0
    }

    pub fn into_ref(&self) -> &Vec<Endpoint> {
        &self.0
    }

    // GetString - returns endpoint string of i-th endpoint (0-based),
    // and empty string for invalid indexes.
    pub fn get_string(&self, i: usize) -> String {
        if i >= self.0.len() {
            return "".to_string();
        }

        self.0[i].to_string()
    }

    pub fn is_empty(&self) -> bool {
        self.0.is_empty()
    }
}

#[derive(Debug)]
/// a temporary type to holds the list of endpoints
struct PoolEndpointList {
    inner: Vec<Endpoints>,
    setup_type: SetupType,
}

struct ResolvedStartupHost {
    addresses: HashSet<IpAddr>,
    is_local: bool,
}

impl AsRef<Vec<Endpoints>> for PoolEndpointList {
    fn as_ref(&self) -> &Vec<Endpoints> {
        &self.inner
    }
}

impl PoolEndpointList {
    /// Creates a list of endpoints per pool, resolves their relevant hostnames
    /// and discovers whether those are local or remote.
    ///
    /// The policy and host overrides let tests inject an explicit startup
    /// topology convergence policy and local endpoint host instead of
    /// resolving them from the environment; production passes `None` for both.
    async fn create_pool_endpoints_with(
        server_addr: &str,
        disks_layout: &DisksLayout,
        policy_override: Option<StartupTopologyPolicy>,
        local_endpoint_host: Option<&str>,
    ) -> Result<Self> {
        let unsupported_explicit_host = || {
            Error::other(format!(
                "{ENV_LOCAL_ENDPOINT_HOST} is only supported for distributed URL endpoints in orchestrated mode"
            ))
        };
        if disks_layout.is_empty_layout() {
            return Err(Error::other("invalid number of endpoints"));
        }

        let server_addr = check_local_server_addr(server_addr)?;

        // For single arg, return single drive EC setup (path-style directly, or
        // ellipsis URL-style via the normal distributed host-resolution path below
        // so single-drive URL pools can later expand cleanly to `1x1 + 1x1`).
        if disks_layout.is_single_drive_layout() {
            let mut endpoint = Endpoint::try_from(disks_layout.get_single_drive_layout())?;
            if endpoint.get_type() == EndpointType::Path {
                if local_endpoint_host.is_some() {
                    return Err(unsupported_explicit_host());
                }

                endpoint.update_is_local(server_addr.port())?;
                endpoint.set_pool_index(0);
                endpoint.set_set_index(0);
                endpoint.set_disk_index(0);

                // TODO(backlog): check for cross-device mounts in single-drive setup

                return Ok(Self {
                    inner: vec![Endpoints::from(vec![endpoint])],
                    setup_type: SetupType::ErasureSD,
                });
            }
            if disks_layout.legacy {
                return Err(Error::other("use path style endpoint for single node setup"));
            }
        }

        let mut pool_endpoints = Vec::<Endpoints>::with_capacity(disks_layout.pools.len());
        for (pool_idx, pool) in disks_layout.pools.iter().enumerate() {
            let mut endpoints = Endpoints::default();
            for (set_idx, set_layout) in pool.iter().enumerate() {
                // Convert args to endpoints
                let mut eps = Endpoints::try_from(set_layout.as_slice())?;

                // TODO(backlog): check for cross-device mounts in multi-pool setup

                for (disk_idx, ep) in eps.as_mut().iter_mut().enumerate() {
                    ep.set_pool_index(pool_idx);
                    ep.set_set_index(set_idx);
                    ep.set_disk_index(disk_idx);
                }

                endpoints.as_mut().append(eps.as_mut());
            }

            if endpoints.as_ref().is_empty() {
                return Err(Error::other("invalid number of endpoints"));
            }

            pool_endpoints.push(endpoints);
        }

        // setup type
        let mut unique_args = HashSet::new();
        let mut pool_endpoint_list = Self {
            inner: pool_endpoints,
            setup_type: SetupType::Unknown,
        };

        // Startup topology convergence: recoverable DNS/local-host resolution
        // failures while peers are still coming up are handled per policy
        // (orchestrated waits, bounded times out, fail-fast exits). Only
        // distributed (URL) endpoints resolve hostnames; path-style endpoints
        // are always local and never wait.
        let distributed = pool_endpoint_list
            .inner
            .first()
            .and_then(|eps| eps.as_ref().first())
            .is_some_and(|ep| ep.get_type() == EndpointType::Url);
        let all_distributed = pool_endpoint_list
            .inner
            .iter()
            .flat_map(|endpoints| endpoints.as_ref())
            .all(|endpoint| endpoint.get_type() == EndpointType::Url);
        let policy = match policy_override {
            Some(policy) => policy,
            None => StartupTopologyPolicy::resolve(distributed, local_endpoint_host.is_some())?,
        };
        if local_endpoint_host.is_some() && (!all_distributed || !policy.is_orchestrated()) {
            return Err(unsupported_explicit_host());
        }
        info!(
            target: "rustfs::ecstore::endpoints",
            mode = ?policy.mode,
            wait_timeout = ?policy.wait_timeout,
            retry_max_delay = ?policy.retry_max_delay,
            distributed,
            "resolved startup topology convergence policy"
        );

        let convergence_started = Instant::now();
        let dns_retry_deadline = DnsRetryDeadline::new(policy.wait_timeout, policy.retry_max_delay);
        let resolved_hosts = if let Some(local_endpoint_host) = local_endpoint_host {
            pool_endpoint_list.update_is_local_from_explicit_host(disks_layout, server_addr.port(), local_endpoint_host)?;
            HashMap::new()
        } else {
            pool_endpoint_list
                .resolve_startup_hosts(server_addr.port(), &dns_retry_deadline, lookup_startup_host_ips)
                .await?
        };

        let mut total_endpoints = 0;
        let mut local_endpoints = 0;
        for endpoints in pool_endpoint_list.inner.iter_mut() {
            // Check whether same path is not used in endpoints of a host on different port.
            // This relies on resolving every host to its IP set, which can flap while a
            // Kubernetes headless service is still publishing records; defer it in
            // orchestrated mode and re-run the DNS-independent checks below.
            if !policy.is_orchestrated() {
                let mut path_ip_map: HashMap<String, Cow<'_, HashSet<IpAddr>>> = HashMap::new();
                for ep in endpoints.as_ref() {
                    let Some(host) = ep.url.host_str().and_then(|host| resolved_hosts.get(host)) else {
                        continue;
                    };
                    let path = ep.get_file_path();
                    match path_ip_map.entry(path) {
                        Entry::Occupied(mut e) => {
                            if !e.get().is_disjoint(&host.addresses) {
                                return Err(Error::other(format!(
                                    "same path '{}' can not be served by different port on same address",
                                    e.key()
                                )));
                            }
                            e.get_mut().to_mut().extend(&host.addresses);
                        }
                        Entry::Vacant(e) => {
                            e.insert(Cow::Borrowed(&host.addresses));
                        }
                    }
                }
            }

            // Check whether same path is used for more than 1 local endpoints.
            let mut local_path_set = HashSet::new();
            for ep in endpoints.as_ref() {
                if !ep.is_local {
                    continue;
                }

                let path = ep.get_file_path();
                if local_path_set.contains(&path) {
                    return Err(Error::other(format!(
                        "path '{path}' cannot be served by different address on same server"
                    )));
                }
                local_path_set.insert(path);
            }

            // Here all endpoints are URL style.
            let mut local_server_host_set = HashSet::new();
            let mut local_port_set = HashSet::new();
            let mut local_endpoint_count = 0;

            for ep in endpoints.as_ref() {
                if ep.is_local && ep.url.has_host() {
                    local_server_host_set.insert(ep.url.host());
                    local_port_set.insert(ep.url.port());
                    local_endpoint_count += 1;
                }
            }

            // All endpoints are pointing to local host
            if endpoints.as_ref().len() == local_endpoint_count {
                // If all endpoints have same port number, Just treat it as local erasure setup
                // using URL style endpoints.
                if local_port_set.len() == 1 && local_server_host_set.len() > 1 {
                    return Err(Error::other("all local endpoints should not have different hostnames/ips"));
                }
            }

            // Add missing port in all endpoints.
            total_endpoints += endpoints.as_ref().len();
            for ep in endpoints.as_mut() {
                local_endpoints += usize::from(ep.is_local);
                if !ep.url.has_host() {
                    unique_args.insert(format!("localhost:{}", server_addr.port()));
                    continue;
                }
                if ep.url.port().is_none() && local_endpoint_host.is_none() {
                    let _ = ep.url.set_port(Some(server_addr.port()));
                }
                unique_args.insert(ep.host_port());
            }
        }

        let setup_type = match pool_endpoint_list.as_ref()[0].as_ref()[0].get_type() {
            EndpointType::Path => {
                if total_endpoints == 1 {
                    SetupType::ErasureSD
                } else {
                    SetupType::Erasure
                }
            }
            EndpointType::Url => match unique_args.len() {
                1 if total_endpoints == 1 => SetupType::ErasureSD,
                1 => SetupType::Erasure,
                _ => SetupType::DistErasure,
            },
        };

        // A storage member can belong to just one pool, but it must own a slot somewhere in the topology.
        if local_endpoints == 0 {
            let local_port = server_addr.port();
            if local_endpoint_host.is_some() {
                return Err(Error::other(format!(
                    "{ENV_LOCAL_ENDPOINT_HOST} does not match any distributed endpoint on the local server port {local_port}"
                )));
            }
            return Err(Error::new(
                ErrorKind::InvalidInput,
                format!(
                    "no local storage endpoints on the local server port {local_port}; \
                     check that a host in RUSTFS_VOLUMES resolves to a local interface and uses the RUSTFS_ADDRESS port"
                ),
            ));
        }

        validate_local_physical_disk_independence(pool_endpoint_list.as_ref())?;
        pool_endpoint_list.setup_type = setup_type;
        info!(
            target: "rustfs::ecstore::endpoints",
            mode = ?policy.mode,
            elapsed_ms = convergence_started.elapsed().as_millis() as u64,
            total_endpoints,
            local_endpoints,
            setup_type = ?pool_endpoint_list.setup_type,
            "startup topology converged"
        );

        Ok(pool_endpoint_list)
    }

    // Keep each successful answer for the whole startup so all drives and path checks agree.
    async fn resolve_startup_hosts(
        &mut self,
        local_port: u16,
        dns_retry_deadline: &DnsRetryDeadline,
        resolve: impl for<'a> AsyncFn(Host<&'a str>) -> Result<HashSet<IpAddr>>,
    ) -> Result<HashMap<String, ResolvedStartupHost>> {
        let mut resolved_hosts: HashMap<String, ResolvedStartupHost> = HashMap::new();
        for endpoints in self.inner.iter_mut() {
            for ep in endpoints.as_mut() {
                let (Some(host_name), Some(host)) = (ep.url.host_str(), ep.url.host()) else {
                    ep.is_local = true;
                    continue;
                };
                let is_local = if let Some(resolved) = resolved_hosts.get(host_name) {
                    resolved.is_local
                } else {
                    let addresses = resolve_startup_host_with_retry(host, &ep.to_string(), dns_retry_deadline, &resolve).await?;
                    let is_local = addresses.iter().any(is_local_ip);
                    resolved_hosts.insert(host_name.to_owned(), ResolvedStartupHost { addresses, is_local });
                    is_local
                };
                ep.is_local = is_local && ep.url.port().is_none_or(|port| port == local_port);
            }
        }

        Ok(resolved_hosts)
    }

    fn update_is_local_from_explicit_host(
        &mut self,
        disks_layout: &DisksLayout,
        local_port: u16,
        raw_local_host: &str,
    ) -> Result<()> {
        let local_host = parse_explicit_local_endpoint_host(raw_local_host)?;
        let mut host_path_ports = HashMap::new();
        debug_assert_eq!(self.inner.len(), disks_layout.pools.len());

        for (endpoints, pool_layout) in self.inner.iter_mut().zip(&disks_layout.pools) {
            debug_assert_eq!(endpoints.as_ref().len(), pool_layout.iter().map(Vec::len).sum::<usize>());
            for (endpoint, raw_endpoint) in endpoints.as_mut().iter_mut().zip(pool_layout.iter().flatten()) {
                let endpoint_host = match endpoint.url.host().map(|host| host.to_owned()) {
                    Some(Host::Domain(domain)) => {
                        let canonical_domain = domain_without_optional_trailing_dot(&domain)
                            .ok_or_else(|| {
                                Error::new(
                                    ErrorKind::InvalidInput,
                                    "explicit local endpoint identity requires canonical endpoint hostnames",
                                )
                            })?
                            .to_string();
                        Host::Domain(canonical_domain)
                    }
                    Some(host) => host,
                    None => {
                        return Err(Error::other(
                            "explicit local endpoint identity requires every distributed endpoint to have a host",
                        ));
                    }
                };
                let explicit_port = explicit_url_port(raw_endpoint)?;
                let endpoint_port = explicit_port.unwrap_or(local_port);
                if explicit_port.is_none() {
                    let _ = endpoint.url.set_port(Some(local_port));
                }
                let path = endpoint.get_file_path();
                endpoint.is_local = endpoint_host == local_host && endpoint_port == local_port;
                match host_path_ports.entry((endpoint_host, path)) {
                    Entry::Occupied(entry) if *entry.get() != endpoint_port => {
                        return Err(Error::other(
                            "same path can not be served by different port on the same explicit endpoint host",
                        ));
                    }
                    Entry::Occupied(_) => {
                        return Err(Error::other("duplicate distributed endpoint after explicit host normalization"));
                    }
                    Entry::Vacant(entry) => {
                        entry.insert(endpoint_port);
                    }
                }
            }
        }

        Ok(())
    }
}

const DNS_RETRY_BASE_DELAY: Duration = Duration::from_millis(500);
#[allow(
    dead_code,
    reason = "retry-cap bound asserted by this file's dns_retry_delay tests (backlog#1823)"
)]
const DNS_RETRY_MAX_DELAY: Duration = Duration::from_secs(8);
const DNS_RETRY_JITTER_PERCENT: u64 = 20;
/// Minimum spacing between "still retrying" warnings so a long orchestrated
/// wait does not flood the log with one line per backoff tick.
const TOPOLOGY_WARN_THROTTLE: Duration = Duration::from_secs(30);

#[cfg(test)]
static FORCED_LOCAL_HOST_RESOLUTION_TIMEOUTS: LazyLock<Mutex<HashSet<String>>> = LazyLock::new(|| Mutex::new(HashSet::new()));

#[cfg(test)]
struct LocalHostResolutionTimeoutGuard {
    hosts: Vec<String>,
}

#[cfg(test)]
impl Drop for LocalHostResolutionTimeoutGuard {
    fn drop(&mut self) {
        let mut forced_hosts = FORCED_LOCAL_HOST_RESOLUTION_TIMEOUTS
            .lock()
            .expect("local-host test resolver mutex poisoned");
        for host in &self.hosts {
            forced_hosts.remove(host);
        }
    }
}

#[cfg(test)]
fn force_local_host_resolution_timeout_for_test(hosts: &[&str]) -> LocalHostResolutionTimeoutGuard {
    let hosts = hosts.iter().map(|host| (*host).to_string()).collect::<Vec<_>>();
    let mut forced_hosts = FORCED_LOCAL_HOST_RESOLUTION_TIMEOUTS
        .lock()
        .expect("local-host test resolver mutex poisoned");
    forced_hosts.extend(hosts.iter().cloned());
    LocalHostResolutionTimeoutGuard { hosts }
}

#[cfg(test)]
fn local_host_resolution_timeout_forced(host: &Host<&str>) -> bool {
    let host = match host {
        Host::Domain(domain) => (*domain).to_string(),
        Host::Ipv4(ip) => ip.to_string(),
        Host::Ipv6(ip) => ip.to_string(),
    };
    FORCED_LOCAL_HOST_RESOLUTION_TIMEOUTS
        .lock()
        .expect("local-host test resolver mutex poisoned")
        .contains(&host)
}

#[cfg(test)]
static FORCED_KERNEL_HOSTNAME: LazyLock<Mutex<Option<String>>> = LazyLock::new(|| Mutex::new(None));

#[cfg(test)]
struct KernelHostnameOverrideGuard;

#[cfg(test)]
impl Drop for KernelHostnameOverrideGuard {
    fn drop(&mut self) {
        *FORCED_KERNEL_HOSTNAME
            .lock()
            .expect("kernel-hostname test override mutex poisoned") = None;
    }
}

/// Overrides the kernel hostname seen by Kubernetes endpoint-identity
/// inference so tests stay deterministic on hosts whose kernel hostname is
/// not a DNS name (e.g. macOS with a DHCP-assigned IP-literal hostname).
#[cfg(test)]
fn force_kernel_hostname_for_test(hostname: &str) -> KernelHostnameOverrideGuard {
    *FORCED_KERNEL_HOSTNAME
        .lock()
        .expect("kernel-hostname test override mutex poisoned") = Some(hostname.to_string());
    KernelHostnameOverrideGuard
}

fn kernel_hostname_for_endpoint_identity() -> Result<String> {
    #[cfg(test)]
    if let Some(hostname) = FORCED_KERNEL_HOSTNAME
        .lock()
        .expect("kernel-hostname test override mutex poisoned")
        .clone()
    {
        return Ok(hostname);
    }

    hostname::get()
        .map_err(|err| Error::other(format!("failed to read the kernel hostname for Kubernetes endpoint identity: {err}")))?
        .into_string()
        .map_err(|_| Error::new(ErrorKind::InvalidData, "kernel hostname is not valid UTF-8"))
}

async fn lookup_startup_host_ips(host: Host<&str>) -> Result<HashSet<IpAddr>> {
    #[cfg(test)]
    if local_host_resolution_timeout_forced(&host) {
        return Err(Error::new(ErrorKind::TimedOut, "resolver timeout"));
    }

    match host {
        Host::Domain(domain) => Ok(tokio::net::lookup_host((domain, 0)).await?.map(|addr| addr.ip()).collect()),
        Host::Ipv4(ip) => Ok(HashSet::from([IpAddr::V4(ip)])),
        Host::Ipv6(ip) => Ok(HashSet::from([IpAddr::V6(ip)])),
    }
}

struct DnsRetryDeadline {
    started: TokioInstant,
    timeout: Duration,
    max_delay: Duration,
}

impl DnsRetryDeadline {
    fn new(timeout: Duration, max_delay: Duration) -> Self {
        Self {
            started: TokioInstant::now(),
            timeout,
            max_delay,
        }
    }

    fn timeout(&self) -> Duration {
        self.timeout
    }

    fn elapsed(&self) -> Duration {
        self.started.elapsed()
    }

    fn expires_at(&self) -> Option<TokioInstant> {
        // Zero means one lookup with no retries. MAX is the unbounded orchestrated policy.
        if matches!(self.timeout, Duration::ZERO | Duration::MAX) {
            return None;
        }
        self.started.checked_add(self.timeout)
    }

    fn bounded_delay(&self, delay: Duration) -> Option<Duration> {
        let remaining = self.timeout.saturating_sub(self.started.elapsed());
        if remaining.is_zero() {
            return None;
        }

        Some(delay.min(remaining))
    }
}

async fn retry_dns_operation<T, Resolve, ResolveFut, Sleep, SleepFut, PermanentError, TimeoutError, RetryLog>(
    mut resolve: Resolve,
    mut sleep: Sleep,
    dns_retry_deadline: &DnsRetryDeadline,
    mut permanent_error: PermanentError,
    mut timeout_error: TimeoutError,
    mut retry_log: RetryLog,
) -> Result<T>
where
    Resolve: FnMut() -> ResolveFut,
    ResolveFut: Future<Output = Result<T>>,
    Sleep: FnMut(Duration) -> SleepFut,
    SleepFut: Future<Output = ()>,
    PermanentError: FnMut(Error) -> Error,
    TimeoutError: FnMut(u32, Duration, Error) -> Error,
    RetryLog: FnMut(u32, Duration, Duration, &Error),
{
    let mut attempts: u32 = 0;
    let result = {
        let retry = async {
            let mut last_warn: Option<Instant> = None;
            loop {
                attempts += 1;
                let err = match resolve().await {
                    Ok(value) => return Ok(value),
                    Err(err) if is_retryable_dns_error(&err) => err,
                    Err(err) => return Err(permanent_error(err)),
                };
                let Some(delay) = dns_retry_deadline.bounded_delay(dns_retry_delay(attempts, dns_retry_deadline.max_delay))
                else {
                    return Err(timeout_error(attempts, dns_retry_deadline.timeout(), err));
                };

                // Throttle "still retrying" warnings so a long orchestrated wait
                // does not emit one line per backoff tick.
                if attempts == 1 || last_warn.is_none_or(|t| t.elapsed() >= TOPOLOGY_WARN_THROTTLE) {
                    last_warn = Some(Instant::now());
                    retry_log(attempts, delay, dns_retry_deadline.elapsed(), &err);
                }
                sleep(delay).await;
            }
        };

        match dns_retry_deadline.expires_at() {
            Some(expires_at) if expires_at <= TokioInstant::now() => None,
            Some(expires_at) => tokio::select! {
                biased;
                () = sleep_until(expires_at) => None,
                result = retry => Some(result),
            },
            None => Some(retry.await),
        }
    };
    result.unwrap_or_else(|| {
        Err(timeout_error(
            attempts,
            dns_retry_deadline.timeout(),
            Error::new(ErrorKind::TimedOut, "startup DNS deadline elapsed"),
        ))
    })
}

/// Action-oriented tail shared by topology convergence timeout errors so a
/// bounded-mode failure tells the operator what to check and how to opt into
/// waiting.
const TOPOLOGY_TIMEOUT_HINT: &str = "check DNS and /etc/hosts resolution, the http/https scheme and port in RUSTFS_VOLUMES, \
and that all peer nodes have started; on Kubernetes/orchestrated deployments set \
RUSTFS_STARTUP_TOPOLOGY_WAIT_MODE=orchestrated to keep waiting instead of exiting";

async fn resolve_startup_host_with_retry(
    host: Host<&str>,
    context: &str,
    dns_retry_deadline: &DnsRetryDeadline,
    resolve: &impl for<'a> AsyncFn(Host<&'a str>) -> Result<HashSet<IpAddr>>,
) -> Result<HashSet<IpAddr>> {
    retry_dns_operation(
        || resolve(host.clone()),
        async_sleep,
        dns_retry_deadline,
        |err| Error::other(format!("endpoint '{context}' local-host detection failed for host '{host}': {err}")),
        |attempts, timeout, err| {
            let kind = if timeout.is_zero() {
                ErrorKind::Other
            } else {
                ErrorKind::TimedOut
            };
            Error::new(
                kind,
                format!(
                    "endpoint '{context}' local-host detection did not converge for host '{host}' after {attempts} attempts \
over {timeout:?} (stage=local_host_detection): {err}. {TOPOLOGY_TIMEOUT_HINT}"
                ),
            )
        },
        |attempts, delay, elapsed, err| {
            warn!(
                target = "rustfs::ecstore::endpoints",
                stage = "local_host_detection",
                context = %context,
                host = %host,
                attempt = attempts,
                delay_ms = delay.as_millis(),
                elapsed_ms = elapsed.as_millis(),
                error = %err,
                "retrying endpoint local-host detection after temporary DNS error"
            );
        },
    )
    .await
    .inspect_err(|err| {
        error!(
            target: "rustfs::ecstore::endpoints",
            event = EVENT_STARTUP_ENDPOINT_DNS_FAILED,
            component = LOG_COMPONENT_ECSTORE,
            subsystem = LOG_SUBSYSTEM_ENDPOINT_TOPOLOGY,
            state = "failed",
            host = %host,
            error_kind = ?err.kind(),
            "Startup endpoint DNS resolution failed"
        );
    })
}

fn is_retryable_dns_error(err: &Error) -> bool {
    if matches!(err.kind(), ErrorKind::Interrupted | ErrorKind::WouldBlock | ErrorKind::TimedOut) {
        return true;
    }

    if err.raw_os_error().is_some_and(is_retryable_dns_raw_os_error) {
        return true;
    }

    let message = err.to_string().trim().to_ascii_lowercase();
    // Kubernetes and Docker DNS records can be observed as negative lookups
    // while headless service records are still propagating during startup.
    matches!(
        message.as_str(),
        "temporary failure in name resolution"
            | "failed to lookup address information: temporary failure in name resolution"
            | "name or service not known"
            | "failed to lookup address information: name or service not known"
            | "name does not resolve"
            | "failed to lookup address information: name does not resolve"
            | "no such host"
            | "no such host is known."
            | "nodename nor servname provided, or not known"
            | "failed to lookup address information: nodename nor servname provided, or not known"
    )
}

fn is_retryable_dns_raw_os_error(code: i32) -> bool {
    if matches!(code, -3 | -2 | 11001 | 11002 | 11004) {
        return true;
    }

    cfg!(any(
        target_os = "macos",
        target_os = "ios",
        target_os = "freebsd",
        target_os = "openbsd",
        target_os = "netbsd",
        target_os = "dragonfly"
    )) && matches!(code, 2 | 8)
}

fn explicit_url_port(raw: &str) -> Result<Option<u16>> {
    let invalid = || {
        Error::new(
            ErrorKind::InvalidInput,
            "explicit local endpoint identity requires canonical HTTP(S) endpoint URLs",
        )
    };
    if raw.trim() != raw || raw.contains('\\') || raw.bytes().any(|byte| byte.is_ascii_control()) {
        return Err(invalid());
    }

    let (scheme, remainder) = raw.split_once("://").ok_or_else(invalid)?;
    if !scheme.eq_ignore_ascii_case("http") && !scheme.eq_ignore_ascii_case("https") {
        return Err(invalid());
    }
    let authority = remainder
        .split('/')
        .next()
        .filter(|authority| !authority.is_empty())
        .ok_or_else(invalid)?;
    if authority.contains('@') {
        return Err(invalid());
    }

    let port = if let Some(bracketed) = authority.strip_prefix('[') {
        let (_, suffix) = bracketed.split_once(']').ok_or_else(invalid)?;
        if suffix.is_empty() {
            return Ok(None);
        }
        suffix.strip_prefix(':').ok_or_else(invalid)?
    } else if let Some((_, port)) = authority.rsplit_once(':') {
        port
    } else {
        return Ok(None);
    };

    port.parse().map(Some).map_err(|_| invalid())
}

const MAX_SCHEME_IDENTITY_EXPANDED_ENDPOINTS: usize = 65_536;

fn http_scheme_prefix(raw: &str) -> Option<&'static str> {
    if raw.get(..7).is_some_and(|prefix| prefix.eq_ignore_ascii_case("http://")) {
        Some("http")
    } else if raw.get(..8).is_some_and(|prefix| prefix.eq_ignore_ascii_case("https://")) {
        Some("https")
    } else {
        None
    }
}

/// Returns `true` when two concrete HTTP/HTTPS endpoint URLs refer to the exact
/// same `(host, explicit_port, normalized_path)` endpoint while allowing the
/// scheme to differ between `http` and `https`.
pub fn url_endpoints_match_modulo_http_scheme(left_raw: &str, right_raw: &str) -> bool {
    let (Ok(left_port), Ok(right_port)) = (explicit_url_port(left_raw), explicit_url_port(right_raw)) else {
        return false;
    };
    if left_port != right_port {
        return false;
    }
    let (Ok(left_ep), Ok(right_ep)) = (Endpoint::try_from(left_raw), Endpoint::try_from(right_raw)) else {
        return false;
    };
    left_ep.get_type() == EndpointType::Url
        && right_ep.get_type() == EndpointType::Url
        && left_ep.url.host() == right_ep.url.host()
        && left_ep.url.path() == right_ep.url.path()
}

fn expand_http_pool_cmd_line_endpoints(cmd_line: &str) -> Option<Vec<String>> {
    if cmd_line.is_empty()
        || cmd_line.trim() != cmd_line
        || cmd_line.contains('\\')
        || cmd_line.bytes().any(|byte| byte.is_ascii_control())
    {
        return None;
    }
    let tokens: Vec<&str> = cmd_line.split(' ').collect();
    if tokens.is_empty() || tokens.iter().any(|token| token.is_empty()) {
        return None;
    }
    let first_scheme = http_scheme_prefix(tokens[0])?;
    if tokens[1..]
        .iter()
        .any(|token| http_scheme_prefix(token) != Some(first_scheme))
    {
        return None;
    }

    let uses_ellipses = rustfs_utils::string::has_ellipses(&tokens);
    if uses_ellipses {
        if tokens.iter().any(|token| !rustfs_utils::string::has_ellipses(&[*token])) {
            return None;
        }
        let mut patterns = Vec::with_capacity(tokens.len());
        let mut total_expanded = 0usize;
        for token in &tokens {
            let arg_pattern = rustfs_utils::string::find_ellipses_patterns(token).ok()?;
            let count = arg_pattern
                .as_ref()
                .iter()
                .try_fold(1usize, |acc, pat| acc.checked_mul(pat.len()))?;
            total_expanded = total_expanded.checked_add(count)?;
            if total_expanded == 0 || total_expanded > MAX_SCHEME_IDENTITY_EXPANDED_ENDPOINTS {
                return None;
            }
            patterns.push(arg_pattern);
        }
        let mut expanded = Vec::with_capacity(total_expanded);
        for arg_pattern in &patterns {
            for parts in arg_pattern.expand() {
                expanded.push(parts.join(""));
            }
        }
        Some(expanded)
    } else {
        if tokens.len() > MAX_SCHEME_IDENTITY_EXPANDED_ENDPOINTS {
            return None;
        }
        Some(tokens.into_iter().map(str::to_owned).collect())
    }
}

/// Returns `true` when two pool `cmd_line` specifications use the same syntax
/// style (ellipsis vs. explicit URL list) and expand to the exact same ordered
/// sequence of `(host, explicit_port, normalized_path)` HTTP(S) endpoints,
/// differing only in `http` vs. `https` scheme (or domain ASCII casing).
pub fn pool_cmd_lines_match_modulo_http_scheme(left_cmd: &str, right_cmd: &str) -> bool {
    let left_tokens: Vec<&str> = left_cmd.split(' ').collect();
    let right_tokens: Vec<&str> = right_cmd.split(' ').collect();
    if left_tokens.len() != right_tokens.len()
        || rustfs_utils::string::has_ellipses(&left_tokens) != rustfs_utils::string::has_ellipses(&right_tokens)
    {
        return false;
    }
    let (Some(left_expanded), Some(right_expanded)) = (
        expand_http_pool_cmd_line_endpoints(left_cmd),
        expand_http_pool_cmd_line_endpoints(right_cmd),
    ) else {
        return false;
    };
    !left_expanded.is_empty()
        && left_expanded.len() == right_expanded.len()
        && left_expanded
            .iter()
            .zip(&right_expanded)
            .all(|(left, right)| url_endpoints_match_modulo_http_scheme(left, right))
}

/// Returns the alternate HTTP/HTTPS `cmd_line` (swapping `http://` <-> `https://`
/// on every token) when `cmd_line` consists of uniform HTTP(S) URL tokens.
pub fn alternate_http_scheme_pool_cmd_line(cmd_line: &str) -> Option<String> {
    if cmd_line.is_empty()
        || cmd_line.trim() != cmd_line
        || cmd_line.contains('\\')
        || cmd_line.bytes().any(|byte| byte.is_ascii_control())
    {
        return None;
    }
    let tokens: Vec<&str> = cmd_line.split(' ').collect();
    if tokens.is_empty() || tokens.iter().any(|token| token.is_empty()) {
        return None;
    }
    let first_scheme = http_scheme_prefix(tokens[0])?;
    let mut swapped = Vec::with_capacity(tokens.len());
    for token in tokens {
        if http_scheme_prefix(token) != Some(first_scheme) {
            return None;
        }
        if first_scheme == "http" {
            swapped.push(format!("https://{}", &token[7..]));
        } else {
            swapped.push(format!("http://{}", &token[8..]));
        }
    }
    Some(swapped.join(" "))
}

fn is_url_topology_with_non_literal_hosts(disks_layout: &DisksLayout) -> Result<bool> {
    let mut endpoints = disks_layout
        .pools
        .iter()
        .flat_map(|pool| pool.iter().flatten())
        .map(|endpoint| Endpoint::try_from(endpoint.as_str()));
    let Some(first) = endpoints.next().transpose()? else {
        return Ok(false);
    };
    if first.get_type() != EndpointType::Url {
        return Ok(false);
    }
    for endpoint in std::iter::once(Ok(first)).chain(endpoints) {
        if !matches!(endpoint?.url.host(), Some(Host::Ipv4(_) | Host::Ipv6(_))) {
            return Ok(true);
        }
    }
    Ok(false)
}

fn infer_kubernetes_local_endpoint_host(
    disks_layout: &DisksLayout,
    local_port: u16,
    raw_kernel_hostname: &str,
) -> Result<Option<String>> {
    let raw_kernel_hostname = raw_kernel_hostname.trim();
    let Host::Domain(kernel_hostname) = Host::parse(raw_kernel_hostname)
        .map_err(|_| Error::new(ErrorKind::InvalidData, "kernel hostname is not a valid DNS name"))?
    else {
        return Err(Error::new(
            ErrorKind::InvalidData,
            "kernel hostname must be a DNS name for Kubernetes endpoint inference",
        ));
    };
    let kernel_hostname = domain_without_optional_trailing_dot(&kernel_hostname)
        .filter(|hostname| !hostname.contains('*'))
        .ok_or_else(|| Error::new(ErrorKind::InvalidData, "kernel hostname is not a canonical DNS name"))?;
    let kernel_hostname_is_fqdn = kernel_hostname.contains('.');
    let mut candidates = HashSet::new();

    for raw_endpoint in disks_layout.pools.iter().flat_map(|pool| pool.iter().flatten()) {
        let endpoint = Endpoint::try_from(raw_endpoint.as_str())?;
        let Some(Host::Domain(endpoint_host)) = endpoint.url.host() else {
            continue;
        };
        let endpoint_host = domain_without_optional_trailing_dot(endpoint_host)
            .ok_or_else(|| Error::new(ErrorKind::InvalidInput, "distributed endpoint host is not canonical"))?;
        let hostname_matches = if kernel_hostname_is_fqdn {
            endpoint_host == kernel_hostname
        } else {
            endpoint_host.split('.').next() == Some(kernel_hostname)
        };
        if !hostname_matches {
            continue;
        }

        let endpoint_port = explicit_url_port(raw_endpoint)?.unwrap_or(local_port);
        if endpoint_port == local_port {
            candidates.insert(endpoint_host.to_string());
        }
    }

    match candidates.len() {
        0 => Ok(None),
        1 => Ok(candidates.into_iter().next()),
        _ => Err(Error::new(
            ErrorKind::InvalidInput,
            "kernel hostname matches multiple distributed endpoint hosts; set RUSTFS_LOCAL_ENDPOINT_HOST explicitly",
        )),
    }
}

fn parse_explicit_local_endpoint_host(raw: &str) -> Result<Host<String>> {
    let invalid = || {
        Error::other(format!(
            "{ENV_LOCAL_ENDPOINT_HOST} must contain exactly one host without a scheme, port, or path"
        ))
    };
    let raw = raw.trim();
    if raw.is_empty() {
        return Err(invalid());
    }

    let host = Host::parse(raw).map_err(|_| invalid())?;
    let host = match host {
        Host::Domain(domain) => Host::Domain(domain_without_optional_trailing_dot(&domain).ok_or_else(invalid)?.to_string()),
        host => host,
    };
    if matches!(&host, Host::Domain(domain) if domain.contains('*'))
        || matches!(&host, Host::Ipv4(ip) if ip.is_unspecified())
        || matches!(&host, Host::Ipv6(ip) if ip.is_unspecified()
            || ip.to_ipv4_mapped().is_some_and(|mapped| mapped.is_unspecified()))
    {
        return Err(Error::other(format!(
            "{ENV_LOCAL_ENDPOINT_HOST} must not be a wildcard or unspecified address"
        )));
    }

    Ok(host)
}

fn domain_without_optional_trailing_dot(domain: &str) -> Option<&str> {
    let canonical = domain.strip_suffix('.').unwrap_or(domain);
    (!canonical.is_empty() && !canonical.ends_with('.')).then_some(canonical)
}

fn dns_retry_delay(attempt: u32, max_delay: Duration) -> Duration {
    let capped_attempt = attempt.saturating_sub(1).min(10);
    let raw_delay = DNS_RETRY_BASE_DELAY.saturating_mul(1_u32 << capped_attempt);
    apply_jitter(raw_delay.min(max_delay))
}

fn apply_jitter(delay: Duration) -> Duration {
    let delay_ms = u64::try_from(delay.as_millis()).unwrap_or(u64::MAX);
    if delay_ms == 0 {
        return delay;
    }

    let jitter_window_ms = delay_ms.saturating_mul(DNS_RETRY_JITTER_PERCENT) / 100;
    if jitter_window_ms == 0 {
        return delay;
    }

    let jitter_ms = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .ok()
        .map_or(0, |ts| u64::from(ts.subsec_nanos()) % (2 * jitter_window_ms + 1));

    if jitter_ms >= jitter_window_ms {
        delay + Duration::from_millis(jitter_ms - jitter_window_ms)
    } else {
        delay.saturating_sub(Duration::from_millis(jitter_window_ms - jitter_ms))
    }
}

/// How startup treats recoverable DNS/local-host resolution failures while a
/// multi-node cluster is still converging.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum StartupTopologyWaitMode {
    /// Kubernetes/orchestrated: wait effectively indefinitely so the process
    /// stays Running (readiness stays false) instead of exiting and driving a
    /// pod restart loop. DNS-IP cross-validation is deferred here because
    /// headless-service records can still be flapping.
    Orchestrated,
    /// Bare-metal/VM multi-node: wait for a bounded window then fail with an
    /// actionable error, so a wrong host/port is not masked by endless waiting.
    Bounded,
    /// CI/local debugging: fail fast on the first non-transient resolution error.
    FailFast,
}

/// Resolved startup topology convergence policy: the wait mode plus the derived
/// timeout and per-attempt backoff cap.
#[derive(Debug, Clone, Copy)]
pub(crate) struct StartupTopologyPolicy {
    mode: StartupTopologyWaitMode,
    wait_timeout: Duration,
    retry_max_delay: Duration,
}

impl StartupTopologyPolicy {
    /// Resolves the policy from the environment. `distributed` is true when the
    /// endpoints are URL style (the only ones that resolve hostnames).
    fn resolve(distributed: bool, explicit_local_host: bool) -> Result<Self> {
        // `KUBERNETES_SERVICE_HOST` is platform-injected, so probe it directly
        // rather than through the RUSTFS/MINIO config alias helpers.
        Self::resolve_from(
            get_env_opt_str(ENV_STARTUP_TOPOLOGY_WAIT_MODE).as_deref(),
            std::env::var_os(ENV_KUBERNETES_SERVICE_HOST).is_some(),
            distributed,
            get_env_opt_str(ENV_STARTUP_TOPOLOGY_WAIT_TIMEOUT).as_deref(),
            get_env_opt_str(ENV_STARTUP_TOPOLOGY_RETRY_MAX_DELAY).as_deref(),
            explicit_local_host,
        )
    }

    /// Pure resolution used by both [`resolve`](Self::resolve) and tests.
    fn resolve_from(
        mode_env: Option<&str>,
        kubernetes: bool,
        distributed: bool,
        timeout_env: Option<&str>,
        max_delay_env: Option<&str>,
        explicit_local_host: bool,
    ) -> Result<Self> {
        let mode_env = mode_env.map(|value| value.trim().to_ascii_lowercase());
        let auto_mode = || {
            if !distributed {
                StartupTopologyWaitMode::FailFast
            } else if kubernetes {
                StartupTopologyWaitMode::Orchestrated
            } else {
                StartupTopologyWaitMode::Bounded
            }
        };
        let mode = match mode_env.as_deref() {
            Some("orchestrated") => StartupTopologyWaitMode::Orchestrated,
            Some("bounded") => StartupTopologyWaitMode::Bounded,
            Some("fail-fast") | Some("failfast") | Some("strict") => StartupTopologyWaitMode::FailFast,
            None | Some("") | Some("auto") => auto_mode(),
            // RUSTFS_COMPAT_TODO(rustfs-5416-wait-mode): Preserve unknown-mode auto fallback without an anchor. Remove after every supported direct-upgrade chart validates this setting.
            Some(_) if !explicit_local_host => auto_mode(),
            Some(_) => {
                return Err(Error::new(
                    ErrorKind::InvalidInput,
                    format!(
                        "invalid {ENV_STARTUP_TOPOLOGY_WAIT_MODE}; expected auto, orchestrated, bounded, fail-fast, failfast, or strict"
                    ),
                ));
            }
        };

        let parsed_retry_max_delay = max_delay_env.and_then(parse_wait_duration);
        if parsed_retry_max_delay.is_some_and(|duration| duration.is_zero()) {
            // RUSTFS_COMPAT_TODO(rustfs-5416-zero-retry-delay): Keep zero on the safe default during direct upgrades. Remove after supported configurations no longer rely on the historical parser.
            warn!(
                event = "startup_topology_zero_retry_delay_defaulted",
                component = "ecstore",
                subsystem = "endpoint_topology",
                state = "compat_default",
                "zero startup topology retry delay was replaced with the safe default"
            );
        }
        let retry_max_delay = parsed_retry_max_delay
            .filter(|duration| !duration.is_zero())
            .unwrap_or(Duration::from_secs(DEFAULT_STARTUP_TOPOLOGY_RETRY_MAX_DELAY_SECS));

        let wait_timeout = match mode {
            // Effectively unbounded unless the operator sets an explicit cap.
            StartupTopologyWaitMode::Orchestrated => timeout_env.and_then(parse_wait_duration).unwrap_or(Duration::MAX),
            StartupTopologyWaitMode::Bounded => timeout_env
                .and_then(parse_wait_duration)
                .unwrap_or(Duration::from_secs(DEFAULT_STARTUP_TOPOLOGY_WAIT_TIMEOUT_SECS)),
            // Zero window: the first transient error fails immediately.
            StartupTopologyWaitMode::FailFast => Duration::ZERO,
        };

        Ok(Self {
            mode,
            wait_timeout,
            retry_max_delay,
        })
    }

    fn is_orchestrated(&self) -> bool {
        matches!(self.mode, StartupTopologyWaitMode::Orchestrated)
    }
}

/// Parses a wait/delay duration such as `3m`, `90s`, `500ms`, `2h`, or a bare
/// number of seconds. Returns `None` for empty or malformed input so callers
/// fall back to their default.
fn parse_wait_duration(raw: &str) -> Option<Duration> {
    let raw = raw.trim();
    if raw.is_empty() {
        return None;
    }

    if let Ok(secs) = raw.parse::<u64>() {
        return Some(Duration::from_secs(secs));
    }

    let split = raw.find(|c: char| c.is_ascii_alphabetic())?;
    let value: u64 = raw[..split].trim().parse().ok()?;
    match raw[split..].trim().to_ascii_lowercase().as_str() {
        "ms" => Some(Duration::from_millis(value)),
        "s" | "sec" | "secs" => Some(Duration::from_secs(value)),
        "m" | "min" | "mins" => value.checked_mul(60).map(Duration::from_secs),
        "h" | "hr" | "hrs" => value.checked_mul(3600).map(Duration::from_secs),
        _ => None,
    }
}

/// represent endpoints in a given pool
/// along with its setCount and setDriveCount.
#[derive(Debug, Clone)]
pub struct PoolEndpoints {
    // indicates if endpoints are provided in non-ellipses style
    pub legacy: bool,
    pub set_count: usize,
    pub drives_per_set: usize,
    pub endpoints: Endpoints,
    pub cmd_line: String,
    pub platform: String,
}

/// list of endpoints
#[derive(Debug, Clone, Default)]
pub struct EndpointServerPools(pub Vec<PoolEndpoints>);

impl From<Vec<PoolEndpoints>> for EndpointServerPools {
    fn from(v: Vec<PoolEndpoints>) -> Self {
        Self(v)
    }
}

impl AsRef<Vec<PoolEndpoints>> for EndpointServerPools {
    fn as_ref(&self) -> &Vec<PoolEndpoints> {
        &self.0
    }
}

impl AsMut<Vec<PoolEndpoints>> for EndpointServerPools {
    fn as_mut(&mut self) -> &mut Vec<PoolEndpoints> {
        &mut self.0
    }
}

impl EndpointServerPools {
    pub fn reset(&mut self, eps: Vec<PoolEndpoints>) {
        self.0 = eps;
    }
    pub fn legacy(&self) -> bool {
        self.0.len() == 1 && self.0[0].legacy
    }
    pub fn get_pool_idx(&self, cmd_line: &str) -> Option<usize> {
        for (idx, eps) in self.0.iter().enumerate() {
            if eps.cmd_line.as_str() == cmd_line {
                return Some(idx);
            }
        }
        None
    }
    pub async fn from_volumes(server_addr: &str, endpoints: Vec<String>) -> Result<(EndpointServerPools, SetupType)> {
        let layouts = DisksLayout::from_volumes(endpoints.as_slice())?;

        Self::create_server_endpoints(server_addr, &layouts).await
    }

    pub async fn from_volumes_with_set_drive_count(
        server_addr: &str,
        endpoints: Vec<String>,
        set_drive_count: Option<usize>,
    ) -> Result<(EndpointServerPools, SetupType)> {
        let layouts = match set_drive_count {
            Some(width) => DisksLayout::from_volumes_with_set_drive_count(endpoints.as_slice(), width)?,
            None => DisksLayout::from_volumes(endpoints.as_slice())?,
        };
        Self::create_server_endpoints(server_addr, &layouts).await
    }
    /// validates and creates new endpoints from input args, supports
    /// both ellipses and without ellipses transparently.
    pub async fn create_server_endpoints(
        server_addr: &str,
        disks_layout: &DisksLayout,
    ) -> Result<(EndpointServerPools, SetupType)> {
        let mut local_endpoint_host = get_env_opt_str(ENV_LOCAL_ENDPOINT_HOST);
        let mut policy_override = None;
        let wait_mode = get_env_opt_str(ENV_STARTUP_TOPOLOGY_WAIT_MODE).map(|value| value.trim().to_ascii_lowercase());
        let infer_kubernetes_host = local_endpoint_host.is_none()
            && std::env::var_os(ENV_KUBERNETES_SERVICE_HOST).is_some()
            && matches!(wait_mode.as_deref(), None | Some("") | Some("auto") | Some("orchestrated"))
            && is_url_topology_with_non_literal_hosts(disks_layout)?;
        if infer_kubernetes_host {
            let kernel_hostname = kernel_hostname_for_endpoint_identity()?;
            let local_port = check_local_server_addr(server_addr)?.port();
            match infer_kubernetes_local_endpoint_host(disks_layout, local_port, &kernel_hostname)? {
                Some(inferred_host) => local_endpoint_host = Some(inferred_host),
                None => {
                    // RUSTFS_COMPAT_TODO(rustfs-5416-kubernetes-alias-dns): Keep implicit DNS for pre-anchor Kubernetes aliases. Remove after supported charts always provide an explicit local endpoint host.
                    if matches!(wait_mode.as_deref(), None | Some("") | Some("auto")) {
                        policy_override = Some(StartupTopologyPolicy::resolve_from(
                            Some("bounded"),
                            true,
                            true,
                            get_env_opt_str(ENV_STARTUP_TOPOLOGY_WAIT_TIMEOUT).as_deref(),
                            get_env_opt_str(ENV_STARTUP_TOPOLOGY_RETRY_MAX_DELAY).as_deref(),
                            false,
                        )?);
                    }
                    warn!(
                        event = "kubernetes_endpoint_identity_dns_fallback",
                        component = "ecstore",
                        subsystem = "endpoint_topology",
                        state = "legacy_dns",
                        "kernel hostname did not match a configured endpoint; using compatibility DNS locality"
                    );
                }
            }
        }
        Self::create_server_endpoints_with(server_addr, disks_layout, policy_override, local_endpoint_host.as_deref()).await
    }

    /// Same as [`create_server_endpoints`] but lets tests inject an explicit
    /// startup topology convergence policy and local endpoint host instead of
    /// resolving them from the environment.
    async fn create_server_endpoints_with(
        server_addr: &str,
        disks_layout: &DisksLayout,
        policy_override: Option<StartupTopologyPolicy>,
        local_endpoint_host: Option<&str>,
    ) -> Result<(EndpointServerPools, SetupType)> {
        if disks_layout.pools.is_empty() {
            return Err(Error::other("Invalid arguments specified"));
        }

        let pool_eps =
            PoolEndpointList::create_pool_endpoints_with(server_addr, disks_layout, policy_override, local_endpoint_host).await?;

        let mut ret: EndpointServerPools = Vec::with_capacity(pool_eps.as_ref().len()).into();
        for (i, eps) in pool_eps.inner.into_iter().enumerate() {
            let ep = PoolEndpoints {
                legacy: disks_layout.legacy,
                set_count: disks_layout.get_set_count(i),
                drives_per_set: disks_layout.get_drives_per_set(i),
                endpoints: eps,
                cmd_line: disks_layout.get_cmd_line(i),
                platform: format!("OS: {} | Arch: {}", std::env::consts::OS, std::env::consts::ARCH),
            };

            ret.add(ep)?;
        }

        Ok((ret, pool_eps.setup_type))
    }

    pub fn es_count(&self) -> usize {
        self.0.iter().map(|v| v.set_count).sum()
    }

    /// add pool endpoints
    pub fn add(&mut self, eps: PoolEndpoints) -> Result<()> {
        let mut exits = HashSet::new();
        for peps in self.0.iter() {
            for ep in peps.endpoints.as_ref() {
                exits.insert(ep.to_string());
            }
        }

        for ep in eps.endpoints.as_ref() {
            if exits.contains(&ep.to_string()) {
                return Err(Error::other("duplicate endpoints found"));
            }
        }

        self.0.push(eps);

        Ok(())
    }

    /// returns true if the first endpoint is local.
    pub fn first_local(&self) -> bool {
        self.0
            .first()
            .and_then(|v| v.endpoints.as_ref().first())
            .is_some_and(|v| v.is_local)
    }

    /// returns a sorted list of nodes in this cluster
    pub fn get_nodes(&self) -> Vec<Node> {
        let mut node_map = HashMap::new();

        for pool in self.0.iter() {
            for ep in pool.endpoints.as_ref() {
                let Ok(pool_idx) = usize::try_from(ep.pool_idx) else {
                    continue;
                };

                let n = node_map.entry(ep.host_port()).or_insert_with(|| Node {
                    url: ep.url.clone(),
                    pools: vec![],
                    is_local: ep.is_local,
                    grid_host: ep.grid_host(),
                });

                if !n.pools.contains(&pool_idx) {
                    n.pools.push(pool_idx);
                }
            }
        }

        let mut nodes: Vec<Node> = node_map.into_values().collect();

        nodes.sort_by(|a, b| a.grid_host.cmp(&b.grid_host));

        nodes
    }

    #[instrument]
    pub fn hosts_sorted(&self) -> Vec<Option<XHost>> {
        let peers = self.peer_grid_hosts_sorted();

        let mut ret = vec![None; peers.len()];
        for (i, peer) in peers.into_iter().enumerate() {
            let Some((peer_host_port, _)) = peer else {
                continue;
            };
            let host = match XHost::try_from(peer_host_port) {
                Ok(res) => res,
                Err(err) => {
                    warn!("Xhost parse failed {:?}", err);
                    continue;
                }
            };

            ret[i] = Some(host);
        }

        ret
    }

    pub fn peer_host_ports_sorted(&self) -> Vec<Option<String>> {
        let (mut peers, local) = self.peers();
        let mut ret = vec![None; peers.len()];

        peers.sort();

        for (i, peer) in peers.into_iter().enumerate() {
            if local == peer {
                continue;
            }
            ret[i] = Some(peer);
        }

        ret
    }

    pub fn peer_grid_hosts_sorted(&self) -> Vec<Option<(String, String)>> {
        self.peer_grid_host_slots_sorted()
            .into_iter()
            .map(|(peer, grid_host, is_local)| {
                if is_local {
                    None
                } else {
                    grid_host.map(|grid_host| (peer, grid_host))
                }
            })
            .collect()
    }

    pub fn peer_grid_host_slots_sorted(&self) -> Vec<(String, Option<String>, bool)> {
        let (mut peers, local) = self.peers();
        let mut grid_hosts = HashMap::with_capacity(peers.len());

        for ep in self.0.iter() {
            for endpoint in ep.endpoints.0.iter() {
                if endpoint.get_type() != EndpointType::Url || endpoint.is_local {
                    continue;
                }
                grid_hosts.entry(endpoint.host_port()).or_insert_with(|| endpoint.grid_host());
            }
        }

        peers.sort();

        peers
            .into_iter()
            .map(|peer| {
                let is_local = local == peer;
                let grid_host = if is_local { None } else { grid_hosts.get(&peer).cloned() };
                (peer, grid_host, is_local)
            })
            .collect()
    }

    pub fn peers(&self) -> (Vec<String>, String) {
        let mut local = None;
        let mut set = HashSet::new();
        for ep in self.0.iter() {
            for endpoint in ep.endpoints.0.iter() {
                if endpoint.get_type() != EndpointType::Url {
                    continue;
                }
                let host = endpoint.host_port();
                if endpoint.is_local && local.is_none() {
                    local = Some(host.clone());
                }

                set.insert(host);
            }
        }

        let hosts: Vec<String> = set.iter().cloned().collect();

        (hosts, local.unwrap_or_default())
    }

    pub fn find_grid_hosts_from_peer(&self, host: &XHost) -> Option<String> {
        for ep in self.0.iter() {
            for endpoint in ep.endpoints.0.iter() {
                if endpoint.is_local {
                    continue;
                }
                let xhost = match XHost::try_from(endpoint.host_port()) {
                    Ok(res) => res,
                    Err(_) => {
                        continue;
                    }
                };

                if xhost.to_string() == host.to_string() {
                    return Some(endpoint.grid_host());
                }
            }
        }

        None
    }

    pub fn find_grid_host_from_peer_host_port(&self, peer_host_port: &str) -> Option<String> {
        for ep in self.0.iter() {
            for endpoint in ep.endpoints.0.iter() {
                if endpoint.is_local {
                    continue;
                }
                if endpoint.host_port() == peer_host_port {
                    return Some(endpoint.grid_host());
                }
            }
        }

        if let Ok(host) = XHost::try_from(peer_host_port.to_owned()) {
            return self.find_grid_hosts_from_peer(&host);
        }

        None
    }
}

fn validate_local_physical_disk_independence(pools: &[Endpoints]) -> Result<()> {
    let mut local_paths = BTreeSet::new();
    for endpoints in pools {
        for endpoint in endpoints.as_ref() {
            if endpoint.is_local {
                local_paths.insert(endpoint.get_file_path());
            }
        }
    }

    if local_paths.is_empty() {
        return Ok(());
    }

    let local_paths = local_paths.into_iter().collect::<Vec<_>>();
    validate_local_cross_device_mounts(&local_paths)?;

    if local_paths.len() <= 1 {
        return Ok(());
    }

    // Compatibility behavior:
    // - canonical key: RUSTFS_UNSAFE_BYPASS_DISK_CHECK
    // - legacy CI alias: MINIO_CI
    // If both are set, `get_env_bool_with_aliases` keeps canonical key precedence.
    if rustfs_utils::get_env_bool_with_aliases(ENV_UNSAFE_BYPASS_DISK_CHECK, &[ENV_MINIO_CI], DEFAULT_UNSAFE_BYPASS_DISK_CHECK) {
        warn!(
            env = ENV_UNSAFE_BYPASS_DISK_CHECK,
            local_paths = ?local_paths,
            "Skipping local physical disk independence validation due to explicit environment override",
        );
        return Ok(());
    }

    let mut device_paths = BTreeMap::<String, BTreeSet<String>>::new();
    let mut diagnostics = Vec::with_capacity(local_paths.len());
    #[cfg(not(windows))]
    let mut missing_paths = Vec::new();

    for path in &local_paths {
        let mut diagnostic = LocalDiskValidationDiagnostic::new(path);
        let canonical = match rustfs_utils::canonicalize(path) {
            Ok(path) => path,
            Err(err) if err.kind() == ErrorKind::NotFound => {
                // On Windows, canonicalize can fail for ZFS volumes, junction points,
                // subst drives, and other non-standard mounts. Try absolutize as fallback.
                #[cfg(windows)]
                {
                    match crate::layout::endpoint::windows_fallback_local_path(path, &err, "disk independence validation") {
                        Ok(absolute) => {
                            let abs_path = absolute.to_string_lossy().into_owned();
                            diagnostic.canonical_path = Some(abs_path.clone());
                            if let Ok(serial) = rustfs_utils::os::get_volume_serial_number(&abs_path) {
                                diagnostic.device_numbers = Some(format!("serial:{serial:#010x}"));
                            }
                            match rustfs_utils::os::get_physical_device_ids(&abs_path) {
                                Ok(ids) => {
                                    diagnostic.device_ids = Some(ids.clone());
                                    for device_id in ids {
                                        device_paths.entry(device_id).or_default().insert(abs_path.clone());
                                    }
                                }
                                Err(device_err) => {
                                    return Err(Error::other(format!(
                                        "failed to inspect physical disk for local endpoint '{abs_path}' after fallback path resolution: {device_err}"
                                    )));
                                }
                            }
                            diagnostics.push(diagnostic);
                            continue;
                        }
                        Err(fallback_err) => {
                            return Err(Error::other(format!(
                                "failed to resolve local endpoint path '{path}' for disk validation: {err}; fallback resolution failed: {fallback_err}"
                            )));
                        }
                    }
                }
                #[cfg(not(windows))]
                {
                    missing_paths.push(path.clone());
                    diagnostics.push(diagnostic);
                    continue;
                }
            }
            Err(err) => {
                return Err(Error::other(format!(
                    "failed to resolve local endpoint path '{path}' for disk validation: {err}"
                )));
            }
        };
        let canonical_path = canonical.to_string_lossy().into_owned();
        diagnostic.canonical_path = Some(canonical_path.clone());
        #[cfg(not(windows))]
        if let Ok(stat) = rustix::fs::stat(canonical.as_path()) {
            diagnostic.device_numbers = Some(format!("{}:{}", rustix::fs::major(stat.st_dev), rustix::fs::minor(stat.st_dev)));
        }
        #[cfg(windows)]
        if let Ok(serial) = rustfs_utils::os::get_volume_serial_number(&canonical_path) {
            diagnostic.device_numbers = Some(format!("serial:{serial:#010x}"));
        }
        let device_ids = rustfs_utils::os::get_physical_device_ids(&canonical_path).map_err(|err| {
            Error::other(format!("failed to inspect physical disk for local endpoint '{canonical_path}': {err}"))
        })?;
        diagnostic.device_ids = Some(device_ids.clone());
        diagnostics.push(diagnostic);

        for device_id in device_ids {
            device_paths.entry(device_id).or_default().insert(canonical_path.clone());
        }
    }

    #[cfg(not(windows))]
    if !missing_paths.is_empty() {
        warn!(
            missing_paths = ?missing_paths,
            "Excluding non-existent local endpoint paths from physical disk independence validation during endpoint parsing",
        );
    }

    warn!(
        diagnostics = %diagnostics
            .iter()
            .map(LocalDiskValidationDiagnostic::summary)
            .collect::<Vec<_>>()
            .join("; "),
        "Collected local endpoint disk-topology diagnostics before physical disk independence validation",
    );

    let shared_devices = device_paths
        .into_iter()
        .filter_map(|(device_id, paths)| {
            if paths.len() <= 1 {
                return None;
            }

            Some((device_id, paths.into_iter().collect::<Vec<_>>()))
        })
        .collect::<Vec<_>>();

    if shared_devices.is_empty() {
        return Ok(());
    }

    let details = shared_devices
        .into_iter()
        .map(|(device_id, paths)| format!("{device_id} => {}", paths.join(", ")))
        .collect::<Vec<_>>()
        .join("; ");
    let diagnostics_summary = diagnostics
        .iter()
        .map(LocalDiskValidationDiagnostic::summary)
        .collect::<Vec<_>>()
        .join("; ");

    Err(Error::other(format!(
        "local erasure endpoints must use distinct physical disks; detected shared devices [{details}]. \
validation diagnostics: [{diagnostics_summary}]. {SHARED_DEVICE_PLATFORM_HINT}\
Set {ENV_UNSAFE_BYPASS_DISK_CHECK}=true only for local testing or CI to bypass this safety check"
    )))
}

/// Windows reports the volume mount point (for example `C:\`) as the device
/// identity, so every directory on one drive letter or mounted volume counts
/// as the same physical disk.
#[cfg(windows)]
const SHARED_DEVICE_PLATFORM_HINT: &str = "On Windows the device identity is the volume mount point, so directories on the same \
drive letter or mounted volume (for example C:\\data1 and C:\\data2) count as one disk; place each endpoint on its own \
volume. ";
#[cfg(not(windows))]
const SHARED_DEVICE_PLATFORM_HINT: &str = "";

fn validate_local_cross_device_mounts(local_paths: &[String]) -> Result<()> {
    rustfs_utils::os::check_cross_device_mounts(local_paths)
        .map_err(|err| Error::other(format!("local endpoint cross-device mount validation failed: {err}")))
}

#[cfg(test)]
mod test {
    use path_absolutize::Absolutize;
    use rustfs_utils::must_get_local_ips;

    use super::*;

    use serial_test::serial;
    use std::path::Path;
    use temp_env::async_with_vars;
    #[cfg(target_os = "linux")]
    use tempfile::tempdir;

    fn local_flags(endpoints: &Endpoints) -> Vec<bool> {
        endpoints.as_ref().iter().map(|endpoint| endpoint.is_local).collect()
    }

    #[test]
    fn retryable_dns_error_accepts_startup_dns_transients() {
        assert!(is_retryable_dns_error(&Error::new(ErrorKind::TimedOut, "resolver timeout")));
        for message in [
            "temporary failure in name resolution",
            "failed to lookup address information: temporary failure in name resolution",
            "name or service not known",
            "failed to lookup address information: name or service not known",
            "name does not resolve",
            "  Failed to lookup address information: Name does not resolve  ",
            "no such host",
            "no such host is known.",
            "nodename nor servname provided, or not known",
            "failed to lookup address information: nodename nor servname provided, or not known",
        ] {
            assert!(is_retryable_dns_error(&Error::other(message)), "{message:?} must be retryable");
        }
        assert!(is_retryable_dns_error(&Error::new(ErrorKind::NotFound, "no such host")));
    }

    #[tokio::test]
    async fn system_resolver_negative_result_reaches_the_dns_allowlist() {
        let Err(err) = lookup_startup_host_ips(Host::Domain("rustfs-startup-negative.invalid")).await else {
            // Some corporate and ISP resolvers synthesize an address for
            // unknown names, including the reserved .invalid suffix.
            return;
        };
        assert!(
            is_retryable_dns_error(&err),
            "system resolver error kind {:?} and message {err:?} must retain retry provenance",
            err.kind()
        );
    }

    #[test]
    fn retryable_dns_error_accepts_resolver_raw_os_codes() {
        for code in [-3, -2, 11001, 11002, 11004] {
            assert!(is_retryable_dns_error(&Error::from_raw_os_error(code)));
        }

        let positive_eai = cfg!(any(
            target_os = "macos",
            target_os = "ios",
            target_os = "freebsd",
            target_os = "openbsd",
            target_os = "netbsd",
            target_os = "dragonfly"
        ));
        for code in [2, 8] {
            assert_eq!(is_retryable_dns_error(&Error::from_raw_os_error(code)), positive_eai);
        }
    }

    #[test]
    fn retryable_dns_error_rejects_configuration_errors() {
        assert!(!is_retryable_dns_error(&Error::new(
            ErrorKind::InvalidInput,
            "invalid URL endpoint format"
        )));
        assert!(!is_retryable_dns_error(&Error::other("mixed scheme is not supported")));
        assert!(!is_retryable_dns_error(&Error::other("request failed: no such host")));
        assert!(!is_retryable_dns_error(&Error::other("try again")));
    }

    #[test]
    fn retryable_dns_error_rejects_non_dns_transport_errors() {
        assert!(!is_retryable_dns_error(&Error::new(ErrorKind::ConnectionRefused, "connection refused")));
        assert!(!is_retryable_dns_error(&Error::new(ErrorKind::ConnectionReset, "connection reset")));
        assert!(!is_retryable_dns_error(&Error::new(ErrorKind::UnexpectedEof, "unexpected eof")));
        assert!(!is_retryable_dns_error(&Error::new(ErrorKind::PermissionDenied, "permission denied")));
    }

    #[test]
    fn dns_retry_delay_starts_from_base_and_caps_at_max() {
        let first = dns_retry_delay(1, DNS_RETRY_MAX_DELAY);
        assert!(first >= DNS_RETRY_BASE_DELAY.saturating_sub(Duration::from_millis(100)));
        assert!(first <= DNS_RETRY_BASE_DELAY + Duration::from_millis(100));

        let capped = dns_retry_delay(20, DNS_RETRY_MAX_DELAY);
        assert!(capped >= DNS_RETRY_MAX_DELAY.saturating_sub(Duration::from_millis(1600)));
        assert!(capped <= DNS_RETRY_MAX_DELAY + Duration::from_millis(1600));
    }

    #[test]
    fn dns_retry_delay_honors_lower_max_delay_cap() {
        let cap = Duration::from_secs(2);
        let capped = dns_retry_delay(20, cap);
        // Jitter can widen the delay by up to DNS_RETRY_JITTER_PERCENT of the cap.
        assert!(capped <= cap + Duration::from_millis(cap.as_millis() as u64 * DNS_RETRY_JITTER_PERCENT / 100));
    }

    #[test]
    fn parse_wait_duration_supports_units_and_bare_seconds() {
        assert_eq!(parse_wait_duration("300"), Some(Duration::from_secs(300)));
        assert_eq!(parse_wait_duration("90s"), Some(Duration::from_secs(90)));
        assert_eq!(parse_wait_duration("3m"), Some(Duration::from_secs(180)));
        assert_eq!(parse_wait_duration("2h"), Some(Duration::from_secs(7200)));
        assert_eq!(parse_wait_duration("500ms"), Some(Duration::from_millis(500)));
        assert_eq!(parse_wait_duration("  10m  "), Some(Duration::from_secs(600)));
        assert_eq!(parse_wait_duration(""), None);
        assert_eq!(parse_wait_duration("abc"), None);
        assert_eq!(parse_wait_duration("10x"), None);
    }

    #[test]
    fn startup_policy_auto_maps_environment_to_mode() {
        // Kubernetes -> orchestrated (unbounded by default).
        let k8s = StartupTopologyPolicy::resolve_from(None, true, true, None, None, false).expect("auto mode should resolve");
        assert_eq!(k8s.mode, StartupTopologyWaitMode::Orchestrated);
        assert_eq!(k8s.wait_timeout, Duration::MAX);
        assert!(k8s.is_orchestrated());

        // Distributed URL endpoints, non-Kubernetes -> bounded (default window).
        let bounded =
            StartupTopologyPolicy::resolve_from(None, false, true, None, None, false).expect("auto mode should resolve");
        assert_eq!(bounded.mode, StartupTopologyWaitMode::Bounded);
        assert_eq!(bounded.wait_timeout, Duration::from_secs(DEFAULT_STARTUP_TOPOLOGY_WAIT_TIMEOUT_SECS));
        assert!(!bounded.is_orchestrated());

        // Local path endpoints -> fail-fast (zero wait window).
        let local = StartupTopologyPolicy::resolve_from(None, false, false, None, None, false).expect("auto mode should resolve");
        assert_eq!(local.mode, StartupTopologyWaitMode::FailFast);
        assert_eq!(local.wait_timeout, Duration::ZERO);

        // Local path endpoints stay fail-fast even under Kubernetes: they have
        // no hostnames to resolve, so there is nothing to wait for.
        let k8s_local =
            StartupTopologyPolicy::resolve_from(None, true, false, None, None, false).expect("auto mode should resolve");
        assert_eq!(k8s_local.mode, StartupTopologyWaitMode::FailFast);
        assert_eq!(k8s_local.wait_timeout, Duration::ZERO);
    }

    #[test]
    fn startup_policy_explicit_mode_overrides_auto_and_parses_durations() {
        // Explicit mode wins even under Kubernetes auto-detection.
        let forced = StartupTopologyPolicy::resolve_from(Some("bounded"), true, true, Some("2m"), Some("4s"), false)
            .expect("bounded mode should resolve");
        assert_eq!(forced.mode, StartupTopologyWaitMode::Bounded);
        assert_eq!(forced.wait_timeout, Duration::from_secs(120));
        assert_eq!(forced.retry_max_delay, Duration::from_secs(4));

        // Explicit orchestrated can still be capped by an explicit timeout.
        let capped = StartupTopologyPolicy::resolve_from(Some("orchestrated"), false, false, Some("10m"), None, false)
            .expect("orchestrated mode should resolve");
        assert_eq!(capped.mode, StartupTopologyWaitMode::Orchestrated);
        assert_eq!(capped.wait_timeout, Duration::from_secs(600));

        for auto_value in ["", "auto", "  AUTO  "] {
            let auto = StartupTopologyPolicy::resolve_from(Some(auto_value), true, true, None, None, false)
                .expect("explicit auto mode should resolve");
            assert_eq!(auto.mode, StartupTopologyWaitMode::Orchestrated);
        }

        let legacy_unknown = StartupTopologyPolicy::resolve_from(Some("invalid-mode"), true, true, None, None, false)
            .expect("unknown mode without an explicit host should retain auto compatibility");
        assert_eq!(legacy_unknown.mode, StartupTopologyWaitMode::Orchestrated);

        let invalid = StartupTopologyPolicy::resolve_from(Some("invalid-mode"), true, true, None, None, true).unwrap_err();
        assert_eq!(invalid.kind(), ErrorKind::InvalidInput);
        assert!(invalid.to_string().contains(ENV_STARTUP_TOPOLOGY_WAIT_MODE));

        // fail-fast accepts a few spellings, trimmed and case-insensitive.
        for alias in ["fail-fast", "failfast", "strict", "  Strict  "] {
            assert_eq!(
                StartupTopologyPolicy::resolve_from(Some(alias), false, true, None, None, false)
                    .expect("fail-fast alias should resolve")
                    .mode,
                StartupTopologyWaitMode::FailFast,
                "alias {alias:?} should resolve to fail-fast"
            );
        }
    }

    #[test]
    fn startup_policy_defaults_zero_and_malformed_retry_delays() {
        for zero in ["0", "0ms"] {
            for explicit_local_host in [false, true] {
                let policy =
                    StartupTopologyPolicy::resolve_from(Some("orchestrated"), true, true, None, Some(zero), explicit_local_host)
                        .expect("historical zero retry delays should use the safe default");
                assert_eq!(policy.retry_max_delay, Duration::from_secs(DEFAULT_STARTUP_TOPOLOGY_RETRY_MAX_DELAY_SECS));
            }
        }

        let malformed =
            StartupTopologyPolicy::resolve_from(Some("orchestrated"), true, true, None, Some("invalid-duration"), false)
                .expect("malformed historical values should retain default fallback");
        assert_eq!(
            malformed.retry_max_delay,
            Duration::from_secs(DEFAULT_STARTUP_TOPOLOGY_RETRY_MAX_DELAY_SECS)
        );
    }

    #[tokio::test]
    async fn startup_reuses_one_dns_answer_per_host_across_ports_and_pools() {
        let mut pools = PoolEndpointList {
            inner: vec![
                Endpoints::try_from(["http://node1:9000/d1", "http://node1:9000/d2", "http://node2:9000/d1"].as_slice())
                    .expect("first pool endpoints should parse"),
                Endpoints::try_from(["http://node1:9000/d3", "http://node1:9001/d4"].as_slice())
                    .expect("second pool endpoints should parse"),
            ],
            setup_type: SetupType::Unknown,
        };
        let deadline = DnsRetryDeadline::new(Duration::ZERO, DNS_RETRY_MAX_DELAY);
        let node1_lookups = std::cell::Cell::new(0);
        let local_ip = IpAddr::V4(std::net::Ipv4Addr::LOCALHOST);
        let stale_ip = IpAddr::V4(std::net::Ipv4Addr::new(192, 0, 2, 10));
        let resolve = async |host: Host<&str>| match host {
            Host::Domain("node1") => {
                let lookups = node1_lookups.get();
                node1_lookups.set(lookups + 1);
                Ok(HashSet::from([if lookups == 0 { stale_ip } else { local_ip }]))
            }
            Host::Domain("node2") => Ok(HashSet::from([stale_ip])),
            _ => panic!("unexpected hostname in test: {host}"),
        };

        let first_start = pools
            .resolve_startup_hosts(9000, &deadline, resolve)
            .await
            .expect("first lookup");
        assert_eq!(node1_lookups.get(), 1);
        assert_eq!(first_start["node1"].addresses, HashSet::from([stale_ip]));
        assert_eq!(local_flags(&pools.inner[0]), [false, false, false]);
        assert_eq!(local_flags(&pools.inner[1]), [false, false]);

        let restart = pools
            .resolve_startup_hosts(9000, &deadline, resolve)
            .await
            .expect("fresh lookup");
        assert_eq!(node1_lookups.get(), 2);
        assert_eq!(restart["node1"].addresses, HashSet::from([local_ip]));
        assert_eq!(local_flags(&pools.inner[0]), [true, true, false]);
        assert_eq!(local_flags(&pools.inner[1]), [true, false]);
    }

    #[test]
    fn peer_host_ports_sorted_preserves_raw_remote_hosts() {
        let mut local =
            Endpoint::try_from("http://rustfs-1.storage.swarm.private:9000/data").expect("local endpoint should parse");
        local.is_local = true;
        let mut remote =
            Endpoint::try_from("http://rustfs-4.storage.swarm.private:9000/data").expect("remote endpoint should parse");
        remote.is_local = false;
        let endpoint_pools = EndpointServerPools::from(vec![PoolEndpoints {
            legacy: false,
            set_count: 1,
            drives_per_set: 2,
            endpoints: Endpoints::from(vec![local, remote]),
            cmd_line: String::new(),
            platform: String::new(),
        }]);

        let peers = endpoint_pools.peer_host_ports_sorted();

        assert_eq!(
            peers,
            vec![None, Some("rustfs-4.storage.swarm.private:9000".to_string())],
            "membership enumeration must keep raw topology host:port instead of requiring DNS resolution"
        );
        assert_eq!(
            endpoint_pools
                .find_grid_host_from_peer_host_port("rustfs-4.storage.swarm.private:9000")
                .as_deref(),
            Some("http://rustfs-4.storage.swarm.private:9000"),
            "raw host:port should map directly to the configured grid host"
        );
        let peer_grid_hosts = endpoint_pools.peer_grid_hosts_sorted();
        let remote = peer_grid_hosts[1].as_ref().expect("remote peer should be resolved");
        assert_eq!(remote.0, "rustfs-4.storage.swarm.private:9000");
        assert_eq!(remote.1, "http://rustfs-4.storage.swarm.private:9000");
    }

    #[tokio::test]
    async fn orchestrated_policy_defers_dns_ip_same_path_check() {
        // Two remote endpoints on the same address, same path, different ports
        // trip the DNS-IP cross-port check in bounded mode but must be deferred
        // (allowed) in orchestrated mode, where headless-service records can
        // still be flapping.
        let args = [
            "http://192.0.2.10:9000/export",
            "http://192.0.2.10:9001/export",
            "http://192.0.2.11:9000/export",
            "http://127.0.0.1:9000/export",
        ];
        let layout = DisksLayout::from_volumes(args.as_slice()).unwrap();

        let bounded = bounded_test_policy();
        let bounded_err = PoolEndpointList::create_pool_endpoints_with("0.0.0.0:9000", &layout, Some(bounded), None)
            .await
            .unwrap_err();
        assert!(
            bounded_err
                .to_string()
                .contains("same path '/export' can not be served by different port"),
            "bounded mode should run the DNS-IP cross-port check: {bounded_err}"
        );

        let orchestrated = orchestrated_test_policy();
        let resolved = PoolEndpointList::create_pool_endpoints_with("0.0.0.0:9000", &layout, Some(orchestrated), None)
            .await
            .expect("orchestrated mode should defer the DNS-IP cross-port check");
        assert_eq!(resolved.setup_type, SetupType::DistErasure);
    }

    #[tokio::test]
    async fn rejects_startup_when_no_endpoint_is_local() {
        for volumes in [
            ["http://192.0.2.10:9000/data", "http://192.0.2.11:9000/data"],
            ["http://192.0.2.10:9000/data", "http://127.0.0.1:9001/data"],
            ["http://192.0.2.10:9000/data1", "http://192.0.2.10:9000/data2"],
        ] {
            let layout = DisksLayout::from_volumes(&volumes).expect("URL topology should parse");
            for policy in [bounded_test_policy(), orchestrated_test_policy()] {
                let err = EndpointServerPools::create_server_endpoints_with("0.0.0.0:9000", &layout, Some(policy), None)
                    .await
                    .expect_err("startup must reject a topology with no local endpoints");
                assert_eq!(err.kind(), ErrorKind::InvalidInput);
                assert!(err.to_string().contains("no local storage endpoints"), "{err}");
            }
        }
    }

    #[test]
    fn explicit_local_endpoint_host_accepts_only_a_canonical_host() {
        assert_eq!(
            parse_explicit_local_endpoint_host("  BÜCHER.example.  ").expect("trimmed IDNA host should parse"),
            Host::Domain("xn--bcher-kva.example".to_string())
        );
        assert_eq!(
            parse_explicit_local_endpoint_host("[2001:db8::1]").expect("bracketed IPv6 host should parse"),
            Host::<String>::Ipv6("2001:db8::1".parse().expect("test IPv6 literal should parse"))
        );
        assert_eq!(
            parse_explicit_local_endpoint_host("192.0.2.10").expect("IPv4 host should parse"),
            Host::<String>::Ipv4("192.0.2.10".parse().expect("test IPv4 literal should parse"))
        );

        for invalid in [
            "",
            ".",
            "example.com..",
            "example.com%2e%2e",
            "http://example.com",
            "example.com:9000",
            "example.com/path",
            "*",
            "*.example.com",
            "%2A.example.com",
            "0.0.0.0",
            "[::]",
            "[::ffff:0.0.0.0]",
        ] {
            assert!(
                parse_explicit_local_endpoint_host(invalid).is_err(),
                "{invalid:?} must not be accepted as a host-only anchor"
            );
        }
    }

    #[test]
    fn kubernetes_kernel_hostname_inference_requires_one_canonical_host() {
        let layout =
            DisksLayout::from_volumes(["http://rustfs-{0...2}.rustfs-headless.ns.svc.cluster.local:9000/data"].as_slice())
                .expect("StatefulSet topology should parse");
        for ordinal in 0..3 {
            let pod_name = format!("rustfs-{ordinal}");
            let expected_host = format!("{pod_name}.rustfs-headless.ns.svc.cluster.local");
            assert_eq!(
                infer_kubernetes_local_endpoint_host(&layout, 9000, &pod_name)
                    .expect("short kernel hostname should infer safely")
                    .as_deref(),
                Some(expected_host.as_str())
            );
        }
        assert_eq!(
            infer_kubernetes_local_endpoint_host(&layout, 9000, "rustfs-1.rustfs-headless.ns.svc.cluster.local",)
                .expect("FQDN kernel hostname should require an exact match")
                .as_deref(),
            Some("rustfs-1.rustfs-headless.ns.svc.cluster.local")
        );
        assert!(
            infer_kubernetes_local_endpoint_host(&layout, 9000, "other-pod")
                .expect("no matching endpoint is not ambiguous")
                .is_none()
        );

        let wrong_port = DisksLayout::from_volumes(["http://rustfs-1.rustfs-headless.ns.svc.cluster.local:9001/data"].as_slice())
            .expect("wrong-port topology should parse");
        assert!(
            infer_kubernetes_local_endpoint_host(&wrong_port, 9000, "rustfs-1")
                .expect("a host at another port is not local")
                .is_none()
        );

        let ambiguous = DisksLayout::from_volumes(
            [
                "http://rustfs-0.first-headless.ns.svc.cluster.local:9000/data0",
                "http://rustfs-0.second-headless.ns.svc.cluster.local:9000/data1",
            ]
            .as_slice(),
        )
        .expect("ambiguous topology should parse");
        let err = infer_kubernetes_local_endpoint_host(&ambiguous, 9000, "rustfs-0").unwrap_err();
        assert_eq!(err.kind(), ErrorKind::InvalidInput);
        assert!(err.to_string().contains(ENV_LOCAL_ENDPOINT_HOST));
    }

    #[test]
    fn explicit_url_port_distinguishes_omitted_and_scheme_default_ports() {
        assert_eq!(explicit_url_port("http://rustfs-0.example/data").unwrap(), None);
        assert_eq!(explicit_url_port("http://rustfs-0.example:80/data").unwrap(), Some(80));
        assert_eq!(explicit_url_port("https://[2001:db8::1]:443/data").unwrap(), Some(443));

        for invalid in [
            r"http://rustfs-0.example:80\data",
            r"http:\\rustfs-0.example:80\data",
            r"http:/\rustfs-0.example:80\data",
            "http://rustfs-0.example:\t80/data",
            "https://[2001:db8::1]:\n443/data",
            "http://rustfs-0.example:80 ",
        ] {
            assert!(explicit_url_port(invalid).is_err(), "{invalid:?} must not bypass raw-port validation");
        }
    }

    /// Runs endpoint parsing cases whose local paths do not exist. Unix leaves
    /// missing paths out of the physical-disk independence check, but Windows
    /// resolves them to their volume, so paths such as `/d1` and `/d2` count as
    /// one shared device there. These cases cover parsing, not disk
    /// independence, which has its own tests below.
    async fn with_disk_independence_check_bypassed<F: std::future::Future<Output = ()>>(cases: F) {
        async_with_vars([(ENV_UNSAFE_BYPASS_DISK_CHECK, Some("true"))], cases).await;
    }

    #[test]
    fn endpoint_parse_errors_do_not_echo_url_credentials() {
        let err = Endpoints::try_from(["http://:topsecret@server/path"].as_slice()).unwrap_err();

        assert_eq!(err.to_string(), "invalid URL endpoint format (endpoint argument #1)");
        assert!(!err.to_string().contains("topsecret"));
    }

    #[serial]
    #[tokio::test]
    async fn explicit_local_endpoint_host_selects_only_exact_host_and_server_port() {
        with_disk_independence_check_bypassed(explicit_local_endpoint_host_selects_only_exact_host_and_server_port_cases()).await;
    }

    async fn explicit_local_endpoint_host_selects_only_exact_host_and_server_port_cases() {
        let args = vec![
            "http://rustfs-0.rustfs-headless.ns.svc.cluster.local./data0",
            "http://rustfs-0.rustfs-headless.ns.svc.cluster.local.:9443/data1",
            "http://rustfs-0.rustfs-headless.ns.svc.cluster.local:9001/data2",
            "http://localhost:9443/data3",
        ];
        let layout = DisksLayout::from_volumes(args.as_slice()).expect("distributed test topology should parse");
        let orchestrated = orchestrated_test_policy();

        let (server_pools, setup_type) = EndpointServerPools::create_server_endpoints_with(
            "0.0.0.0:9443",
            &layout,
            Some(orchestrated),
            Some("RUSTFS-0.RUSTFS-HEADLESS.NS.SVC.CLUSTER.LOCAL"),
        )
        .await
        .expect("equivalent FQDN spellings should form one local peer identity");
        let local_flags = local_flags(&server_pools.0[0].endpoints);

        assert_eq!(local_flags, vec![true, true, false, false]);
        assert_eq!(setup_type, SetupType::DistErasure);
        assert_eq!(
            server_pools.0[0].endpoints.as_ref()[1].url.host_str(),
            Some("rustfs-0.rustfs-headless.ns.svc.cluster.local.")
        );

        let slots = server_pools.peer_grid_host_slots_sorted();
        assert_eq!(slots.len(), 3);
        assert_eq!(slots.iter().filter(|(_, _, is_local)| *is_local).count(), 1);
        assert!(
            slots.iter().all(|(_, grid_host, is_local)| *is_local || grid_host.is_some()),
            "canonical host aliases must not create a remote slot without a grid URL"
        );
    }

    #[tokio::test]
    async fn explicit_ip_endpoint_host_selects_only_the_matching_address() {
        let orchestrated = orchestrated_test_policy();

        for (endpoints, anchor) in [
            (
                [
                    "http://192.0.2.10:9443/data0",
                    "http://192.0.2.11:9443/data1",
                    "http://192.0.2.12:9443/data2",
                    "http://192.0.2.13:9443/data3",
                ],
                "192.0.2.10",
            ),
            (
                [
                    "http://[2001:db8::1]:9443/data0",
                    "http://[2001:db8::2]:9443/data1",
                    "http://[2001:db8::3]:9443/data2",
                    "http://[2001:db8::4]:9443/data3",
                ],
                "[2001:db8::1]",
            ),
        ] {
            let layout = DisksLayout::from_volumes(endpoints.as_slice()).expect("distributed IP topology should parse");
            let resolved =
                PoolEndpointList::create_pool_endpoints_with("0.0.0.0:9443", &layout, Some(orchestrated), Some(anchor))
                    .await
                    .expect("explicit IP anchor should select its exact endpoint");
            let local_flags = local_flags(&resolved.inner[0]);

            assert_eq!(local_flags, vec![true, false, false, false]);
        }
    }

    #[serial]
    #[tokio::test]
    async fn create_server_endpoints_reads_explicit_local_host_from_environment() {
        assert_eq!(ENV_LOCAL_ENDPOINT_HOST, "RUSTFS_LOCAL_ENDPOINT_HOST");
        async_with_vars(
            [
                ("RUSTFS_LOCAL_ENDPOINT_HOST", Some("rustfs-0.rustfs-headless.ns.svc.cluster.local")),
                (ENV_STARTUP_TOPOLOGY_WAIT_MODE, Some("orchestrated")),
            ],
            async {
                let endpoints = vec![
                    "http://rustfs-0.rustfs-headless.ns.svc.cluster.local:9000/data0".to_string(),
                    "http://localhost:9000/data1".to_string(),
                    "http://missing-1.invalid:9000/data2".to_string(),
                    "http://missing-2.invalid:9000/data3".to_string(),
                ];

                let (pools, setup_type) = EndpointServerPools::from_volumes("0.0.0.0:9000", endpoints)
                    .await
                    .expect("production endpoint entry should consume the explicit host environment");
                let local_flags = local_flags(&pools.0[0].endpoints);

                assert_eq!(local_flags, vec![true, false, false, false]);
                assert_eq!(setup_type, SetupType::DistErasure);
            },
        )
        .await;
    }

    #[serial]
    #[tokio::test]
    async fn create_server_endpoints_infers_kubernetes_host_after_literal_peer_without_dns() {
        let _kernel_hostname = force_kernel_hostname_for_test("rustfs-0");
        let local_host = "rustfs-0.rustfs-headless.ns.svc.cluster.local";

        async_with_vars(
            [
                (ENV_LOCAL_ENDPOINT_HOST, None),
                (ENV_KUBERNETES_SERVICE_HOST, Some("10.0.0.1")),
                (ENV_STARTUP_TOPOLOGY_WAIT_MODE, Some("auto")),
            ],
            async {
                let (pools, setup_type) = EndpointServerPools::from_volumes(
                    "0.0.0.0:9000",
                    vec![
                        "http://192.0.2.10:9000/data2".to_string(),
                        format!("http://{local_host}:9000/data0"),
                        "http://permanently-missing.invalid:9000/data1".to_string(),
                        "http://192.0.2.11:9000/data3".to_string(),
                    ],
                )
                .await
                .expect("kernel hostname inference should avoid resolving the missing peer");

                assert_eq!(local_flags(&pools.0[0].endpoints), vec![false, true, false, false]);
                assert_eq!(setup_type, SetupType::DistErasure);
            },
        )
        .await;
    }

    #[serial]
    #[tokio::test]
    async fn create_server_endpoints_keeps_ip_literal_kubernetes_topologies() {
        async_with_vars(
            [
                (ENV_LOCAL_ENDPOINT_HOST, None),
                (ENV_KUBERNETES_SERVICE_HOST, Some("10.0.0.1")),
                (ENV_STARTUP_TOPOLOGY_WAIT_MODE, Some("auto")),
            ],
            async {
                let (pools, setup_type) = EndpointServerPools::from_volumes(
                    "127.0.0.1:9000",
                    vec![
                        "http://127.0.0.1:9000/data0".to_string(),
                        "http://192.0.2.10:9000/data1".to_string(),
                    ],
                )
                .await
                .expect("literal IP endpoints should retain DNS-free locality detection");

                assert_eq!(local_flags(&pools.0[0].endpoints), vec![true, false]);
                assert_eq!(setup_type, SetupType::DistErasure);
            },
        )
        .await;
    }

    #[serial]
    #[tokio::test]
    async fn create_server_endpoints_bounds_kubernetes_alias_dns_fallback() {
        let _kernel_hostname = force_kernel_hostname_for_test("unmatched-test-node");
        let _resolution_timeout =
            force_local_host_resolution_timeout_for_test(&["unrelated-0.example.invalid", "unrelated-1.example.invalid"]);

        async_with_vars(
            [
                (ENV_LOCAL_ENDPOINT_HOST, None),
                (ENV_KUBERNETES_SERVICE_HOST, Some("10.0.0.1")),
                (ENV_STARTUP_TOPOLOGY_WAIT_MODE, Some("auto")),
                (ENV_STARTUP_TOPOLOGY_WAIT_TIMEOUT, Some("0ms")),
            ],
            async {
                let err = EndpointServerPools::from_volumes(
                    "0.0.0.0:9000",
                    vec![
                        "http://unrelated-0.example.invalid:9000/data0".to_string(),
                        "http://unrelated-1.example.invalid:9000/data1".to_string(),
                    ],
                )
                .await
                .unwrap_err();

                assert_eq!(err.kind(), ErrorKind::Other);
                assert!(err.to_string().contains(TOPOLOGY_TIMEOUT_HINT));
                assert!(!err.to_string().contains(ENV_LOCAL_ENDPOINT_HOST));
            },
        )
        .await;
    }

    #[serial]
    #[tokio::test]
    async fn create_server_endpoints_preserves_resolvable_kubernetes_aliases() {
        let _kernel_hostname = force_kernel_hostname_for_test("unmatched-test-node");
        async_with_vars(
            [
                (ENV_LOCAL_ENDPOINT_HOST, None),
                (ENV_KUBERNETES_SERVICE_HOST, Some("10.0.0.1")),
                (ENV_STARTUP_TOPOLOGY_WAIT_MODE, Some("auto")),
                (ENV_STARTUP_TOPOLOGY_WAIT_TIMEOUT, Some("0ms")),
            ],
            async {
                let (pools, setup_type) = EndpointServerPools::from_volumes(
                    "0.0.0.0:9000",
                    vec![
                        "http://localhost:9000/data0".to_string(),
                        "http://localhost:9001/data1".to_string(),
                    ],
                )
                .await
                .expect("legacy DNS locality should preserve resolvable non-Pod aliases");

                assert_eq!(local_flags(&pools.0[0].endpoints), vec![true, false]);
                assert_eq!(setup_type, SetupType::DistErasure);
            },
        )
        .await;
    }

    #[serial]
    #[tokio::test]
    async fn create_server_endpoints_rejects_an_unknown_wait_mode() {
        async_with_vars(
            [
                ("RUSTFS_LOCAL_ENDPOINT_HOST", Some("rustfs-0.example")),
                (ENV_STARTUP_TOPOLOGY_WAIT_MODE, Some("invalid-mode")),
            ],
            async {
                let err = EndpointServerPools::from_volumes(
                    "0.0.0.0:9000",
                    vec![
                        "http://rustfs-0.example:9000/data0".to_string(),
                        "http://rustfs-1.example:9000/data1".to_string(),
                    ],
                )
                .await
                .unwrap_err();

                assert_eq!(err.kind(), ErrorKind::InvalidInput);
                assert!(err.to_string().contains(ENV_STARTUP_TOPOLOGY_WAIT_MODE));
            },
        )
        .await;
    }

    #[tokio::test]
    async fn explicit_local_endpoint_host_matches_the_local_pool_in_multi_pool_topology() {
        let layout = DisksLayout::from_volumes(
            [
                "http://rustfs-{0...1}.rustfs-headless.ns.svc.cluster.local:9000/data",
                "http://rustfs-pool1-{0...1}.rustfs-headless.ns.svc.cluster.local:9000/data",
            ]
            .as_slice(),
        )
        .expect("multi-pool distributed topology should parse");
        let orchestrated = orchestrated_test_policy();

        let resolved = PoolEndpointList::create_pool_endpoints_with(
            "0.0.0.0:9000",
            &layout,
            Some(orchestrated),
            Some("rustfs-pool1-0.rustfs-headless.ns.svc.cluster.local"),
        )
        .await
        .expect("multi-pool explicit host should select its local pool");
        let local_endpoints = resolved
            .inner
            .iter()
            .flat_map(|endpoints| endpoints.as_ref())
            .filter(|endpoint| endpoint.is_local)
            .collect::<Vec<_>>();

        assert_eq!(local_endpoints.len(), 1);
        assert_eq!(
            local_endpoints[0].url.host_str(),
            Some("rustfs-pool1-0.rustfs-headless.ns.svc.cluster.local")
        );
        assert_eq!(local_endpoints[0].pool_idx, 1);
    }

    #[tokio::test]
    async fn pool_expansion_resolves_single_node_multi_drive_and_multi_node_single_drive_pools() {
        for (additional_pool, expected_nodes) in [
            ("http://rustfs-5.example.invalid:9000/data{1...4}", 5),
            ("http://rustfs-{5...8}.example.invalid:9000/data", 8),
        ] {
            let layout = temp_env::with_var("RUSTFS_ERASURE_SET_DRIVE_COUNT", Some("0"), || {
                DisksLayout::from_volumes(&["http://rustfs-{1...4}.example.invalid:9000/data", additional_pool])
            })
            .expect("both single-node multi-drive and multi-node single-drive pools should parse");

            let (pools, setup_type) = EndpointServerPools::create_server_endpoints_with(
                "0.0.0.0:9000",
                &layout,
                Some(orchestrated_test_policy()),
                Some("rustfs-1.example.invalid"),
            )
            .await
            .expect("pool admission must not impose a minimum node count or drives per node");

            assert_eq!(setup_type, SetupType::DistErasure);
            assert_eq!(pools.0.len(), 2);
            assert_eq!(pools.get_nodes().len(), expected_nodes);
            for (pool_index, pool) in (0_i32..).zip(&pools.0) {
                assert_eq!((pool.set_count, pool.drives_per_set), (1, 4));
                assert_eq!(pool.endpoints.as_ref().len(), 4);
                for (disk_index, endpoint) in (0_i32..).zip(pool.endpoints.as_ref()) {
                    assert_eq!(endpoint.pool_idx, pool_index);
                    assert_eq!(endpoint.set_idx, 0);
                    assert_eq!(endpoint.disk_idx, disk_index);
                }
            }
        }
    }

    #[tokio::test]
    async fn explicit_local_endpoint_host_fails_closed_for_invalid_context_or_zero_match() {
        let args = vec![
            "http://192.0.2.10:9000/data0",
            "http://192.0.2.11:9000/data1",
            "http://192.0.2.12:9000/data2",
            "http://192.0.2.13:9000/data3",
        ];
        let layout = DisksLayout::from_volumes(args.as_slice()).expect("distributed test topology should parse");
        let orchestrated = orchestrated_test_policy();
        let bounded = bounded_test_policy();

        let single_drive_layout =
            DisksLayout::from_volumes(["/data"].as_slice()).expect("single-drive test topology should parse");
        let single_drive = PoolEndpointList::create_pool_endpoints_with(
            "0.0.0.0:9000",
            &single_drive_layout,
            Some(orchestrated),
            Some("rustfs-0.example"),
        )
        .await
        .unwrap_err();
        assert!(
            single_drive
                .to_string()
                .contains("only supported for distributed URL endpoints in orchestrated mode")
        );

        let zero_match = PoolEndpointList::create_pool_endpoints_with(
            "0.0.0.0:9000",
            &layout,
            Some(orchestrated),
            Some("rustfs-0.rustfs-headless.ns.svc.cluster.local"),
        )
        .await
        .unwrap_err();
        assert!(zero_match.to_string().contains("does not match any distributed endpoint"));

        for invalid_host in ["rustfs-0.example..", "rustfs-0.example%2e%2e"] {
            let invalid_layout = DisksLayout::from_volumes(
                [
                    format!("http://{invalid_host}:9000/data0"),
                    "http://rustfs-1.example:9000/data1".to_string(),
                ]
                .as_slice(),
            )
            .expect("noncanonical hostname reaches explicit identity validation");
            let err = PoolEndpointList::create_pool_endpoints_with(
                "0.0.0.0:9000",
                &invalid_layout,
                Some(orchestrated),
                Some("rustfs-0.example"),
            )
            .await
            .unwrap_err();
            assert_eq!(err.kind(), ErrorKind::InvalidInput);
        }

        for aliases in [
            ["http://remote.example:9000/data", "http://remote.example.:9000/data"],
            ["http://remote.example/data", "http://remote.example:9000/data"],
        ] {
            let alias_layout =
                DisksLayout::from_volumes([aliases[0], aliases[1], "http://rustfs-0.example:9000/local-data"].as_slice())
                    .expect("raw endpoint aliases are distinct before explicit identity normalization");
            let err = PoolEndpointList::create_pool_endpoints_with(
                "0.0.0.0:9000",
                &alias_layout,
                Some(orchestrated),
                Some("rustfs-0.example"),
            )
            .await
            .unwrap_err();
            assert!(
                err.to_string().contains("duplicate distributed endpoint"),
                "canonical endpoint aliases must not occupy multiple erasure slots: {err}"
            );
        }

        for (scheme, scheme_port, mismatched_local_port) in [("http", 80, 9000), ("https", 443, 9443)] {
            let default_port_endpoints = (0..4)
                .map(|index| format!("{scheme}://127.0.0.{}:{scheme_port}/data{index}", index + 1))
                .collect::<Vec<_>>();
            let default_port_layout = DisksLayout::from_volumes(default_port_endpoints.as_slice())
                .expect("default-port distributed topology should parse");

            let mismatch = PoolEndpointList::create_pool_endpoints_with(
                &format!("0.0.0.0:{mismatched_local_port}"),
                &default_port_layout,
                Some(orchestrated),
                Some("127.0.0.1"),
            )
            .await
            .unwrap_err();
            assert!(
                mismatch.to_string().contains("does not match any distributed endpoint"),
                "{scheme} default port must not be replaced by the local server port: {mismatch}"
            );

            let (server_pools, _) = EndpointServerPools::create_server_endpoints_with(
                &format!("0.0.0.0:{scheme_port}"),
                &default_port_layout,
                Some(orchestrated),
                Some("127.0.0.1"),
            )
            .await
            .expect("matching scheme-default topology should build server pools");
            assert!(server_pools.0[0].endpoints.as_ref()[0].is_local);
            let slots = server_pools.peer_grid_host_slots_sorted();
            let mut local_slots = 0;
            for (peer, grid_host, is_local) in slots {
                assert!(
                    !peer.contains(':'),
                    "{scheme} peer identity must preserve the legacy default-port spelling: {peer}"
                );
                if is_local {
                    local_slots += 1;
                    assert!(grid_host.is_none());
                } else {
                    assert!(grid_host.is_some());
                }
            }
            assert_eq!(local_slots, 1, "{scheme} default port must retain exactly one local peer slot");
        }

        let noncanonical_layout =
            DisksLayout::from_volumes([r"http://rustfs-0.example:80\data0", "http://rustfs-1.example:9000/data1"].as_slice())
                .expect("noncanonical URL reaches endpoint validation");
        let err = PoolEndpointList::create_pool_endpoints_with(
            "0.0.0.0:9000",
            &noncanonical_layout,
            Some(orchestrated),
            Some("rustfs-0.example"),
        )
        .await
        .unwrap_err();
        assert_eq!(err.kind(), ErrorKind::InvalidInput);

        let distinct_host_ports_layout = DisksLayout::from_volumes(
            [
                "http://rustfs-0.example:9000/data",
                "http://rustfs-1.example:9001/data",
                "http://rustfs-2.example:9000/data2",
                "http://rustfs-3.example:9000/data3",
            ]
            .as_slice(),
        )
        .expect("distinct-host port topology should parse");
        let distinct_host_ports = PoolEndpointList::create_pool_endpoints_with(
            "0.0.0.0:9000",
            &distinct_host_ports_layout,
            Some(orchestrated),
            Some("rustfs-0.example"),
        )
        .await
        .expect("the same path on different hosts and ports must remain valid");
        assert_eq!(distinct_host_ports.setup_type, SetupType::DistErasure);

        let duplicate_path_layout = DisksLayout::from_volumes(
            [
                "http://rustfs-0.example:9000/data0",
                "http://rustfs-1.example:9000/data1",
                "http://rustfs-1.example:9001/data1",
                "http://rustfs-2.example:9000/data2",
            ]
            .as_slice(),
        )
        .expect("distributed duplicate-path test topology should parse");
        let duplicate_path = PoolEndpointList::create_pool_endpoints_with(
            "0.0.0.0:9000",
            &duplicate_path_layout,
            Some(orchestrated),
            Some("rustfs-0.example"),
        )
        .await
        .unwrap_err();
        assert!(
            duplicate_path
                .to_string()
                .contains("same path can not be served by different port on the same explicit endpoint host")
        );

        let cross_pool_duplicate_layout = DisksLayout::from_volumes(
            [
                "http://rustfs-{0...1}.example:9000/data",
                "http://rustfs-{0...1}.example:9001/data",
            ]
            .as_slice(),
        )
        .expect("cross-pool duplicate-path topology should parse");
        let cross_pool_duplicate = PoolEndpointList::create_pool_endpoints_with(
            "0.0.0.0:9000",
            &cross_pool_duplicate_layout,
            Some(orchestrated),
            Some("rustfs-0.example"),
        )
        .await
        .unwrap_err();
        assert!(
            cross_pool_duplicate
                .to_string()
                .contains("same path can not be served by different port on the same explicit endpoint host")
        );

        let non_orchestrated =
            PoolEndpointList::create_pool_endpoints_with("0.0.0.0:9000", &layout, Some(bounded), Some("192.0.2.10"))
                .await
                .unwrap_err();
        assert!(
            non_orchestrated
                .to_string()
                .contains("only supported for distributed URL endpoints in orchestrated mode")
        );

        let mixed_layout = DisksLayout::from_volumes(["http://rustfs-{0...1}.example/data", "/data{0...1}"].as_slice())
            .expect("mixed multi-pool test topology should parse");
        let mixed = PoolEndpointList::create_pool_endpoints_with(
            "0.0.0.0:9000",
            &mixed_layout,
            Some(orchestrated),
            Some("rustfs-0.example"),
        )
        .await
        .unwrap_err();
        assert!(
            mixed
                .to_string()
                .contains("only supported for distributed URL endpoints in orchestrated mode")
        );
    }

    #[tokio::test]
    async fn retry_dns_operation_retries_with_backoff_without_real_sleep() {
        let deadline = DnsRetryDeadline::new(Duration::from_secs(1), DNS_RETRY_MAX_DELAY);
        let mut calls = 0_u32;
        let mut sleeps = Vec::new();

        let result = retry_dns_operation(
            || {
                calls += 1;
                let call = calls;
                async move {
                    if call < 3 {
                        Err(Error::new(ErrorKind::TimedOut, "resolver timeout"))
                    } else {
                        Ok(call)
                    }
                }
            },
            |delay| {
                sleeps.push(delay);
                async {}
            },
            &deadline,
            |err| Error::other(format!("permanent: {err}")),
            |attempts, timeout, err| Error::other(format!("timed out after {attempts} attempts and {timeout:?}: {err}")),
            |_, _, _, _| {},
        )
        .await
        .unwrap();

        assert_eq!(result, 3);
        assert_eq!(calls, 3);
        assert_eq!(sleeps.len(), 2);
        assert!(sleeps.iter().all(|delay| *delay <= Duration::from_secs(1)));
    }

    #[tokio::test]
    async fn retry_dns_operation_does_not_retry_configuration_errors() {
        let deadline = DnsRetryDeadline::new(Duration::from_secs(1), DNS_RETRY_MAX_DELAY);
        let mut calls = 0_u32;
        let mut sleeps = 0_u32;

        let err = retry_dns_operation(
            || {
                calls += 1;
                async { Err::<(), Error>(Error::new(ErrorKind::InvalidInput, "invalid URL endpoint format")) }
            },
            |_delay| {
                sleeps += 1;
                async {}
            },
            &deadline,
            |err| Error::other(format!("permanent: {err}")),
            |attempts, timeout, err| Error::other(format!("timed out after {attempts} attempts and {timeout:?}: {err}")),
            |_, _, _, _| {},
        )
        .await
        .unwrap_err();

        assert_eq!(calls, 1);
        assert_eq!(sleeps, 0);
        assert!(err.to_string().contains("permanent"));
    }

    #[tokio::test]
    async fn retry_dns_operation_times_out_with_context() {
        let deadline = DnsRetryDeadline::new(Duration::ZERO, DNS_RETRY_MAX_DELAY);
        let mut calls = 0_u32;
        let mut sleeps = 0_u32;

        let err = retry_dns_operation(
            || {
                calls += 1;
                async { Err::<(), Error>(Error::new(ErrorKind::TimedOut, "resolver timeout")) }
            },
            |_delay| {
                sleeps += 1;
                async {}
            },
            &deadline,
            |err| Error::other(format!("permanent: {err}")),
            |attempts, timeout, err| {
                Error::other(format!(
                    "endpoint 'endpoint-a' DNS resolution timed out after {attempts} attempts and {timeout:?}: {err}"
                ))
            },
            |_, _, _, _| {},
        )
        .await
        .unwrap_err();

        assert_eq!(calls, 1);
        assert_eq!(sleeps, 0);
        assert!(err.to_string().contains("endpoint-a"));
        assert!(err.to_string().contains("timed out after 1 attempts"));
    }

    #[tokio::test(start_paused = true)]
    async fn startup_dns_deadline_stops_pending_and_later_lookups() {
        let timeout = Duration::from_secs(3);
        let deadline = DnsRetryDeadline::new(timeout, DNS_RETRY_MAX_DELAY);
        let lookups = std::cell::Cell::new(0);
        let resolve = async |_host: Host<&str>| {
            lookups.set(lookups.get() + 1);
            std::future::pending::<Result<HashSet<IpAddr>>>().await
        };

        let err = tokio::time::timeout(
            timeout * 2,
            resolve_startup_host_with_retry(Host::Domain("node1"), "first endpoint", &deadline, &resolve),
        )
        .await
        .expect("a pending lookup must complete before the test deadline")
        .expect_err("a pending lookup must stop at the startup deadline");
        assert_eq!(err.kind(), ErrorKind::TimedOut);
        assert!(err.to_string().contains("first endpoint"));
        assert!(err.to_string().contains("startup DNS deadline elapsed"));
        assert_eq!(deadline.elapsed(), timeout);
        assert_eq!(lookups.get(), 1);

        let err = tokio::time::timeout(
            timeout * 2,
            resolve_startup_host_with_retry(Host::Domain("node2"), "second endpoint", &deadline, &resolve),
        )
        .await
        .expect("a later lookup must complete before the test deadline")
        .expect_err("an exhausted startup budget must prevent a new lookup");
        assert!(err.to_string().contains("second endpoint"));
        assert_eq!(lookups.get(), 1);
    }

    #[test]
    fn test_new_endpoints() {
        let test_cases = [
            (vec!["/d1", "/d2", "/d3", "/d4"], None, 1),
            (
                vec![
                    "http://localhost/d1",
                    "http://localhost/d2",
                    "http://localhost/d3",
                    "http://localhost/d4",
                ],
                None,
                2,
            ),
            (
                vec![
                    "http://example.org/d1",
                    "http://example.com/d1",
                    "http://example.net/d1",
                    "http://example.edu/d1",
                ],
                None,
                3,
            ),
            (
                vec![
                    "http://localhost/d1",
                    "http://localhost/d2",
                    "http://example.org/d1",
                    "http://example.org/d2",
                ],
                None,
                4,
            ),
            (
                vec![
                    "https://localhost:9000/d1",
                    "https://localhost:9001/d2",
                    "https://localhost:9002/d3",
                    "https://localhost:9003/d4",
                ],
                None,
                5,
            ),
            // It is valid WRT endpoint list that same path is expected with different port on same server.
            (
                vec![
                    "https://127.0.0.1:9000/d1",
                    "https://127.0.0.1:9001/d1",
                    "https://127.0.0.1:9002/d1",
                    "https://127.0.0.1:9003/d1",
                ],
                None,
                6,
            ),
            (vec!["d1", "d2", "d3", "d1"], Some(Error::other("duplicate endpoints found")), 7),
            (vec!["d1", "d2", "d3", "./d1"], Some(Error::other("duplicate endpoints found")), 8),
            (
                vec![
                    "http://localhost/d1",
                    "http://localhost/d2",
                    "http://localhost/d1",
                    "http://localhost/d4",
                ],
                Some(Error::other("duplicate endpoints found")),
                9,
            ),
            (
                vec!["ftp://server/d1", "http://server/d2", "http://server/d3", "http://server/d4"],
                Some(Error::other("invalid URL endpoint format")),
                10,
            ),
            (
                vec!["d1", "http://localhost/d2", "d3", "d4"],
                Some(Error::other("mixed style endpoints are not supported")),
                11,
            ),
            (
                vec![
                    "http://example.org/d1",
                    "https://example.com/d1",
                    "http://example.net/d1",
                    "https://example.edut/d1",
                ],
                Some(Error::other("mixed scheme is not supported")),
                12,
            ),
            (
                vec![
                    "192.168.1.210:9000/tmp/dir0",
                    "192.168.1.210:9000/tmp/dir1",
                    "192.168.1.210:9000/tmp/dir2",
                    "192.168.110:9000/tmp/dir3",
                ],
                Some(Error::other("invalid URL endpoint format: missing scheme http or https")),
                13,
            ),
        ];

        for test_case in test_cases {
            let args: Vec<String> = test_case.0.iter().map(|v| v.to_string()).collect();
            let ret = Endpoints::try_from(args.as_slice());

            match (test_case.1, ret) {
                (None, Err(e)) => panic!("{}: error: expected = <nil>, got = {}", test_case.2, e),
                (None, Ok(_)) => {}
                (Some(e), Ok(_)) => panic!("{}: error: expected = {}, got = <nil>", test_case.2, e),
                (Some(e), Err(e2)) => {
                    assert!(
                        e2.to_string().starts_with(&e.to_string()),
                        "{}: error: expected = {}, got = {}",
                        test_case.2,
                        e,
                        e2
                    )
                }
            }
        }
    }

    #[serial]
    #[tokio::test]
    async fn test_create_pool_endpoints() {
        with_disk_independence_check_bypassed(test_create_pool_endpoints_cases()).await;
    }

    async fn test_create_pool_endpoints_cases() {
        #[derive(Default)]
        struct TestCase<'a> {
            num: usize,
            server_addr: &'a str,
            args: Vec<&'a str>,
            expected_endpoints: Option<Endpoints>,
            expected_setup_type: Option<SetupType>,
            expected_err: Option<Error>,
        }

        // Filter ipList by IPs those do not start with '127.'.
        let non_loop_back_i_ps =
            must_get_local_ips().map_or(vec![], |v| v.into_iter().filter(|ip| ip.is_ipv4() && ip.is_loopback()).collect());
        if non_loop_back_i_ps.is_empty() {
            panic!("No non-loop back IP address found for this host");
        }
        let non_loop_back_ip = non_loop_back_i_ps[0];
        let remote_ip1 = "192.0.2.10";
        let remote_ip2 = "192.0.2.11";
        let remote_ip3 = "192.0.2.12";

        let case1_endpoint1 = format!("http://{non_loop_back_ip}/d1");
        let case1_endpoint2 = format!("http://{non_loop_back_ip}/d2");
        let args = vec![
            format!("http://{}:10000/d1", non_loop_back_ip),
            format!("http://{}:10000/d2", non_loop_back_ip),
            format!("http://{remote_ip1}:10000/d3"),
            format!("http://{remote_ip2}:10000/d4"),
        ];
        let (case1_ur_ls, case1_local_flags) = get_expected_endpoints(args, format!("http://{non_loop_back_ip}:10000/"));

        let case2_endpoint1 = format!("http://{non_loop_back_ip}/d1");
        let case2_endpoint2 = format!("http://{non_loop_back_ip}:9000/d2");
        let args = vec![
            format!("http://{}:10000/d1", non_loop_back_ip),
            format!("http://{}:9000/d2", non_loop_back_ip),
            format!("http://{remote_ip1}:10000/d3"),
            format!("http://{remote_ip2}:10000/d4"),
        ];
        let (case2_ur_ls, case2_local_flags) = get_expected_endpoints(args, format!("http://{non_loop_back_ip}:10000/"));

        let case3_endpoint1 = format!("http://{non_loop_back_ip}/d1");
        let args = vec![
            format!("http://{}:80/d1", non_loop_back_ip),
            format!("http://{remote_ip1}:9000/d2"),
            format!("http://{remote_ip2}:80/d3"),
            format!("http://{remote_ip3}:80/d4"),
        ];
        let (case3_ur_ls, case3_local_flags) = get_expected_endpoints(args, format!("http://{non_loop_back_ip}:80/"));

        let case4_endpoint1 = format!("http://{non_loop_back_ip}/d1");
        let args = vec![
            format!("http://{}:9000/d1", non_loop_back_ip),
            format!("http://{remote_ip1}:9000/d2"),
            format!("http://{remote_ip2}:9000/d3"),
            format!("http://{remote_ip3}:9000/d4"),
        ];
        let (case4_ur_ls, case4_local_flags) = get_expected_endpoints(args, format!("http://{non_loop_back_ip}:9000/"));

        let case5_endpoint1 = format!("http://{non_loop_back_ip}:9000/d1");
        let case5_endpoint2 = format!("http://{non_loop_back_ip}:9001/d2");
        let case5_endpoint3 = format!("http://{non_loop_back_ip}:9002/d3");
        let case5_endpoint4 = format!("http://{non_loop_back_ip}:9003/d4");
        let args = vec![
            case5_endpoint1.clone(),
            case5_endpoint2.clone(),
            case5_endpoint3.clone(),
            case5_endpoint4.clone(),
        ];
        let (case5_ur_ls, case5_local_flags) = get_expected_endpoints(args, format!("http://{non_loop_back_ip}:9000/"));

        let case6_endpoint1 = format!("http://{non_loop_back_ip}:9003/d4");
        let args = vec![
            "http://127.0.0.1:9000/d1".to_string(),
            "http://127.0.0.1:9001/d2".to_string(),
            "http://127.0.0.1:9002/d3".to_string(),
            case6_endpoint1.clone(),
        ];
        let (case6_ur_ls, case6_local_flags) = get_expected_endpoints(args, format!("http://{non_loop_back_ip}:9003/"));

        let case7_endpoint1 = format!("http://{non_loop_back_ip}:9001/export");
        let case7_endpoint2 = format!("http://{non_loop_back_ip}:9000/export");

        let test_cases = [
            TestCase {
                num: 1,
                server_addr: "localhost",
                expected_err: Some(Error::other("address localhost: missing port in address")),
                ..Default::default()
            },
            // Erasure Single Drive
            TestCase {
                num: 2,
                server_addr: "127.0.0.1:9000",
                args: vec!["http://127.0.0.1/d1"],
                expected_err: Some(Error::other("use path style endpoint for single node setup")),
                ..Default::default()
            },
            TestCase {
                num: 3,
                server_addr: "0.0.0.0:443",
                args: vec!["/d1"],
                expected_endpoints: Some(Endpoints(vec![Endpoint {
                    url: must_file_path("/d1"),
                    is_local: true,
                    pool_idx: 0,
                    set_idx: 0,
                    disk_idx: 0,
                }])),
                expected_setup_type: Some(SetupType::ErasureSD),
                ..Default::default()
            },
            TestCase {
                num: 4,
                server_addr: "127.0.0.1:10000",
                args: vec!["/d1"],
                expected_endpoints: Some(Endpoints(vec![Endpoint {
                    url: must_file_path("/d1"),
                    is_local: true,
                    pool_idx: 0,
                    set_idx: 0,
                    disk_idx: 0,
                }])),
                expected_setup_type: Some(SetupType::ErasureSD),
                ..Default::default()
            },
            TestCase {
                num: 5,
                server_addr: "127.0.0.1:9000",
                args: vec![
                    "https://127.0.0.1:9000/d1",
                    "https://127.0.0.1:9001/d1",
                    "https://192.0.2.1/d1",
                    "https://192.0.2.1/d2",
                ],
                expected_err: Some(Error::other("same path '/d1' can not be served by different port on same address")),
                ..Default::default()
            },
            // Erasure Setup with PathEndpointType
            TestCase {
                num: 6,
                server_addr: "0.0.0.0:1234",
                args: vec!["/d1", "/d2", "/d3", "/d4"],
                expected_endpoints: Some(Endpoints(vec![
                    Endpoint {
                        url: must_file_path("/d1"),
                        is_local: true,
                        pool_idx: 0,
                        set_idx: 0,
                        disk_idx: 0,
                    },
                    Endpoint {
                        url: must_file_path("/d2"),
                        is_local: true,
                        pool_idx: 0,
                        set_idx: 0,
                        disk_idx: 0,
                    },
                    Endpoint {
                        url: must_file_path("/d3"),
                        is_local: true,
                        pool_idx: 0,
                        set_idx: 0,
                        disk_idx: 0,
                    },
                    Endpoint {
                        url: must_file_path("/d4"),
                        is_local: true,
                        pool_idx: 0,
                        set_idx: 0,
                        disk_idx: 0,
                    },
                ])),
                expected_setup_type: Some(SetupType::Erasure),
                ..Default::default()
            },
            // DistErasure Setup with URLEndpointType
            TestCase {
                num: 7,
                server_addr: "0.0.0.0:9000",
                args: vec![
                    "http://127.0.0.1/d1",
                    "http://127.0.0.1/d2",
                    "http://127.0.0.1/d3",
                    "http://127.0.0.1/d4",
                ],
                expected_endpoints: Some(Endpoints(vec![
                    Endpoint {
                        url: must_url("http://127.0.0.1:9000/d1"),
                        is_local: true,
                        pool_idx: 0,
                        set_idx: 0,
                        disk_idx: 0,
                    },
                    Endpoint {
                        url: must_url("http://127.0.0.1:9000/d2"),
                        is_local: true,
                        pool_idx: 0,
                        set_idx: 0,
                        disk_idx: 0,
                    },
                    Endpoint {
                        url: must_url("http://127.0.0.1:9000/d3"),
                        is_local: true,
                        pool_idx: 0,
                        set_idx: 0,
                        disk_idx: 0,
                    },
                    Endpoint {
                        url: must_url("http://127.0.0.1:9000/d4"),
                        is_local: true,
                        pool_idx: 0,
                        set_idx: 0,
                        disk_idx: 0,
                    },
                ])),
                expected_setup_type: Some(SetupType::Erasure),
                ..Default::default()
            },
            // DistErasure Setup with URLEndpointType having mixed naming to local host.
            TestCase {
                num: 8,
                server_addr: "127.0.0.1:10000",
                args: vec![
                    "http://[::1]/d1",
                    "http://[::1]/d2",
                    "http://127.0.0.1/d3",
                    "http://127.0.0.1/d4",
                ],
                expected_err: Some(Error::other("all local endpoints should not have different hostnames/ips")),
                ..Default::default()
            },
            TestCase {
                num: 9,
                server_addr: "0.0.0.0:9001",
                args: vec![
                    "http://10.0.0.1:9000/export",
                    "http://10.0.0.2:9000/export",
                    case7_endpoint1.as_str(),
                    "http://10.0.0.2:9001/export",
                ],
                expected_err: Some(Error::other("same path '/export' can not be served by different port on same address")),
                ..Default::default()
            },
            TestCase {
                num: 10,
                server_addr: "0.0.0.0:9000",
                args: vec![
                    "http://127.0.0.1:9000/export",
                    case7_endpoint2.as_str(),
                    "http://10.0.0.1:9000/export",
                    "http://10.0.0.2:9000/export",
                ],
                expected_err: Some(Error::other("path '/export' cannot be served by different address on same server")),
                ..Default::default()
            },
            // DistErasure type
            TestCase {
                num: 11,
                server_addr: "127.0.0.1:10000",
                args: vec![
                    case1_endpoint1.as_str(),
                    case1_endpoint2.as_str(),
                    "http://192.0.2.10/d3",
                    "http://192.0.2.11/d4",
                ],
                expected_endpoints: Some(Endpoints(vec![
                    Endpoint {
                        url: case1_ur_ls[0].clone(),
                        is_local: case1_local_flags[0],
                        pool_idx: 0,
                        set_idx: 0,
                        disk_idx: 0,
                    },
                    Endpoint {
                        url: case1_ur_ls[1].clone(),
                        is_local: case1_local_flags[1],
                        pool_idx: 0,
                        set_idx: 0,
                        disk_idx: 0,
                    },
                    Endpoint {
                        url: case1_ur_ls[2].clone(),
                        is_local: case1_local_flags[2],
                        pool_idx: 0,
                        set_idx: 0,
                        disk_idx: 0,
                    },
                    Endpoint {
                        url: case1_ur_ls[3].clone(),
                        is_local: case1_local_flags[3],
                        pool_idx: 0,
                        set_idx: 0,
                        disk_idx: 0,
                    },
                ])),
                expected_setup_type: Some(SetupType::DistErasure),
                ..Default::default()
            },
            TestCase {
                num: 12,
                server_addr: "127.0.0.1:10000",
                args: vec![
                    case2_endpoint1.as_str(),
                    case2_endpoint2.as_str(),
                    "http://192.0.2.10/d3",
                    "http://192.0.2.11/d4",
                ],
                expected_endpoints: Some(Endpoints(vec![
                    Endpoint {
                        url: case2_ur_ls[0].clone(),
                        is_local: case2_local_flags[0],
                        pool_idx: 0,
                        set_idx: 0,
                        disk_idx: 0,
                    },
                    Endpoint {
                        url: case2_ur_ls[1].clone(),
                        is_local: case2_local_flags[1],
                        pool_idx: 0,
                        set_idx: 0,
                        disk_idx: 0,
                    },
                    Endpoint {
                        url: case2_ur_ls[2].clone(),
                        is_local: case2_local_flags[2],
                        pool_idx: 0,
                        set_idx: 0,
                        disk_idx: 0,
                    },
                    Endpoint {
                        url: case2_ur_ls[3].clone(),
                        is_local: case2_local_flags[3],
                        pool_idx: 0,
                        set_idx: 0,
                        disk_idx: 0,
                    },
                ])),
                expected_setup_type: Some(SetupType::DistErasure),
                ..Default::default()
            },
            TestCase {
                num: 13,
                server_addr: "0.0.0.0:80",
                args: vec![
                    case3_endpoint1.as_str(),
                    "http://192.0.2.10:9000/d2",
                    "http://192.0.2.11/d3",
                    "http://192.0.2.12/d4",
                ],
                expected_endpoints: Some(Endpoints(vec![
                    Endpoint {
                        url: case3_ur_ls[0].clone(),
                        is_local: case3_local_flags[0],
                        pool_idx: 0,
                        set_idx: 0,
                        disk_idx: 0,
                    },
                    Endpoint {
                        url: case3_ur_ls[1].clone(),
                        is_local: case3_local_flags[1],
                        pool_idx: 0,
                        set_idx: 0,
                        disk_idx: 0,
                    },
                    Endpoint {
                        url: case3_ur_ls[2].clone(),
                        is_local: case3_local_flags[2],
                        pool_idx: 0,
                        set_idx: 0,
                        disk_idx: 0,
                    },
                    Endpoint {
                        url: case3_ur_ls[3].clone(),
                        is_local: case3_local_flags[3],
                        pool_idx: 0,
                        set_idx: 0,
                        disk_idx: 0,
                    },
                ])),
                expected_setup_type: Some(SetupType::DistErasure),
                ..Default::default()
            },
            TestCase {
                num: 14,
                server_addr: "0.0.0.0:9000",
                args: vec![
                    case4_endpoint1.as_str(),
                    "http://192.0.2.10/d2",
                    "http://192.0.2.11/d3",
                    "http://192.0.2.12/d4",
                ],
                expected_endpoints: Some(Endpoints(vec![
                    Endpoint {
                        url: case4_ur_ls[0].clone(),
                        is_local: case4_local_flags[0],
                        pool_idx: 0,
                        set_idx: 0,
                        disk_idx: 0,
                    },
                    Endpoint {
                        url: case4_ur_ls[1].clone(),
                        is_local: case4_local_flags[1],
                        pool_idx: 0,
                        set_idx: 0,
                        disk_idx: 0,
                    },
                    Endpoint {
                        url: case4_ur_ls[2].clone(),
                        is_local: case4_local_flags[2],
                        pool_idx: 0,
                        set_idx: 0,
                        disk_idx: 0,
                    },
                    Endpoint {
                        url: case4_ur_ls[3].clone(),
                        is_local: case4_local_flags[3],
                        pool_idx: 0,
                        set_idx: 0,
                        disk_idx: 0,
                    },
                ])),
                expected_setup_type: Some(SetupType::DistErasure),
                ..Default::default()
            },
            TestCase {
                num: 15,
                server_addr: "0.0.0.0:9000",
                args: vec![
                    case5_endpoint1.as_str(),
                    case5_endpoint2.as_str(),
                    case5_endpoint3.as_str(),
                    case5_endpoint4.as_str(),
                ],
                expected_endpoints: Some(Endpoints(vec![
                    Endpoint {
                        url: case5_ur_ls[0].clone(),
                        is_local: case5_local_flags[0],
                        pool_idx: 0,
                        set_idx: 0,
                        disk_idx: 0,
                    },
                    Endpoint {
                        url: case5_ur_ls[1].clone(),
                        is_local: case5_local_flags[1],
                        pool_idx: 0,
                        set_idx: 0,
                        disk_idx: 0,
                    },
                    Endpoint {
                        url: case5_ur_ls[2].clone(),
                        is_local: case5_local_flags[2],
                        pool_idx: 0,
                        set_idx: 0,
                        disk_idx: 0,
                    },
                    Endpoint {
                        url: case5_ur_ls[3].clone(),
                        is_local: case5_local_flags[3],
                        pool_idx: 0,
                        set_idx: 0,
                        disk_idx: 0,
                    },
                ])),
                expected_setup_type: Some(SetupType::DistErasure),
                ..Default::default()
            },
            TestCase {
                num: 16,
                server_addr: "0.0.0.0:9003",
                args: vec![
                    "http://127.0.0.1:9000/d1",
                    "http://127.0.0.1:9001/d2",
                    "http://127.0.0.1:9002/d3",
                    case6_endpoint1.as_str(),
                ],
                expected_endpoints: Some(Endpoints(vec![
                    Endpoint {
                        url: case6_ur_ls[0].clone(),
                        is_local: case6_local_flags[0],
                        pool_idx: 0,
                        set_idx: 0,
                        disk_idx: 0,
                    },
                    Endpoint {
                        url: case6_ur_ls[1].clone(),
                        is_local: case6_local_flags[1],
                        pool_idx: 0,
                        set_idx: 0,
                        disk_idx: 0,
                    },
                    Endpoint {
                        url: case6_ur_ls[2].clone(),
                        is_local: case6_local_flags[2],
                        pool_idx: 0,
                        set_idx: 0,
                        disk_idx: 0,
                    },
                    Endpoint {
                        url: case6_ur_ls[3].clone(),
                        is_local: case6_local_flags[3],
                        pool_idx: 0,
                        set_idx: 0,
                        disk_idx: 0,
                    },
                ])),
                expected_setup_type: Some(SetupType::DistErasure),
                ..Default::default()
            },
        ];

        for test_case in test_cases {
            let disks_layout = match DisksLayout::from_volumes(test_case.args.as_slice()) {
                Ok(v) => v,
                Err(e) => {
                    if test_case.expected_err.is_none() {
                        panic!("Test {}: unexpected error: {}", test_case.num, e);
                    }
                    continue;
                }
            };

            match (
                test_case.expected_err,
                PoolEndpointList::create_pool_endpoints_with(
                    test_case.server_addr,
                    &disks_layout,
                    Some(bounded_test_policy()),
                    None,
                )
                .await,
            ) {
                (None, Err(err)) => panic!("Test {}: error: expected = <nil>, got = {}", test_case.num, err),
                (Some(err), Ok(_)) => panic!("Test {}: error: expected = {}, got = <nil>", test_case.num, err),
                (Some(e), Err(e2)) => {
                    assert_eq!(
                        e.to_string(),
                        e2.to_string(),
                        "Test {}: error: expected = {}, got = {}",
                        test_case.num,
                        e,
                        e2
                    )
                }
                (None, Ok(pools)) => {
                    if Some(&pools.setup_type) != test_case.expected_setup_type.as_ref() {
                        panic!(
                            "Test {}: setupType: expected = {:?}, got = {:?}",
                            test_case.num, test_case.expected_setup_type, pools.setup_type
                        )
                    }

                    let left_len = test_case.expected_endpoints.as_ref().map(|v| v.as_ref().len());
                    let right_len = pools.as_ref().first().map(|v| v.as_ref().len());

                    if left_len != right_len {
                        panic!("Test {}: endpoints len: expected = {:?}, got = {:?}", test_case.num, left_len, right_len);
                    }

                    for (i, ep) in pools.as_ref()[0].as_ref().iter().enumerate() {
                        assert_eq!(
                            ep.to_string(),
                            test_case.expected_endpoints.as_ref().unwrap().as_ref()[i].to_string(),
                            "Test {}: endpoints: expected = {}, got = {}",
                            test_case.num,
                            test_case.expected_endpoints.as_ref().unwrap().as_ref()[i],
                            ep
                        )
                    }
                }
            }
        }
    }

    fn must_file_path(s: impl AsRef<Path>) -> url::Url {
        let path = s.as_ref().absolutize().expect("absolute test path");
        let url = url::Url::from_file_path(&path);

        assert!(url.is_ok(), "failed to convert path to URL: {}", path.display());

        url.unwrap()
    }

    fn must_url(s: &str) -> url::Url {
        url::Url::parse(s).unwrap()
    }

    /// Deterministic bounded policy for endpoint-resolution tests, so they run
    /// the DNS-IP validation regardless of the CI runner's ambient
    /// `KUBERNETES_SERVICE_HOST` (which would otherwise select orchestrated mode
    /// and defer that validation).
    fn bounded_test_policy() -> StartupTopologyPolicy {
        StartupTopologyPolicy {
            mode: StartupTopologyWaitMode::Bounded,
            wait_timeout: Duration::from_secs(1),
            retry_max_delay: DNS_RETRY_MAX_DELAY,
        }
    }

    fn orchestrated_test_policy() -> StartupTopologyPolicy {
        StartupTopologyPolicy {
            mode: StartupTopologyWaitMode::Orchestrated,
            wait_timeout: Duration::MAX,
            retry_max_delay: DNS_RETRY_MAX_DELAY,
        }
    }

    fn get_expected_endpoints(args: Vec<String>, prefix: String) -> (Vec<url::Url>, Vec<bool>) {
        let mut urls = vec![];
        let mut local_flags = vec![];
        for arg in args {
            urls.push(url::Url::parse(&arg).unwrap());
            local_flags.push(arg.starts_with(&prefix));
        }

        (urls, local_flags)
    }

    #[serial]
    #[tokio::test]
    async fn test_create_server_endpoints() {
        with_disk_independence_check_bypassed(test_create_server_endpoints_cases()).await;
    }

    async fn test_create_server_endpoints_cases() {
        let test_cases = [
            // Invalid input.
            ("", vec![], false),
            // Range cannot be negative.
            ("0.0.0.0:9000", vec!["/export1{-1...1}"], false),
            // Range cannot start bigger than end.
            ("0.0.0.0:9000", vec!["/export1{64...1}"], false),
            // Range can only be numeric.
            ("0.0.0.0:9000", vec!["/export1{a...z}"], false),
            // Duplicate disks not allowed.
            ("0.0.0.0:9000", vec!["/export1{1...32}", "/export1{1...32}"], false),
            // Same host cannot export same disk on two ports - special case localhost.
            ("0.0.0.0:9001", vec!["http://localhost:900{1...2}/export{1...64}"], false),
            // Valid inputs.
            ("0.0.0.0:9000", vec!["/export1"], true),
            ("0.0.0.0:9000", vec!["/export1", "/export2", "/export3", "/export4"], true),
            ("0.0.0.0:9000", vec!["/export1{1...64}"], true),
            ("0.0.0.0:9000", vec!["/export1{01...64}"], true),
            ("0.0.0.0:9000", vec!["/export1{1...32}", "/export1{33...64}"], true),
            ("0.0.0.0:9001", vec!["http://localhost:9001/export{1...64}"], true),
            ("0.0.0.0:9001", vec!["http://localhost:9001/export{01...64}"], true),
        ];

        for (i, test_case) in test_cases.iter().enumerate() {
            let disks_layout = match DisksLayout::from_volumes(test_case.1.as_slice()) {
                Ok(v) => v,
                Err(e) => {
                    if test_case.2 {
                        panic!("Test {}: unexpected error: {}", i + 1, e);
                    }
                    continue;
                }
            };

            let ret =
                EndpointServerPools::create_server_endpoints_with(test_case.0, &disks_layout, Some(bounded_test_policy()), None)
                    .await;

            if let Err(err) = ret {
                if test_case.2 {
                    panic!("Test {}: Expected success but failed instead {}", i + 1, err)
                }
            } else if !test_case.2 {
                panic!("Test {}: expected failure but passed instead", i + 1);
            }
        }
    }

    #[cfg(windows)]
    #[serial]
    #[tokio::test]
    async fn windows_url_endpoints_on_one_volume_resolve_and_report_shared_volume() {
        async_with_vars([(ENV_UNSAFE_BYPASS_DISK_CHECK, None::<&str>), (ENV_MINIO_CI, None::<&str>)], async {
            let dir = tempfile::tempdir().unwrap();
            let mut endpoints = Vec::new();
            for name in ["disk1", "disk2"] {
                let disk = dir.path().join(name);
                std::fs::create_dir_all(&disk).unwrap();
                let drive_path = disk.to_string_lossy().replace('\\', "/");
                let mut endpoint = Endpoint::try_from(format!("http://127.0.0.1:9000/{drive_path}").as_str()).unwrap();
                endpoint.is_local = true;
                endpoints.push(endpoint);
            }

            let err = validate_local_physical_disk_independence(&[Endpoints::from(endpoints)]).unwrap_err();

            // Before the drive-path fix, `/C:/...` failed canonicalization here
            // with "failed to resolve local endpoint path".
            let err_text = err.to_string();
            assert!(
                !err_text.contains("failed to resolve local endpoint path"),
                "unexpected error: {err_text}"
            );
            assert!(err_text.contains("distinct physical disks"), "unexpected error: {err_text}");
            assert!(err_text.contains("same drive letter or mounted volume"), "unexpected error: {err_text}");
            assert!(err_text.contains(ENV_UNSAFE_BYPASS_DISK_CHECK), "unexpected error: {err_text}");
        })
        .await;
    }

    #[cfg(target_os = "linux")]
    #[serial]
    #[tokio::test]
    async fn reject_shared_local_physical_disks_by_default() {
        async_with_vars([(ENV_UNSAFE_BYPASS_DISK_CHECK, None::<&str>), (ENV_MINIO_CI, None::<&str>)], async {
            let dir = tempdir().unwrap();
            let disk1 = dir.path().join("disk1");
            let disk2 = dir.path().join("disk2");
            std::fs::create_dir_all(&disk1).unwrap();
            std::fs::create_dir_all(&disk2).unwrap();

            let args = vec![disk1.to_string_lossy().into_owned(), disk2.to_string_lossy().into_owned()];
            let layout = DisksLayout::from_volumes(args.as_slice()).unwrap();

            let err = EndpointServerPools::create_server_endpoints("0.0.0.0:9000", &layout)
                .await
                .unwrap_err();

            let err_text = err.to_string();
            assert!(err_text.contains("distinct physical disks"), "unexpected error: {err_text}");
            assert!(err_text.contains(ENV_UNSAFE_BYPASS_DISK_CHECK), "unexpected error: {err_text}");
            assert!(err_text.contains("validation diagnostics:"), "unexpected error: {err_text}");
            assert!(err_text.contains("st_dev='"), "unexpected error: {err_text}");
            assert!(err_text.contains("device_ids=["), "unexpected error: {err_text}");
        })
        .await;
    }

    #[cfg(target_os = "linux")]
    #[serial]
    #[tokio::test]
    async fn allow_shared_local_physical_disks_with_explicit_env_bypass() {
        async_with_vars([(ENV_UNSAFE_BYPASS_DISK_CHECK, Some("true"))], async {
            let dir = tempdir().unwrap();
            let disk1 = dir.path().join("disk1");
            let disk2 = dir.path().join("disk2");
            std::fs::create_dir_all(&disk1).unwrap();
            std::fs::create_dir_all(&disk2).unwrap();

            let args = vec![disk1.to_string_lossy().into_owned(), disk2.to_string_lossy().into_owned()];
            let layout = DisksLayout::from_volumes(args.as_slice()).unwrap();

            let ret = EndpointServerPools::create_server_endpoints("0.0.0.0:9000", &layout).await;
            assert!(ret.is_ok(), "expected bypassed disk validation to succeed, got {ret:?}");
        })
        .await;
    }

    #[cfg(target_os = "linux")]
    #[serial]
    #[tokio::test]
    async fn allow_shared_local_physical_disks_with_minio_ci_alias() {
        async_with_vars([(ENV_UNSAFE_BYPASS_DISK_CHECK, None::<&str>), (ENV_MINIO_CI, Some("1"))], async {
            let dir = tempdir().unwrap();
            let disk1 = dir.path().join("disk1");
            let disk2 = dir.path().join("disk2");
            std::fs::create_dir_all(&disk1).unwrap();
            std::fs::create_dir_all(&disk2).unwrap();

            let args = vec![disk1.to_string_lossy().into_owned(), disk2.to_string_lossy().into_owned()];
            let layout = DisksLayout::from_volumes(args.as_slice()).unwrap();

            let ret = EndpointServerPools::create_server_endpoints("0.0.0.0:9000", &layout).await;
            assert!(ret.is_ok(), "expected MINIO_CI alias to bypass disk validation, got {ret:?}");
        })
        .await;
    }

    #[test]
    fn pool_cmd_lines_match_modulo_http_scheme_preserves_host_port_path_and_order_invariants() {
        assert!(super::pool_cmd_lines_match_modulo_http_scheme(
            "http://p0-n{1...3}.rustfs.com.cn:9000/data{1...2}",
            "https://p0-n{1...3}.rustfs.com.cn:9000/data{1...2}",
        ));
        assert!(super::pool_cmd_lines_match_modulo_http_scheme(
            "https://P0-N{1...4}.RUSTFS.COM.CN:9000/data/rustfs{1...4}",
            "http://p0-n{1...4}.rustfs.com.cn:9000/data/rustfs{1...4}",
        ));
        assert!(super::pool_cmd_lines_match_modulo_http_scheme(
            "http://node{1...4}.rustfs.com.cn/data{1...4}",
            "https://node{1...4}.rustfs.com.cn/data{1...4}",
        ));
        assert!(super::pool_cmd_lines_match_modulo_http_scheme(
            "http://127.0.0.1:9000/d1 http://127.0.0.1:9000/d2",
            "https://127.0.0.1:9000/d1 https://127.0.0.1:9000/d2",
        ));

        // Reject port, host, path, order, drive-count, and style mutations.
        assert!(!super::pool_cmd_lines_match_modulo_http_scheme(
            "http://node{1...4}.rustfs.com.cn:80/data{1...4}",
            "https://node{1...4}.rustfs.com.cn/data{1...4}",
        ));
        assert!(!super::pool_cmd_lines_match_modulo_http_scheme(
            "http://node{1...4}.rustfs.com.cn:9000/data{1...4}",
            "https://node{1...4}.rustfs.com.cn:9443/data{1...4}",
        ));
        assert!(!super::pool_cmd_lines_match_modulo_http_scheme(
            "http://node{1...4}.rustfs.com.cn:9000/data{1...4}",
            "https://other{1...4}.rustfs.com.cn:9000/data{1...4}",
        ));
        assert!(!super::pool_cmd_lines_match_modulo_http_scheme(
            "http://node{1...4}.rustfs.com.cn:9000/data{1...4}",
            "https://node{1...4}.rustfs.com.cn:9000/other{1...4}",
        ));
        assert!(!super::pool_cmd_lines_match_modulo_http_scheme(
            "http://127.0.0.1:9000/d1 http://127.0.0.1:9000/d2",
            "https://127.0.0.1:9000/d2 https://127.0.0.1:9000/d1",
        ));
        assert!(!super::pool_cmd_lines_match_modulo_http_scheme(
            "http://127.0.0.1:9000/d1 http://127.0.0.1:9000/d2",
            "https://127.0.0.1:9000/d{1...2}",
        ));
        assert!(!super::pool_cmd_lines_match_modulo_http_scheme("/data{1...4}", "/data{1...4}"));
        assert_eq!(
            super::alternate_http_scheme_pool_cmd_line("http://p0-n{1...3}.rustfs.com.cn:9000/data{1...2}").as_deref(),
            Some("https://p0-n{1...3}.rustfs.com.cn:9000/data{1...2}"),
        );
        assert_eq!(
            super::alternate_http_scheme_pool_cmd_line("https://p0-n{1...3}.rustfs.com.cn:9000/data{1...2}").as_deref(),
            Some("http://p0-n{1...3}.rustfs.com.cn:9000/data{1...2}"),
        );
    }
}
