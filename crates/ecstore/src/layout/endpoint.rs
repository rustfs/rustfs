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

use crate::disk::error::{Error, Result};
use path_absolutize::Absolutize;
use rustfs_utils::{is_local_host, is_socket_addr};
use std::{borrow::Cow, fmt::Display, path::Path};
use tracing::debug;
use url::{ParseError, Url};

#[cfg(windows)]
pub(crate) fn windows_fallback_local_path(
    path: &str,
    canonicalize_error: &std::io::Error,
    context: &'static str,
) -> std::io::Result<std::path::PathBuf> {
    let absolute = Path::new(path).absolutize()?.to_path_buf();
    tracing::warn!(
        path = %path,
        canonicalize_error = %canonicalize_error,
        resolved = ?absolute,
        context = context,
        "using windows fallback path resolution for local endpoint"
    );
    Ok(absolute)
}

/// enum for endpoint type.
#[derive(PartialEq, Eq, Debug)]
pub enum EndpointType {
    /// path style endpoint type enum.
    Path,

    /// URL style endpoint type enum.
    Url,
}

/// any type of endpoint.
#[derive(Debug, PartialEq, Eq, Clone, Hash)]
pub struct Endpoint {
    pub url: Url,
    pub is_local: bool,

    pub pool_idx: i32,
    pub set_idx: i32,
    pub disk_idx: i32,
}

impl Display for Endpoint {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.display_name())
    }
}

impl Endpoint {
    pub(crate) fn display_name(&self) -> Cow<'_, str> {
        if self.url.scheme() == "file" {
            Cow::Owned(self.get_file_path())
        } else {
            Cow::Borrowed(self.url.as_str())
        }
    }
}

impl TryFrom<&str> for Endpoint {
    /// The type returned in the event of a conversion error.
    type Error = Error;

    /// Performs the conversion.
    fn try_from(value: &str) -> std::result::Result<Self, Self::Error> {
        const INVALID_URL_PORT: &str = "invalid URL endpoint format: port number must be between 1 to 65535";

        // check whether given path is not empty.
        if ["", "/", "\\"].iter().any(|&v| v.eq(value)) {
            return Err(Error::other("empty or root endpoint is not supported"));
        }

        let mut is_local = false;
        let url = match Url::parse(value) {
            Ok(url) if url.port() == Some(0) => return Err(Error::other(INVALID_URL_PORT)),
            #[allow(unused_mut)]
            Ok(mut url) if url.has_host() => {
                // URL style of endpoint.
                // Valid URL style endpoint is
                // - Scheme field must contain "http" or "https"
                // - All field should be empty except Host and Path.
                if !((url.scheme() == "http" || url.scheme() == "https")
                    && url.username().is_empty()
                    && url.password().is_none()
                    && url.fragment().is_none()
                    && url.query().is_none())
                {
                    return Err(Error::other("invalid URL endpoint format"));
                }

                let path = url.path().to_string();

                #[cfg(not(windows))]
                let path = Path::new(&path).absolutize()?;

                #[cfg(windows)]
                let path = match strip_windows_drive_url_path(&path) {
                    // Url::path() exposes file-like Windows paths as `/C:/...`.
                    // Strip only that synthetic leading slash; plain URL paths
                    // such as `/export1` must stay URL paths, not become
                    // relative paths under the current drive.
                    Some(drive_path) => Path::new(drive_path).absolutize()?.to_string_lossy().into_owned(),
                    None => path,
                };
                #[cfg(windows)]
                let path = Path::new(&path);

                debug!("endpoint try_from: path={}", path.display());

                // A Windows drive root such as `C:\` has no parent, but it is
                // accepted for parity with the path-style `C:\` endpoint.
                #[cfg(windows)]
                let is_root = path.parent().is_none() && !is_windows_drive_root(path);
                #[cfg(not(windows))]
                let is_root = path.parent().is_none();
                if is_root || path.as_os_str().is_empty() {
                    return Err(Error::other("empty or root path is not supported in URL endpoint"));
                }
                #[cfg(windows)]
                reject_windows_unc_path(path)?;

                match path.to_str() {
                    Some(v) => url.set_path(v),
                    None => return Err(Error::other("invalid path")),
                }

                url
            }
            Ok(_) => {
                // like d:/foo
                is_local = true;
                url_parse_from_file_path(value)?
            }
            Err(e) => match e {
                ParseError::InvalidPort => return Err(Error::other(INVALID_URL_PORT)),
                ParseError::EmptyHost => return Err(Error::other("invalid URL endpoint format: empty host name")),
                ParseError::RelativeUrlWithoutBase => {
                    // like /foo
                    is_local = true;
                    url_parse_from_file_path(value)?
                }
                _ => return Err(Error::other(format!("invalid URL endpoint format: {e}"))),
            },
        };

        Ok(Endpoint {
            url,
            is_local,
            pool_idx: -1,
            set_idx: -1,
            disk_idx: -1,
        })
    }
}

impl std::str::FromStr for Endpoint {
    type Err = Error;

    fn from_str(value: &str) -> std::result::Result<Self, Self::Err> {
        Self::try_from(value)
    }
}

impl Endpoint {
    /// returns type of endpoint.
    pub fn get_type(&self) -> EndpointType {
        if self.url.scheme() == "file" {
            EndpointType::Path
        } else {
            EndpointType::Url
        }
    }

    /// sets a specific pool number to this node
    pub fn set_pool_index(&mut self, idx: usize) {
        self.pool_idx = idx as i32
    }

    /// sets a specific set number to this node
    pub fn set_set_index(&mut self, idx: usize) {
        self.set_idx = idx as i32
    }

    /// sets a specific disk number to this node
    pub fn set_disk_index(&mut self, idx: usize) {
        self.disk_idx = idx as i32
    }

    /// resolves the host and updates if it is local or not.
    pub fn update_is_local(&mut self, local_port: u16) -> Result<()> {
        match (self.url.scheme(), self.url.host()) {
            (v, Some(host)) if v != "file" => {
                self.is_local = is_local_host(host, self.url.port().unwrap_or_default(), local_port)?;
            }
            _ => {}
        }

        Ok(())
    }

    /// returns the host to be used for grid connections.
    pub fn grid_host(&self) -> String {
        match (self.url.host(), self.url.port()) {
            (Some(host), Some(port)) => {
                debug!("grid_host scheme={}: host={}, port={}", self.url.scheme(), host, port);
                format!("{}://{}:{}", self.url.scheme(), host, port)
            }
            (Some(host), None) => {
                debug!("grid_host scheme={}: host={}", self.url.scheme(), host);
                format!("{}://{}", self.url.scheme(), host)
            }
            _ => String::new(),
        }
    }

    pub fn host_port(&self) -> String {
        match (self.url.host(), self.url.port()) {
            (Some(host), Some(port)) => {
                debug!("host_port host={}, port={}", host, port);
                format!("{host}:{port}")
            }
            (Some(host), None) => {
                debug!("host_port host={}, port={}", host, self.url.port().unwrap_or(0));
                format!("{host}")
            }
            _ => String::new(),
        }
    }

    pub fn get_file_path(&self) -> String {
        let path: &str = self.url.path();
        let decoded: std::borrow::Cow<'_, str> = match urlencoding::decode(path) {
            Ok(decoded) => decoded,
            Err(e) => {
                debug!("Failed to decode path '{}': {}, using original path", path, e);
                std::borrow::Cow::Borrowed(path)
            }
        };
        // Url::path() always starts with `/`, so every scheme stores a Windows
        // drive path as `/C:/...`. Restore the drive path for `file` and
        // `http(s)` endpoints alike; Windows would otherwise resolve `/C:/data`
        // as an invalid `C:` component under the current drive.
        #[cfg(windows)]
        if let Some(drive_path) = strip_windows_drive_url_path(&decoded) {
            debug!("get_file_path windows: path={}", drive_path);
            return drive_path.to_string();
        }
        decoded.into_owned()
    }
}

/// Returns `C:/...` for a URL path shaped like `/C:/...`, otherwise `None`.
///
/// The separator after the colon is required: `/C:foo` is a plain URL path,
/// and `/export1` must never be reinterpreted as a drive path.
#[cfg_attr(not(windows), allow(dead_code))]
fn strip_windows_drive_url_path(path: &str) -> Option<&str> {
    let bytes = path.as_bytes();
    if bytes.len() >= 4 && bytes[0] == b'/' && bytes[1].is_ascii_alphabetic() && bytes[2] == b':' && bytes[3] == b'/' {
        Some(&path[1..])
    } else {
        None
    }
}

#[cfg(windows)]
fn is_windows_drive_root(path: &Path) -> bool {
    use std::path::{Component, Prefix};

    let mut components = path.components();
    matches!(
        components.next(),
        Some(Component::Prefix(prefix)) if matches!(prefix.kind(), Prefix::Disk(_) | Prefix::VerbatimDisk(_))
    ) && matches!(components.next(), Some(Component::RootDir))
        && components.next().is_none()
}

/// UNC shares are rejected instead of supported: `Url::from_file_path` turns
/// `\\nas\share\d1` into `file://nas/share/d1`, so the share server would be
/// read as the endpoint host and the share name dropped from the drive path,
/// and a network share does not provide the local-volume semantics (atomic
/// rename, fsync, volume identity) that erasure-coded drives rely on.
#[cfg(windows)]
fn reject_windows_unc_path(path: &Path) -> Result<()> {
    use std::path::{Component, Prefix};

    if let Some(Component::Prefix(prefix)) = path.components().next()
        && matches!(prefix.kind(), Prefix::UNC(..) | Prefix::VerbatimUNC(..))
    {
        return Err(Error::other(
            "UNC network share paths are not supported as drive endpoints; use a local volume path such as \
D:\\rustfs\\data1, or http://host:9000/D:/rustfs/data1 for URL endpoints",
        ));
    }
    Ok(())
}

/// parse a file path into a URL.
fn url_parse_from_file_path(value: &str) -> Result<Url> {
    // Only check if the arg is an ip address and ask for scheme since its absent.
    // localhost, example.com, any FQDN cannot be disambiguated from a regular file path such as
    // /mnt/export1. So we go ahead and start the rustfs server in FS modes in these cases.
    let addr: Vec<&str> = value.splitn(2, '/').collect();
    if is_socket_addr(addr[0]) {
        return Err(Error::other("invalid URL endpoint format: missing scheme http or https"));
    }

    let file_path = match Path::new(value).absolutize() {
        Ok(path) => path,
        Err(err) => return Err(Error::other(format!("absolute path failed: {err}"))),
    };

    #[cfg(windows)]
    reject_windows_unc_path(&file_path)?;

    match Url::from_file_path(file_path) {
        Ok(url) => Ok(url),
        Err(_) => Err(Error::other("Convert a file path into an URL failed")),
    }
}

#[cfg(test)]
mod test {
    use super::*;

    fn expected_file_path(path: &str) -> String {
        Path::new(path).absolutize().unwrap().to_string_lossy().replace('\\', "/")
    }

    fn expected_file_url(path: &str) -> Url {
        url_parse_from_file_path(path).unwrap()
    }

    #[test]
    fn test_new_endpoint() {
        #[derive(Default)]
        struct TestCase<'a> {
            arg: &'a str,
            expected_endpoint: Option<Endpoint>,
            expected_type: Option<EndpointType>,
            expected_err: Option<Error>,
        }

        let u2 = Url::parse("https://example.org/path").unwrap();
        let u4 = Url::parse("http://192.168.253.200/path").unwrap();
        let u6 = Url::parse("http://server:/path").unwrap();
        let root_slash_foo = expected_file_url("/foo");

        let test_cases = [
            TestCase {
                arg: "/foo",
                expected_endpoint: Some(Endpoint {
                    url: root_slash_foo,
                    is_local: true,
                    pool_idx: -1,
                    set_idx: -1,
                    disk_idx: -1,
                }),
                expected_type: Some(EndpointType::Path),
                expected_err: None,
            },
            TestCase {
                arg: "https://example.org/path",
                expected_endpoint: Some(Endpoint {
                    url: u2,
                    is_local: false,
                    pool_idx: -1,
                    set_idx: -1,
                    disk_idx: -1,
                }),
                expected_type: Some(EndpointType::Url),
                expected_err: None,
            },
            TestCase {
                arg: "http://192.168.253.200/path",
                expected_endpoint: Some(Endpoint {
                    url: u4,
                    is_local: false,
                    pool_idx: -1,
                    set_idx: -1,
                    disk_idx: -1,
                }),
                expected_type: Some(EndpointType::Url),
                expected_err: None,
            },
            TestCase {
                arg: "",
                expected_endpoint: None,
                expected_type: None,
                expected_err: Some(Error::other("empty or root endpoint is not supported")),
            },
            TestCase {
                arg: "/",
                expected_endpoint: None,
                expected_type: None,
                expected_err: Some(Error::other("empty or root endpoint is not supported")),
            },
            TestCase {
                arg: "\\",
                expected_endpoint: None,
                expected_type: None,
                expected_err: Some(Error::other("empty or root endpoint is not supported")),
            },
            TestCase {
                arg: "c://foo",
                expected_endpoint: None,
                expected_type: None,
                expected_err: Some(Error::other("invalid URL endpoint format")),
            },
            TestCase {
                arg: "ftp://foo",
                expected_endpoint: None,
                expected_type: None,
                expected_err: Some(Error::other("invalid URL endpoint format")),
            },
            TestCase {
                arg: "http://server/path?location",
                expected_endpoint: None,
                expected_type: None,
                expected_err: Some(Error::other("invalid URL endpoint format")),
            },
            TestCase {
                arg: "http://:topsecret@server/path",
                expected_endpoint: None,
                expected_type: None,
                expected_err: Some(Error::other("invalid URL endpoint format")),
            },
            TestCase {
                arg: "http://:/path",
                expected_endpoint: None,
                expected_type: None,
                expected_err: Some(Error::other("invalid URL endpoint format: empty host name")),
            },
            TestCase {
                arg: "http://:8080/path",
                expected_endpoint: None,
                expected_type: None,
                expected_err: Some(Error::other("invalid URL endpoint format: empty host name")),
            },
            TestCase {
                arg: "http://server:/path",
                expected_endpoint: Some(Endpoint {
                    url: u6,
                    is_local: false,
                    pool_idx: -1,
                    set_idx: -1,
                    disk_idx: -1,
                }),
                expected_type: Some(EndpointType::Url),
                expected_err: None,
            },
            TestCase {
                arg: "http://127.0.0.1:0/path",
                expected_endpoint: None,
                expected_type: None,
                expected_err: Some(Error::other("invalid URL endpoint format: port number must be between 1 to 65535")),
            },
            TestCase {
                arg: "https://93.184.216.34:808080/path",
                expected_endpoint: None,
                expected_type: None,
                expected_err: Some(Error::other("invalid URL endpoint format: port number must be between 1 to 65535")),
            },
            TestCase {
                arg: "http://server:8080//",
                expected_endpoint: None,
                expected_type: None,
                expected_err: Some(Error::other("empty or root path is not supported in URL endpoint")),
            },
            TestCase {
                arg: "http://server:8080/",
                expected_endpoint: None,
                expected_type: None,
                expected_err: Some(Error::other("empty or root path is not supported in URL endpoint")),
            },
            TestCase {
                arg: "192.168.1.210:9000",
                expected_endpoint: None,
                expected_type: None,
                expected_err: Some(Error::other("invalid URL endpoint format: missing scheme http or https")),
            },
        ];

        for test_case in test_cases {
            let ret = Endpoint::try_from(test_case.arg);
            if test_case.expected_err.is_none() && ret.is_err() {
                panic!("{}: error: expected = <nil>, got = {:?}", test_case.arg, ret);
            }
            if test_case.expected_err.is_some() && ret.is_ok() {
                panic!("{}: error: expected = {:?}, got = <nil>", test_case.arg, test_case.expected_err);
            }
            match (test_case.expected_err, ret) {
                (None, Err(e)) => panic!("{}: error: expected = <nil>, got = {}", test_case.arg, e),
                (None, Ok(mut ep)) => {
                    let _ = ep.update_is_local(9000);
                    if test_case.expected_type != Some(ep.get_type()) {
                        panic!(
                            "{}: type: expected = {:?}, got = {:?}",
                            test_case.arg,
                            test_case.expected_type,
                            ep.get_type()
                        );
                    }

                    assert_eq!(test_case.expected_endpoint, Some(ep), "{}: endpoint", test_case.arg);
                }
                (Some(e), Ok(_)) => panic!("{}: error: expected = {}, got = <nil>", test_case.arg, e),
                (Some(e), Err(e2)) => {
                    assert_eq!(e.to_string(), e2.to_string(), "{}: error: expected = {}, got = {}", test_case.arg, e, e2)
                }
            }
        }
    }

    #[test]
    fn test_endpoint_display() {
        // Test file path display
        let file_endpoint = Endpoint::try_from("/tmp/data").unwrap();
        let display_str = format!("{file_endpoint}");
        assert_eq!(display_str, expected_file_path("/tmp/data"));

        // Test URL display
        let url_endpoint = Endpoint::try_from("http://example.com:9000/path").unwrap();
        let display_str = format!("{url_endpoint}");
        assert_eq!(display_str, "http://example.com:9000/path");
    }

    #[test]
    fn test_endpoint_type() {
        let file_endpoint = Endpoint::try_from("/tmp/data").unwrap();
        assert_eq!(file_endpoint.get_type(), EndpointType::Path);

        let url_endpoint = Endpoint::try_from("http://example.com:9000/path").unwrap();
        assert_eq!(url_endpoint.get_type(), EndpointType::Url);
    }

    #[test]
    fn test_endpoint_indexes() {
        let mut endpoint = Endpoint::try_from("/tmp/data").unwrap();

        // Test initial values
        assert_eq!(endpoint.pool_idx, -1);
        assert_eq!(endpoint.set_idx, -1);
        assert_eq!(endpoint.disk_idx, -1);

        // Test setting indexes
        endpoint.set_pool_index(2);
        endpoint.set_set_index(3);
        endpoint.set_disk_index(4);

        assert_eq!(endpoint.pool_idx, 2);
        assert_eq!(endpoint.set_idx, 3);
        assert_eq!(endpoint.disk_idx, 4);
    }

    #[test]
    fn test_endpoint_grid_host() {
        let endpoint = Endpoint::try_from("http://example.com:9000/path").unwrap();
        assert_eq!(endpoint.grid_host(), "http://example.com:9000");

        let endpoint_no_port = Endpoint::try_from("https://example.com/path").unwrap();
        assert_eq!(endpoint_no_port.grid_host(), "https://example.com");

        let file_endpoint = Endpoint::try_from("/tmp/data").unwrap();
        assert_eq!(file_endpoint.grid_host(), "");
    }

    #[test]
    fn test_endpoint_host_port() {
        let endpoint = Endpoint::try_from("http://example.com:9000/path").unwrap();
        assert_eq!(endpoint.host_port(), "example.com:9000");

        for endpoint in [
            Endpoint::try_from("http://example.com/path").unwrap(),
            Endpoint::try_from("http://example.com:80/path").unwrap(),
        ] {
            assert_eq!(endpoint.host_port(), "example.com");
        }
        for endpoint in [
            Endpoint::try_from("https://example.com/path").unwrap(),
            Endpoint::try_from("https://example.com:443/path").unwrap(),
        ] {
            assert_eq!(endpoint.host_port(), "example.com");
        }

        let file_endpoint = Endpoint::try_from("/tmp/data").unwrap();
        assert_eq!(file_endpoint.host_port(), "");
    }

    #[test]
    fn test_endpoint_get_file_path() {
        let file_endpoint = Endpoint::try_from("/tmp/data").unwrap();
        assert_eq!(file_endpoint.get_file_path(), expected_file_path("/tmp/data"));

        let url_endpoint = Endpoint::try_from("http://example.com:9000/path/to/data").unwrap();
        assert_eq!(url_endpoint.get_file_path(), "/path/to/data");
    }

    #[test]
    fn strip_windows_drive_url_path_requires_drive_separator() {
        assert_eq!(strip_windows_drive_url_path("/C:/data1"), Some("C:/data1"));
        assert_eq!(strip_windows_drive_url_path("/d:/rustfs/data1"), Some("d:/rustfs/data1"));
        assert_eq!(strip_windows_drive_url_path("/C:/"), Some("C:/"));
        assert_eq!(strip_windows_drive_url_path("/C:foo"), None);
        assert_eq!(strip_windows_drive_url_path("/C:"), None);
        assert_eq!(strip_windows_drive_url_path("/export1"), None);
        assert_eq!(strip_windows_drive_url_path("/1:/data"), None);
        assert_eq!(strip_windows_drive_url_path("C:/data1"), None);
    }

    #[cfg(not(windows))]
    #[test]
    fn url_endpoint_drive_shaped_path_stays_a_url_path_off_windows() {
        let endpoint = Endpoint::try_from("http://host:9000/C:/data1").unwrap();
        assert_eq!(endpoint.get_file_path(), "/C:/data1");
    }

    #[cfg(windows)]
    #[test]
    fn windows_url_endpoint_file_path_restores_drive_path() {
        for (arg, expected) in [
            ("http://host:9000/C:/data1", "C:/data1"),
            ("https://host:9000/d:/rustfs/data4", "d:/rustfs/data4"),
            ("http://host:9000/C:\\data1", "C:/data1"),
            ("http://host:9000/C:/rustfs/../data1", "C:/data1"),
            ("http://host:9000/C:/Program%20Files/rustfs", "C:/Program Files/rustfs"),
        ] {
            let endpoint = Endpoint::try_from(arg).unwrap_or_else(|err| panic!("{arg}: {err}"));
            assert_eq!(endpoint.get_type(), EndpointType::Url, "{arg}");
            assert_eq!(endpoint.get_file_path(), expected, "{arg}");
            assert!(Path::new(&endpoint.get_file_path()).is_absolute(), "{arg}");
        }
    }

    #[cfg(windows)]
    #[test]
    fn windows_url_endpoint_keeps_url_identity_after_drive_path_parse() {
        let endpoint = Endpoint::try_from("http://host:9000/C:/data1").unwrap();
        assert_eq!(endpoint.url.as_str(), "http://host:9000/C:/data1");
        assert_eq!(endpoint.to_string(), "http://host:9000/C:/data1");
        assert_eq!(endpoint.host_port(), "host:9000");
    }

    #[cfg(windows)]
    #[test]
    fn windows_url_endpoint_keeps_plain_url_paths() {
        for (arg, expected) in [("http://host:9000/export1", "/export1"), ("http://host:9000/C:foo", "/C:foo")] {
            let endpoint = Endpoint::try_from(arg).unwrap();
            assert_eq!(endpoint.get_type(), EndpointType::Url, "{arg}");
            assert_eq!(endpoint.get_file_path(), expected, "{arg}");
        }
    }

    #[cfg(windows)]
    #[test]
    fn windows_url_and_path_endpoints_share_drive_file_path() {
        let path_endpoint = Endpoint::try_from("C:\\rustfs\\data1").unwrap();
        let url_endpoint = Endpoint::try_from("http://host:9000/C:/rustfs/data1").unwrap();
        let verbatim_endpoint = Endpoint::try_from("\\\\?\\C:\\rustfs\\data1").unwrap();

        assert_eq!(path_endpoint.get_type(), EndpointType::Path);
        assert_eq!(path_endpoint.get_file_path(), "C:/rustfs/data1");
        assert_eq!(url_endpoint.get_file_path(), path_endpoint.get_file_path());
        assert_eq!(verbatim_endpoint.get_file_path(), path_endpoint.get_file_path());
    }

    #[cfg(windows)]
    #[test]
    fn windows_url_endpoint_resolves_existing_drive_directory() {
        let dir = tempfile::tempdir().unwrap();
        let drive_path = dir.path().to_string_lossy().replace('\\', "/");
        let endpoint = Endpoint::try_from(format!("http://127.0.0.1:9000/{drive_path}").as_str()).unwrap();

        let file_path = endpoint.get_file_path();
        assert_eq!(Path::new(&file_path), dir.path());
        rustfs_utils::canonicalize(&file_path)
            .unwrap_or_else(|err| panic!("URL endpoint path '{file_path}' must resolve to the temp directory: {err}"));
    }

    #[cfg(windows)]
    #[test]
    fn windows_drive_root_endpoints_are_accepted_in_both_forms() {
        let path_endpoint = Endpoint::try_from("D:\\").unwrap();
        assert_eq!(path_endpoint.get_file_path(), "D:/");

        let url_endpoint = Endpoint::try_from("http://host:9000/D:/").unwrap();
        assert_eq!(url_endpoint.get_type(), EndpointType::Url);
        assert_eq!(url_endpoint.get_file_path(), "D:/");
    }

    #[cfg(windows)]
    #[test]
    fn windows_unc_endpoints_are_rejected() {
        for arg in [
            "\\\\nas\\share\\d1",
            "//nas/share/d1",
            "\\\\?\\UNC\\nas\\share\\d1",
            "http://host:9000//nas/share/d1",
        ] {
            let err = Endpoint::try_from(arg).expect_err(arg);
            assert!(err.to_string().contains("UNC network share paths are not supported"), "{arg}: {err}");
        }
    }

    #[test]
    fn test_endpoint_clone_and_equality() {
        let endpoint1 = Endpoint::try_from("/tmp/data").unwrap();
        let endpoint2 = endpoint1.clone();

        assert_eq!(endpoint1, endpoint2);
        assert_eq!(endpoint1.url, endpoint2.url);
        assert_eq!(endpoint1.is_local, endpoint2.is_local);
        assert_eq!(endpoint1.pool_idx, endpoint2.pool_idx);
        assert_eq!(endpoint1.set_idx, endpoint2.set_idx);
        assert_eq!(endpoint1.disk_idx, endpoint2.disk_idx);
    }

    #[test]
    fn test_endpoint_with_special_paths() {
        // Test with complex paths
        let complex_path = "/var/lib/rustfs/data/bucket1";
        let endpoint = Endpoint::try_from(complex_path).unwrap();
        assert_eq!(endpoint.get_file_path(), expected_file_path(complex_path));
        assert!(endpoint.is_local);
        assert_eq!(endpoint.get_type(), EndpointType::Path);
    }

    #[test]
    fn test_endpoint_with_spaces_in_path() {
        let path_with_spaces = "/Users/test/Library/Application Support/rustfs/data";
        let endpoint = Endpoint::try_from(path_with_spaces).unwrap();
        assert_eq!(endpoint.get_file_path(), expected_file_path(path_with_spaces));
        assert!(endpoint.is_local);
        assert_eq!(endpoint.get_type(), EndpointType::Path);
    }

    #[test]
    fn test_endpoint_percent_encoding_roundtrip() {
        let path_with_spaces = "/Users/test/Library/Application Support/rustfs/data";
        let endpoint = Endpoint::try_from(path_with_spaces).unwrap();

        // Verify that the URL internally stores percent-encoded path
        assert!(
            endpoint.url.path().contains("%20"),
            "URL path should contain percent-encoded spaces: {}",
            endpoint.url.path()
        );

        // Verify that get_file_path() decodes the percent-encoded path correctly
        assert_eq!(
            endpoint.get_file_path(),
            expected_file_path("/Users/test/Library/Application Support/rustfs/data"),
            "get_file_path() should decode percent-encoded spaces"
        );
    }

    #[test]
    fn test_endpoint_with_various_special_characters() {
        // Test path with multiple special characters that get percent-encoded
        let path_with_special = "/tmp/test path/data[1]/file+name&more";
        let endpoint = Endpoint::try_from(path_with_special).unwrap();

        // get_file_path() should return the original path with decoded characters
        assert_eq!(endpoint.get_file_path(), expected_file_path(path_with_special));
    }

    #[test]
    fn test_endpoint_update_is_local() {
        let mut endpoint = Endpoint::try_from("http://localhost:9000/path").unwrap();
        let result = endpoint.update_is_local(9000);
        assert!(result.is_ok());

        let mut file_endpoint = Endpoint::try_from("/tmp/data").unwrap();
        let result = file_endpoint.update_is_local(9000);
        assert!(result.is_ok());
    }

    #[test]
    fn test_url_parse_from_file_path() {
        let result = url_parse_from_file_path("/tmp/test");
        assert!(result.is_ok());

        let url = result.unwrap();
        assert_eq!(url.scheme(), "file");
    }

    #[test]
    fn test_endpoint_hash() {
        use std::collections::HashSet;

        let endpoint1 = Endpoint::try_from("/tmp/data1").unwrap();
        let endpoint2 = Endpoint::try_from("/tmp/data2").unwrap();
        let endpoint3 = endpoint1.clone();

        let mut set = HashSet::new();
        set.insert(endpoint1);
        set.insert(endpoint2);
        set.insert(endpoint3); // Should not be added as it's equal to endpoint1

        assert_eq!(set.len(), 2);
    }
}
