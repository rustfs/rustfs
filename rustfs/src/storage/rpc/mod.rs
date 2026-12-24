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

#[cfg(feature = "internode-transport")]
pub mod external_transport;
pub mod http_service;
#[cfg(all(feature = "nixl", target_os = "linux"))]
pub mod nixl_read;
pub mod node_service;

pub use http_service::InternodeRpcService;
pub use node_service::{
    HealControlRpcService, NodeService, TierMutationControlRpcService, make_heal_control_server, make_server,
    make_tier_mutation_control_server,
};

use rmp_serde::Serializer;
use serde::Serialize;

/// Encode a value as map-keyed msgpack for internode RPC responses.
///
/// Uses `.with_struct_map()` so structs are serialized with named fields
/// (msgpack map) instead of positional arrays. This matches what the
/// client-side `Deserializer::new()` expects.
/// Returns whether `key` is a canonical relative storage path (no absolute or
/// empty components and no `.`/`..` traversal segments).
#[cfg(all(feature = "nixl", target_os = "linux"))]
pub(crate) fn is_canonical_shard_key(key: &str) -> bool {
    !key.is_empty()
        && !key.starts_with('/')
        && key
            .split('/')
            .all(|component| !component.is_empty() && component != "." && component != "..")
}

/// Opens a shard file for positional reads (the NIXL serve path) inside the
/// supplied volume directory, refusing symlinks and path escapes.
#[cfg(all(feature = "nixl", target_os = "linux"))]
pub(crate) fn open_shard_contained(path: &std::path::Path, volume_root: &std::path::Path) -> std::io::Result<std::fs::File> {
    use rustix::fs::{Mode, OFlags, ResolveFlags, open, openat2};
    use rustix::io::Errno;

    let relative = path
        .strip_prefix(volume_root)
        .map_err(|_| std::io::Error::new(std::io::ErrorKind::PermissionDenied, "shard path resolves outside its volume"))?;
    if relative.as_os_str().is_empty()
        || relative
            .components()
            .any(|component| !matches!(component, std::path::Component::Normal(_)))
    {
        return Err(std::io::Error::new(
            std::io::ErrorKind::PermissionDenied,
            "shard path is not relative to its volume",
        ));
    }

    let volume = std::fs::canonicalize(volume_root)?;
    let directory = open(
        &volume,
        OFlags::RDONLY | OFlags::DIRECTORY | OFlags::NOFOLLOW | OFlags::CLOEXEC,
        Mode::empty(),
    )?;
    match openat2(
        &directory,
        relative,
        OFlags::RDONLY | OFlags::CLOEXEC,
        Mode::empty(),
        ResolveFlags::BENEATH | ResolveFlags::NO_SYMLINKS,
    ) {
        Ok(fd) => Ok(fd.into()),
        Err(Errno::LOOP | Errno::XDEV) => Err(std::io::Error::new(
            std::io::ErrorKind::PermissionDenied,
            "shard path resolves outside its volume",
        )),
        Err(err) => Err(err.into()),
    }
}

pub(crate) fn encode_msgpack_map<T: Serialize>(value: &T) -> Result<Vec<u8>, rmp_serde::encode::Error> {
    let mut buf = Vec::new();
    value.serialize(&mut Serializer::new(&mut buf).with_struct_map())?;
    Ok(buf)
}

#[cfg(test)]
mod tests {
    #[cfg(all(target_os = "linux", feature = "nixl"))]
    #[test]
    fn shard_opens_stay_inside_their_volume() {
        let base = std::env::temp_dir().join(format!("rustfs-shard-open-{}", std::process::id()));
        let volume = base.join("disk").join("bucket");
        std::fs::create_dir_all(volume.join("obj")).expect("volume");
        std::fs::write(volume.join("obj").join("part.1"), b"shard").expect("shard");
        std::fs::create_dir_all(base.join("outside")).expect("outside");
        std::fs::write(base.join("outside").join("secret"), b"secret").expect("secret");
        std::os::unix::fs::symlink(base.join("outside"), volume.join("link")).expect("symlink");

        assert!(super::open_shard_contained(&volume.join("obj").join("part.1"), &volume).is_ok());
        let escaped = super::open_shard_contained(&volume.join("link").join("secret"), &volume);
        assert_eq!(escaped.expect_err("symlink escape").kind(), std::io::ErrorKind::PermissionDenied);
        let outside = super::open_shard_contained(&base.join("outside").join("secret"), &volume);
        assert_eq!(outside.expect_err("outside volume").kind(), std::io::ErrorKind::PermissionDenied);
        let _ = std::fs::remove_dir_all(&base);
    }

    #[cfg(all(target_os = "linux", feature = "nixl"))]
    #[test]
    fn shard_keys_reject_traversal_and_noncanonical_paths() {
        assert!(super::is_canonical_shard_key("obj/part.1"));
        for key in ["", "/obj/part.1", "obj//part.1", "obj/./part.1", "a/b/../../e", "obj/part.1/"] {
            assert!(!super::is_canonical_shard_key(key), "key must be rejected: {key:?}");
        }
    }

    use super::encode_msgpack_map;
    use rmp_serde::{Deserializer, Serializer};
    use rustfs_madmin::{BackendDisks, BackendInfo, Disk, ITEM_ONLINE, StorageInfo};
    use serde::{Deserialize, Serialize};
    use std::collections::HashMap;
    use std::io::Cursor;

    #[derive(Debug, PartialEq, Serialize, Deserialize)]
    struct Simple {
        name: String,
        count: u32,
    }

    #[derive(Debug, PartialEq, Serialize, Deserialize)]
    struct Nested {
        label: String,
        tags: HashMap<String, String>,
        #[serde(skip_serializing_if = "Option::is_none")]
        optional: Option<u64>,
    }

    #[test]
    fn encode_decode_round_trip() {
        let val = Simple {
            name: "rustfs".into(),
            count: 42,
        };
        let buf = encode_msgpack_map(&val).unwrap();
        let decoded: Simple = Deserialize::deserialize(&mut Deserializer::new(Cursor::new(&buf))).unwrap();
        assert_eq!(val, decoded);
    }

    #[test]
    fn encode_produces_map_not_array() {
        let val = Simple {
            name: "test".into(),
            count: 1,
        };
        let buf = encode_msgpack_map(&val).unwrap();
        // Map marker for 2 fields: fixmap with N=2 is 0x82
        assert_eq!(buf[0], 0x82, "expected msgpack fixmap marker, got array");
    }

    #[test]
    fn nested_struct_with_optional_and_hashmap() {
        let mut tags = HashMap::new();
        tags.insert("env".into(), "production".into());

        let val = Nested {
            label: "node1".into(),
            tags,
            optional: None,
        };
        let buf = encode_msgpack_map(&val).unwrap();
        let decoded: Nested = Deserialize::deserialize(&mut Deserializer::new(Cursor::new(&buf))).unwrap();
        assert_eq!(val, decoded);
    }

    #[test]
    fn storage_info_map_encoding_round_trip_matches_issue_2815_contract() {
        let mut online_disks = BackendDisks::new();
        online_disks.0.insert("node1".into(), 4);
        let mut offline_disks = BackendDisks::new();
        offline_disks.0.insert("node2".into(), 0);

        let value = StorageInfo {
            disks: vec![Disk {
                endpoint: "node1:9000".into(),
                state: ITEM_ONLINE.into(),
                local: true,
                pool_index: 0,
                set_index: 0,
                disk_index: 0,
                ..Default::default()
            }],
            backend: BackendInfo {
                online_disks,
                offline_disks,
                total_sets: vec![1],
                drives_per_set: vec![4],
                ..Default::default()
            },
            ..Default::default()
        };

        let buf = encode_msgpack_map(&value).unwrap();
        let marker = buf[0];
        assert!(
            (0x80..=0x8f).contains(&marker) || marker == 0xde || marker == 0xdf,
            "StorageInfo map-encoded payload must start with a map marker, got 0x{marker:02x}"
        );
        let decoded: StorageInfo = Deserialize::deserialize(&mut Deserializer::new(Cursor::new(&buf))).unwrap();

        assert_eq!(decoded.disks.len(), 1);
        assert_eq!(decoded.disks[0].endpoint, "node1:9000");
        assert_eq!(decoded.backend.online_disks.0.get("node1"), Some(&4));
        assert_eq!(decoded.backend.offline_disks.0.get("node2"), Some(&0));
    }

    #[test]
    fn storage_info_tuple_encoding_uses_array_marker_that_issue_2815_fixed() {
        let mut online_disks = BackendDisks::new();
        online_disks.0.insert("node1".into(), 4);

        let value = StorageInfo {
            backend: BackendInfo {
                online_disks,
                ..Default::default()
            },
            ..Default::default()
        };

        let mut buf = Vec::new();
        value.serialize(&mut Serializer::new(&mut buf)).unwrap();
        let marker = buf[0];
        assert!(
            (0x90..=0x9f).contains(&marker) || marker == 0xdc || marker == 0xdd,
            "legacy tuple-mode StorageInfo must start with an array marker, got 0x{marker:02x}"
        );
    }
}
