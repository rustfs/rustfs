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

//! Linux descriptor-relative opens for internode NIXL shard reads.

use crate::disk::error::DiskError;
use rustix::fs::{Mode, OFlags, ResolveFlags, openat2};
use rustix::io::Errno;
use std::fs::File;
use std::io;
use std::path::Path;

pub(super) fn open(mount: &File, volume: &str, key: &str) -> io::Result<File> {
    // Keep the admitted volume pinned even if its directory entry is replaced.
    let directory = open_beneath(mount, volume, OFlags::PATH | OFlags::DIRECTORY)?;
    open_beneath(&directory, key, OFlags::RDONLY | OFlags::NONBLOCK)
}

pub(super) fn validate(volume: &str, key: &str) -> io::Result<()> {
    validate_path(volume)?;
    validate_path(key)
}

fn validate_path(path: &str) -> io::Result<()> {
    if path.as_bytes().contains(&0) || path.split('/').any(|part| matches!(part, "" | "." | "..")) {
        return Err(io::Error::new(io::ErrorKind::InvalidInput, "noncanonical shard path"));
    }
    Ok(())
}

fn open_beneath(parent: &File, path: &str, flags: OFlags) -> io::Result<File> {
    validate_path(path)?;
    match openat2(
        parent,
        path,
        flags | OFlags::CLOEXEC,
        Mode::empty(),
        ResolveFlags::BENEATH | ResolveFlags::NO_SYMLINKS,
    ) {
        Ok(fd) => ensure_regular_file(fd.into(), flags),
        Err(Errno::NOSYS) => open_beneath_legacy(parent, path, flags),
        Err(Errno::LOOP | Errno::XDEV) => Err(escape_error()),
        Err(err) => Err(err.into()),
    }
}

fn open_beneath_legacy(parent: &File, path: &str, flags: OFlags) -> io::Result<File> {
    let file = crate::disk::os::open_linux_relative_legacy(
        parent,
        Path::new(path),
        flags | OFlags::CLOEXEC | OFlags::NOFOLLOW,
        Mode::empty(),
    )
    .map_err(|error| match error.get_ref().and_then(|inner| inner.downcast_ref::<DiskError>()) {
        Some(DiskError::InvalidPath) => escape_error(),
        _ => error,
    })?;
    ensure_regular_file(file, flags)
}

fn ensure_regular_file(file: File, flags: OFlags) -> io::Result<File> {
    if !flags.contains(OFlags::DIRECTORY) && !file.metadata()?.is_file() {
        return Err(DiskError::FileCorrupt.into());
    }
    Ok(file)
}

fn escape_error() -> io::Error {
    io::Error::new(io::ErrorKind::PermissionDenied, "shard path escapes its root")
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::fs;
    use std::os::unix::fs::symlink;

    #[test]
    fn shard_opens_stay_inside_their_volume() {
        let root = tempfile::tempdir().expect("disk");
        let disk = File::open(root.path()).expect("mount");
        let volume = root.path().join("bucket");
        fs::create_dir_all(volume.join("obj")).expect("volume");
        fs::write(volume.join("obj/part.1"), b"shard").expect("shard");
        fs::create_dir(root.path().join("other")).expect("other volume");
        fs::write(root.path().join("other/part.1"), b"other").expect("other shard");
        symlink("../other", volume.join("link")).expect("symlink");
        assert_eq!(
            io::read_to_string(open(&disk, "bucket", "obj/part.1").expect("open")).expect("read"),
            "shard"
        );
        assert_eq!(
            open(&disk, "bucket", "link/part.1").expect_err("symlink").kind(),
            io::ErrorKind::PermissionDenied
        );
        assert_eq!(open(&disk, "bucket", "missing").expect_err("missing").kind(), io::ErrorKind::NotFound);
    }

    #[test]
    fn shard_leaf_symlinks_are_rejected_by_openat2_and_legacy_walks() {
        let root = tempfile::tempdir().expect("disk");
        let disk = File::open(root.path()).expect("mount");
        let volume = root.path().join("bucket");
        fs::create_dir(&volume).expect("volume");
        fs::create_dir(root.path().join("other")).expect("other volume");
        fs::write(root.path().join("other/part.1"), b"other").expect("other shard");
        symlink("../other/part.1", volume.join("part.1")).expect("leaf symlink");
        assert_eq!(
            open(&disk, "bucket", "part.1").expect_err("leaf symlink").kind(),
            io::ErrorKind::PermissionDenied
        );
        let volume_dir = open_beneath_legacy(&disk, "bucket", OFlags::PATH | OFlags::DIRECTORY).expect("legacy volume");
        assert_eq!(
            open_beneath_legacy(&volume_dir, "part.1", OFlags::RDONLY)
                .expect_err("legacy leaf symlink")
                .kind(),
            io::ErrorKind::PermissionDenied
        );
    }

    #[test]
    fn shard_open_rejects_fifo_and_directory_targets_on_openat2_and_legacy() {
        let root = tempfile::tempdir().expect("disk");
        let disk = File::open(root.path()).expect("mount");
        let volume = root.path().join("bucket");
        fs::create_dir(&volume).expect("volume");
        fs::create_dir(volume.join("directory-target")).expect("directory target");
        let fifo = volume.join("fifo-target");
        rustix::fs::mkfifoat(rustix::fs::CWD, &fifo, rustix::fs::Mode::RUSR | rustix::fs::Mode::WUSR).expect("fifo target");

        for target in ["fifo-target", "directory-target"] {
            let error = open(&disk, "bucket", target).expect_err("openat2 path rejects non-regular target");
            assert_file_corrupt(&error);
        }
        let directory = open_beneath_legacy(&disk, "bucket", OFlags::PATH | OFlags::DIRECTORY).expect("legacy volume");
        for target in ["fifo-target", "directory-target"] {
            let error = open_beneath_legacy(&directory, target, OFlags::RDONLY | OFlags::NONBLOCK)
                .expect_err("legacy path rejects non-regular target");
            assert_file_corrupt(&error);
        }
    }

    fn assert_file_corrupt(error: &io::Error) {
        assert!(
            matches!(
                error.get_ref().and_then(|inner| inner.downcast_ref::<DiskError>()),
                Some(DiskError::FileCorrupt)
            ),
            "unexpected error: {error:?}"
        );
    }

    #[test]
    fn legacy_walk_matches_openat2_containment_and_error_kinds() {
        let root = tempfile::tempdir().expect("disk");
        let disk = File::open(root.path()).expect("mount");
        let volume = root.path().join("bucket");
        fs::create_dir_all(volume.join("obj")).expect("volume");
        fs::write(volume.join("obj/part.1"), b"shard").expect("shard");
        fs::create_dir(root.path().join("other")).expect("other volume");
        fs::write(root.path().join("other/part.1"), b"other").expect("other shard");
        symlink("../other", volume.join("link")).expect("symlink");
        // Production opens the volume and then the key; exercise the same
        // nested legacy walk used after openat2 reports ENOSYS.
        let directory = open_beneath_legacy(&disk, "bucket", OFlags::PATH | OFlags::DIRECTORY).expect("legacy volume");
        assert_eq!(
            io::read_to_string(open_beneath_legacy(&directory, "obj/part.1", OFlags::RDONLY).expect("legacy shard"))
                .expect("read"),
            "shard"
        );
        assert_eq!(
            open_beneath_legacy(&directory, "link/part.1", OFlags::RDONLY)
                .expect_err("legacy escape")
                .kind(),
            io::ErrorKind::PermissionDenied
        );
        assert_eq!(
            open_beneath_legacy(&directory, "missing", OFlags::RDONLY)
                .expect_err("legacy missing")
                .kind(),
            io::ErrorKind::NotFound
        );
        assert_eq!(
            open_beneath_legacy(&disk, "bucket/link/part.1", OFlags::RDONLY)
                .expect_err("legacy mount escape")
                .kind(),
            io::ErrorKind::PermissionDenied
        );
    }

    #[test]
    fn shard_validation_rejects_noncanonical_paths_before_open() {
        for path in [
            "",
            "/obj/part.1",
            "obj//part.1",
            "obj/./part.1",
            "a/b/../../e",
            "obj/part.1/",
            "obj/part.1\0",
        ] {
            assert_eq!(validate("bucket", path).expect_err("key").kind(), io::ErrorKind::InvalidInput);
            assert_eq!(validate(path, "part.1").expect_err("volume").kind(), io::ErrorKind::InvalidInput);
        }
        validate("bucket", "obj/part.1").expect("canonical path");
    }

    #[test]
    fn shard_open_pins_the_volume_across_replacement() {
        let root = tempfile::tempdir().expect("disk");
        let disk = File::open(root.path()).expect("mount");
        let volume = root.path().join("bucket");
        fs::create_dir(&volume).expect("volume");
        fs::write(volume.join("part.1"), b"original").expect("shard");
        let directory = open_beneath(&disk, "bucket", OFlags::PATH | OFlags::DIRECTORY).expect("pin volume");
        fs::rename(&volume, root.path().join("retired")).expect("retire");
        fs::create_dir(&volume).expect("replace volume");
        fs::write(volume.join("part.1"), b"replacement").expect("new shard");
        let file = open_beneath(&directory, "part.1", OFlags::RDONLY).expect("read pinned volume");
        assert_eq!(io::read_to_string(file).expect("read"), "original");

        fs::rename(&volume, root.path().join("other")).expect("move replacement");
        symlink("other", &volume).expect("replace volume with symlink");
        assert_eq!(
            open(&disk, "bucket", "part.1").expect_err("volume link").kind(),
            io::ErrorKind::PermissionDenied
        );
    }

    #[tokio::test]
    async fn shard_read_pins_the_mount_lease_across_root_replacement() {
        use crate::disk::endpoint::Endpoint;
        use crate::disk::local::LocalDisk;

        let root = tempfile::tempdir().expect("disk");
        let root_path = root.path().to_path_buf();
        let endpoint = Endpoint::try_from(root_path.to_str().expect("UTF-8 disk path")).expect("endpoint");
        let disk = LocalDisk::new(&endpoint, false).await.expect("local disk");
        let volume = root_path.join("bucket");
        fs::create_dir(&volume).expect("volume");
        fs::write(volume.join("part.1"), b"original").expect("shard");
        assert_eq!(
            disk.validate_shard_for_read("bucket", "../part.1")
                .expect_err("traversal")
                .kind(),
            io::ErrorKind::InvalidInput
        );

        let retired = tempfile::tempdir().expect("retired root");
        fs::rename(&root_path, retired.path().join("root")).expect("retire root");
        fs::create_dir(&root_path).expect("replace root");
        fs::create_dir(root_path.join("bucket")).expect("replacement volume");
        fs::write(root_path.join("bucket/part.1"), b"replacement").expect("replacement shard");

        let file = disk.open_shard_for_read("bucket", "part.1").expect("read pinned root");
        assert_eq!(io::read_to_string(file).expect("read"), "original");
    }

    #[test]
    fn shard_keys_reject_traversal_and_noncanonical_paths() {
        let root = tempfile::tempdir().expect("disk");
        let disk = File::open(root.path()).expect("mount");
        fs::create_dir(root.path().join("bucket")).expect("bucket");
        for path in ["", "/obj/part.1", "obj//part.1", "obj/./part.1", "a/b/../../e", "obj/part.1/"] {
            assert_eq!(open(&disk, "bucket", path).expect_err("key").kind(), io::ErrorKind::InvalidInput);
            assert_eq!(open(&disk, path, "part.1").expect_err("volume").kind(), io::ErrorKind::InvalidInput);
        }
    }
}
