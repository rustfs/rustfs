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

use rustix::fs::{Mode, OFlags, ResolveFlags, openat2};
use rustix::io::Errno;
use std::fs::File;
use std::io;

pub(super) fn open(mount: &File, volume: &str, key: &str) -> io::Result<File> {
    // Keep the admitted volume pinned even if its directory entry is replaced.
    let directory = open_beneath(mount, volume, OFlags::PATH | OFlags::DIRECTORY)?;
    open_beneath(&directory, key, OFlags::RDONLY)
}

fn open_beneath(parent: &File, path: &str, flags: OFlags) -> io::Result<File> {
    if path.split('/').any(|part| matches!(part, "" | "." | "..")) {
        return Err(io::Error::new(io::ErrorKind::InvalidInput, "noncanonical shard path"));
    }

    match openat2(
        parent,
        path,
        flags | OFlags::CLOEXEC,
        Mode::empty(),
        ResolveFlags::BENEATH | ResolveFlags::NO_SYMLINKS,
    ) {
        Ok(fd) => Ok(fd.into()),
        Err(Errno::LOOP | Errno::XDEV) => Err(io::Error::new(io::ErrorKind::PermissionDenied, "shard path escapes its root")),
        Err(err) => Err(err.into()),
    }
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
