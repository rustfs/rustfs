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

//! Protected input files for performance diagnostics.

use std::fs;
use std::io::{self, Read};
use std::path::Path;
use zeroize::Zeroizing;

pub(super) enum Error {
    Invalid,
    Io(io::Error),
}

pub(super) fn open(path: &Path) -> Result<fs::File, Error> {
    let metadata = fs::symlink_metadata(path).map_err(Error::Io)?;
    if metadata.file_type().is_symlink() || !metadata.is_file() {
        return Err(Error::Invalid);
    }
    #[cfg(unix)]
    {
        use std::os::unix::fs::{MetadataExt as _, OpenOptionsExt as _, PermissionsExt as _};
        if metadata.uid() != rustix::process::geteuid().as_raw() || metadata.permissions().mode() & 0o077 != 0 {
            return Err(Error::Invalid);
        }
        let mut options = fs::OpenOptions::new();
        options.read(true).custom_flags(libc::O_CLOEXEC | libc::O_NOFOLLOW);
        let file = options.open(path).map_err(Error::Io)?;
        let opened = file.metadata().map_err(Error::Io)?;
        if opened.dev() != metadata.dev() || opened.ino() != metadata.ino() {
            return Err(Error::Invalid);
        }
        Ok(file)
    }
    #[cfg(not(unix))]
    {
        fs::File::open(path).map_err(Error::Io)
    }
}

// Client and object limits include line endings. Site replication trims them before its length check.
pub(super) fn read_transfer(path: &Path) -> Result<Zeroizing<String>, Error> {
    let mut file = open(path)?;
    let mut bytes = Vec::with_capacity(256);
    (&mut file).take(4_097).read_to_end(&mut bytes).map_err(Error::Io)?;
    if bytes.is_empty() || bytes.len() > 4_096 || bytes.contains(&0) {
        return Err(Error::Invalid);
    }
    while matches!(bytes.last(), Some(b'\n' | b'\r')) {
        bytes.pop();
    }
    let value = String::from_utf8(bytes).map_err(|_| Error::Invalid)?;
    if value.is_empty() || value.len() > 4_096 || value.trim() != value {
        return Err(Error::Invalid);
    }
    Ok(Zeroizing::new(value))
}
