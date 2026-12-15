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

use super::ChaosResult;
use std::fs::{File, OpenOptions};
use std::io::ErrorKind;
use std::os::windows::fs::{MetadataExt, OpenOptionsExt};
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::time::{Duration, Instant};
use uuid::Uuid;

pub(super) struct RemovableDisk {
    directory: PathBuf,
    directory_pin: Option<File>,
    dir_created: bool,
    fixture_root: PathBuf,
    original_format: Option<Vec<u8>>,
}

fn strip_verbatim_prefix(path: &Path) -> Option<PathBuf> {
    let raw = path.to_str()?;
    if let Some(unc) = raw.strip_prefix(r"\\?\UNC\") {
        return Some(PathBuf::from(format!(r"\\{unc}")));
    }
    if let Some(dos) = raw.strip_prefix(r"\\?\") {
        let bytes = dos.as_bytes();
        if bytes.first().is_some_and(u8::is_ascii_alphabetic) && bytes.get(1) == Some(&b':') {
            return Some(PathBuf::from(dos));
        }
        return None;
    }
    Some(path.to_path_buf())
}

fn normalize_existing_dir(path: &Path) -> PathBuf {
    // Expand 8.3 short segments without passing `\\?\` to diskpart or Add-PartitionAccessPath.
    std::fs::canonicalize(path)
        .ok()
        .and_then(|canonical| strip_verbatim_prefix(&canonical))
        .unwrap_or_else(|| path.to_path_buf())
}

impl RemovableDisk {
    pub(super) fn create(fixture_root: &Path) -> ChaosResult<Self> {
        // Keep the VHD outside the server fixture: its Drop stops the server
        // before this guard detaches the image and removes its private files.
        let parent = fixture_root.parent().ok_or("fixture root needs a parent")?;
        let parent = normalize_existing_dir(parent);
        let directory = parent.join(format!("rustfs-removable-{}", Uuid::new_v4()));
        let mut disk = Self {
            directory,
            directory_pin: None,
            dir_created: false,
            fixture_root: fixture_root.to_owned(),
            original_format: None,
        };
        disk.run("secure")?;
        disk.dir_created = true;
        const FILE_FLAG_BACKUP_SEMANTICS: u32 = 0x0200_0000;
        const FILE_FLAG_OPEN_REPARSE_POINT: u32 = 0x0020_0000;
        const FILE_ATTRIBUTE_REPARSE_POINT: u32 = 0x400;
        let pin = OpenOptions::new()
            .read(true)
            .share_mode(3) // FILE_SHARE_READ | FILE_SHARE_WRITE, without delete sharing
            .custom_flags(FILE_FLAG_BACKUP_SEMANTICS | FILE_FLAG_OPEN_REPARSE_POINT)
            .open(&disk.directory)?;
        let metadata = pin.metadata()?;
        if !metadata.is_dir() || metadata.file_attributes() & FILE_ATTRIBUTE_REPARSE_POINT != 0 {
            return Err("private VHD directory must be an ordinary directory".into());
        }
        disk.run("verify-private")?;
        disk.directory_pin = Some(pin);
        disk.run("create")?;
        Ok(disk)
    }

    pub(super) fn endpoint(&self) -> PathBuf {
        self.directory.join("route").join("disk0")
    }

    fn run(&self, operation: &str) -> ChaosResult<()> {
        let mut child = Command::new("powershell.exe")
            .args([
                "-NoProfile",
                "-NonInteractive",
                "-Command",
                include_str!("windows_volume.ps1"),
            ])
            .env("RUSTFS_E2E_VHD_OP", operation)
            .env("RUSTFS_E2E_VHD_DIR", &self.directory)
            .env("RUSTFS_E2E_SPARE_PARENT", &self.fixture_root)
            .stdin(Stdio::null())
            .spawn()?;
        let timeout_secs = if operation == "create" { 120 } else { 90 };
        let deadline = Instant::now() + Duration::from_secs(timeout_secs);
        loop {
            if let Some(status) = child.try_wait()? {
                if status.success() {
                    return Ok(());
                }
                return Err(format!("private VHD {operation} at {} failed ({status})", self.directory.display()).into());
            }
            if Instant::now() >= deadline {
                let _ = Command::new("taskkill.exe")
                    .args(["/F", "/T", "/PID", &child.id().to_string()])
                    .stdin(Stdio::null())
                    .stdout(Stdio::null())
                    .stderr(Stdio::null())
                    .status();
                let _ = child.kill();
                let _ = child.wait();
                return Err(format!("private VHD {operation} at {} timed out", self.directory.display()).into());
            }
            std::thread::sleep(Duration::from_millis(50));
        }
    }

    pub(super) fn detach(&mut self) -> ChaosResult<()> {
        if self.original_format.is_some() {
            return Err("private disk already detached".into());
        }
        let format = std::fs::read(self.endpoint().join(".rustfs.sys/format.json"))?;
        self.run("detach")?;
        self.original_format = Some(format);
        Ok(())
    }

    pub(super) fn stage_recreated(&self) -> ChaosResult<()> {
        self.run("stage-recreated")
    }

    pub(super) fn attach(&mut self) -> ChaosResult<()> {
        let expected = self.original_format.as_ref().ok_or("private disk was not detached")?;
        self.run("attach")?;
        if std::fs::read(self.endpoint().join(".rustfs.sys/format.json"))? != *expected {
            return Err("reconnected disk does not have its original format".into());
        }
        self.original_format = None;
        Ok(())
    }

    pub(super) fn cleanup(&mut self) -> ChaosResult<()> {
        if self.directory_pin.is_none() {
            if !self.dir_created {
                return Ok(());
            }
            if let Err(err) = std::fs::remove_dir(&self.directory)
                && err.kind() != ErrorKind::NotFound
            {
                return Err(err.into());
            }
            self.dir_created = false;
            return Ok(());
        }
        self.run("cleanup")?;
        // Delete only the files and links that we create; never walk a mount
        // or the replacement tree, including after a partially completed setup.
        for name in ["route", "original-route", "spare-route", "used-spare-route", "mount"] {
            if let Err(err) = std::fs::remove_dir(self.directory.join(name))
                && err.kind() != ErrorKind::NotFound
            {
                return Err(err.into());
            }
        }
        if let Err(err) = std::fs::remove_file(self.directory.join("disk.vhdx"))
            && err.kind() != ErrorKind::NotFound
        {
            return Err(err.into());
        }
        drop(self.directory_pin.take());
        if let Err(err) = std::fs::remove_dir(&self.directory)
            && err.kind() != ErrorKind::NotFound
        {
            return Err(err.into());
        }
        self.dir_created = false;
        Ok(())
    }
}

impl Drop for RemovableDisk {
    fn drop(&mut self) {
        if let Err(err) = self.cleanup() {
            eprintln!("retaining private VHD fixture {} after cleanup failure: {err}", self.directory.display());
        }
    }
}

#[cfg(test)]
mod tests {
    use super::strip_verbatim_prefix;
    use std::path::{Path, PathBuf};

    #[test]
    fn strip_verbatim_prefix_handles_dos_unc_and_volume_paths() {
        assert_eq!(
            strip_verbatim_prefix(Path::new(r"\\?\C:\Users\runneradmin\AppData\Local\Temp")),
            Some(PathBuf::from(r"C:\Users\runneradmin\AppData\Local\Temp"))
        );
        assert_eq!(
            strip_verbatim_prefix(Path::new(r"\\?\UNC\server\share\temp")),
            Some(PathBuf::from(r"\\server\share\temp"))
        );
        assert_eq!(strip_verbatim_prefix(Path::new(r"\\?\Volume{1234}\temp")), None);
        assert_eq!(strip_verbatim_prefix(Path::new(r"C:\tmp")), Some(PathBuf::from(r"C:\tmp")));
    }
}
