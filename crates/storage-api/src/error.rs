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

//! Stable storage error contracts shared across storage consumers.

/// Result type alias for storage operations.
pub type StorageResult<T, E = StorageErrorCode> = core::result::Result<T, E>;

// Wire codes are independent of Rust discriminants. Keep the declaration order and the reserved gaps.
macro_rules! storage_error_codes {
    ($($(#[$attr:meta])* $variant:ident => $code:literal,)+) => {
        /// Error codes for storage operations.
        ///
        /// These codes provide a stable, cross-crate error classification
        /// that can be serialized and transmitted between nodes.
        #[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
        pub enum StorageErrorCode {
            $($(#[$attr])* $variant,)+
        }

        impl StorageErrorCode {
            pub const fn as_u32(self) -> u32 {
                match self {
                    $(Self::$variant => $code,)+
                }
            }

            pub const fn from_u32(code: u32) -> Option<Self> {
                match code {
                    $($code => Some(Self::$variant),)+
                    _ => None,
                }
            }
        }
    };
}

storage_error_codes! {
    Io => 0x01,
    FaultyDisk => 0x02,
    DiskFull => 0x03,
    VolumeNotFound => 0x04,
    VolumeExists => 0x05,
    FileNotFound => 0x06,
    FileVersionNotFound => 0x07,
    FileNameTooLong => 0x08,
    FileAccessDenied => 0x09,
    FileCorrupt => 0x0A,
    IsNotRegular => 0x0B,
    VolumeNotEmpty => 0x0C,
    VolumeAccessDenied => 0x0D,
    CorruptedFormat => 0x0E,
    CorruptedBackend => 0x0F,
    UnformattedDisk => 0x10,
    DiskNotFound => 0x11,
    DriveIsRoot => 0x12,
    FaultyRemoteDisk => 0x13,
    DiskAccessDenied => 0x14,
    Unexpected => 0x15,
    NotImplemented => 0x16,
    InvalidArgument => 0x17,
    MethodNotAllowed => 0x18,
    BucketNotFound => 0x19,
    BucketNotEmpty => 0x1A,
    BucketNameInvalid => 0x1B,
    ObjectNameInvalid => 0x1C,
    BucketExists => 0x1D,
    StorageFull => 0x1E,
    SlowDown => 0x1F,
    PrefixAccessDenied => 0x20,
    InvalidUploadIDKeyCombination => 0x21,
    MalformedUploadID => 0x22,
    ObjectNameTooLong => 0x23,
    ObjectNamePrefixAsSlash => 0x24,
    ObjectNotFound => 0x25,
    VersionNotFound => 0x26,
    InvalidUploadID => 0x27,
    InvalidVersionID => 0x28,
    DataMovementOverwriteErr => 0x29,
    ObjectExistsAsDirectory => 0x2A,
    DecommissionNotStarted => 0x2D,
    InvalidPart => 0x2E,
    DoneForNow => 0x2F,
    DecommissionAlreadyRunning => 0x30,
    ErasureReadQuorum => 0x31,
    ErasureWriteQuorum => 0x32,
    NotFirstDisk => 0x33,
    FirstDiskWait => 0x34,
    ConfigNotFound => 0x35,
    TooManyOpenFiles => 0x36,
    NoHealRequired => 0x37,
    Lock => 0x38,
    InsufficientReadQuorum => 0x39,
    InsufficientWriteQuorum => 0x3A,
    PreconditionFailed => 0x3B,
    EntityTooSmall => 0x3C,
    EntityTooLarge => 0x56,
    InvalidRangeSpec => 0x3D,
    NotModified => 0x3E,
    InvalidPartNumber => 0x3F,
    RebalanceAlreadyRunning => 0x40,
    OperationCanceled => 0x41,
    NamespaceLockQuorumUnavailable => 0x42,
    MaxVersionsExceeded => 0x43,
    InconsistentDisk => 0x44,
    UnsupportedDisk => 0x45,
    DiskNotDir => 0x46,
    DiskOngoingReq => 0x47,
    PathNotFound => 0x48,
    BitrotHashAlgoInvalid => 0x49,
    CrossDeviceLink => 0x4A,
    LessData => 0x4B,
    MoreData => 0x4C,
    OutdatedXLMeta => 0x4D,
    PartMissingOrCorrupt => 0x4E,
    ShortWrite => 0x4F,
    SourceStalled => 0x50,
    Timeout => 0x51,
    InvalidPath => 0x52,
    QuotaExceeded => 0x53,
    RemoteClientUnavailable => 0x54,
    RemoteNotInitialized => 0x55,
    ConditionalDeleteConflict => 0x57,
    GuardedDeleteUnsupported => 0x58,
    DeleteRecoveryLegacyAmbiguous => 0x59,
    DeleteRecoveryWorkLimit => 0x5A,
    /// Coordinator-local storage diagnostic. Peer disk replies encode it as legacy corruption.
    MetadataGenerationSplit => 0x5B,
}

#[cfg(test)]
mod tests {
    use super::*;

    const ERROR_CODES: &[(StorageErrorCode, u32)] = &[
        (StorageErrorCode::Io, 0x01),
        (StorageErrorCode::FaultyDisk, 0x02),
        (StorageErrorCode::DiskFull, 0x03),
        (StorageErrorCode::VolumeNotFound, 0x04),
        (StorageErrorCode::VolumeExists, 0x05),
        (StorageErrorCode::FileNotFound, 0x06),
        (StorageErrorCode::FileVersionNotFound, 0x07),
        (StorageErrorCode::FileNameTooLong, 0x08),
        (StorageErrorCode::FileAccessDenied, 0x09),
        (StorageErrorCode::FileCorrupt, 0x0A),
        (StorageErrorCode::IsNotRegular, 0x0B),
        (StorageErrorCode::VolumeNotEmpty, 0x0C),
        (StorageErrorCode::VolumeAccessDenied, 0x0D),
        (StorageErrorCode::CorruptedFormat, 0x0E),
        (StorageErrorCode::CorruptedBackend, 0x0F),
        (StorageErrorCode::UnformattedDisk, 0x10),
        (StorageErrorCode::DiskNotFound, 0x11),
        (StorageErrorCode::DriveIsRoot, 0x12),
        (StorageErrorCode::FaultyRemoteDisk, 0x13),
        (StorageErrorCode::DiskAccessDenied, 0x14),
        (StorageErrorCode::Unexpected, 0x15),
        (StorageErrorCode::NotImplemented, 0x16),
        (StorageErrorCode::InvalidArgument, 0x17),
        (StorageErrorCode::MethodNotAllowed, 0x18),
        (StorageErrorCode::BucketNotFound, 0x19),
        (StorageErrorCode::BucketNotEmpty, 0x1A),
        (StorageErrorCode::BucketNameInvalid, 0x1B),
        (StorageErrorCode::ObjectNameInvalid, 0x1C),
        (StorageErrorCode::BucketExists, 0x1D),
        (StorageErrorCode::StorageFull, 0x1E),
        (StorageErrorCode::SlowDown, 0x1F),
        (StorageErrorCode::PrefixAccessDenied, 0x20),
        (StorageErrorCode::InvalidUploadIDKeyCombination, 0x21),
        (StorageErrorCode::MalformedUploadID, 0x22),
        (StorageErrorCode::ObjectNameTooLong, 0x23),
        (StorageErrorCode::ObjectNamePrefixAsSlash, 0x24),
        (StorageErrorCode::ObjectNotFound, 0x25),
        (StorageErrorCode::VersionNotFound, 0x26),
        (StorageErrorCode::InvalidUploadID, 0x27),
        (StorageErrorCode::InvalidVersionID, 0x28),
        (StorageErrorCode::DataMovementOverwriteErr, 0x29),
        (StorageErrorCode::ObjectExistsAsDirectory, 0x2A),
        (StorageErrorCode::DecommissionNotStarted, 0x2D),
        (StorageErrorCode::InvalidPart, 0x2E),
        (StorageErrorCode::DoneForNow, 0x2F),
        (StorageErrorCode::DecommissionAlreadyRunning, 0x30),
        (StorageErrorCode::ErasureReadQuorum, 0x31),
        (StorageErrorCode::ErasureWriteQuorum, 0x32),
        (StorageErrorCode::NotFirstDisk, 0x33),
        (StorageErrorCode::FirstDiskWait, 0x34),
        (StorageErrorCode::ConfigNotFound, 0x35),
        (StorageErrorCode::TooManyOpenFiles, 0x36),
        (StorageErrorCode::NoHealRequired, 0x37),
        (StorageErrorCode::Lock, 0x38),
        (StorageErrorCode::InsufficientReadQuorum, 0x39),
        (StorageErrorCode::InsufficientWriteQuorum, 0x3A),
        (StorageErrorCode::PreconditionFailed, 0x3B),
        (StorageErrorCode::EntityTooSmall, 0x3C),
        (StorageErrorCode::EntityTooLarge, 0x56),
        (StorageErrorCode::InvalidRangeSpec, 0x3D),
        (StorageErrorCode::NotModified, 0x3E),
        (StorageErrorCode::InvalidPartNumber, 0x3F),
        (StorageErrorCode::RebalanceAlreadyRunning, 0x40),
        (StorageErrorCode::OperationCanceled, 0x41),
        (StorageErrorCode::NamespaceLockQuorumUnavailable, 0x42),
        (StorageErrorCode::QuotaExceeded, 0x53),
        (StorageErrorCode::RemoteClientUnavailable, 0x54),
        (StorageErrorCode::RemoteNotInitialized, 0x55),
    ];

    const DISK_PRESERVATION_ERROR_CODES: &[(StorageErrorCode, u32)] = &[
        (StorageErrorCode::MaxVersionsExceeded, 0x43),
        (StorageErrorCode::InconsistentDisk, 0x44),
        (StorageErrorCode::UnsupportedDisk, 0x45),
        (StorageErrorCode::DiskNotDir, 0x46),
        (StorageErrorCode::DiskOngoingReq, 0x47),
        (StorageErrorCode::PathNotFound, 0x48),
        (StorageErrorCode::BitrotHashAlgoInvalid, 0x49),
        (StorageErrorCode::CrossDeviceLink, 0x4A),
        (StorageErrorCode::LessData, 0x4B),
        (StorageErrorCode::MoreData, 0x4C),
        (StorageErrorCode::OutdatedXLMeta, 0x4D),
        (StorageErrorCode::PartMissingOrCorrupt, 0x4E),
        (StorageErrorCode::ShortWrite, 0x4F),
        (StorageErrorCode::SourceStalled, 0x50),
        (StorageErrorCode::Timeout, 0x51),
        (StorageErrorCode::InvalidPath, 0x52),
        (StorageErrorCode::ConditionalDeleteConflict, 0x57),
        (StorageErrorCode::GuardedDeleteUnsupported, 0x58),
        (StorageErrorCode::DeleteRecoveryLegacyAmbiguous, 0x59),
        (StorageErrorCode::DeleteRecoveryWorkLimit, 0x5A),
        (StorageErrorCode::MetadataGenerationSplit, 0x5B),
    ];

    #[test]
    fn storage_error_codes_roundtrip() {
        for (error_code, raw_code) in ERROR_CODES.iter().chain(DISK_PRESERVATION_ERROR_CODES) {
            assert_eq!(error_code.as_u32(), *raw_code);
            assert_eq!(StorageErrorCode::from_u32(*raw_code), Some(*error_code));
        }
    }

    #[test]
    fn storage_error_disk_preservation_codes_roundtrip() {
        for (error_code, raw_code) in DISK_PRESERVATION_ERROR_CODES {
            assert_eq!(error_code.as_u32(), *raw_code);
            assert_eq!(StorageErrorCode::from_u32(*raw_code), Some(*error_code));
        }
    }

    #[test]
    fn storage_error_code_rejects_unknown_values() {
        assert_eq!(StorageErrorCode::from_u32(0x00), None);
        assert_eq!(StorageErrorCode::from_u32(0x2B), None);
        assert_eq!(StorageErrorCode::from_u32(0x2C), None);
        assert_eq!(StorageErrorCode::from_u32(0xFF), None);
    }

    #[test]
    fn storage_result_defaults_to_error_code() {
        let success: StorageResult<u8> = Ok(7);
        let failure: StorageResult<u8> = Err(StorageErrorCode::DiskFull);

        assert_eq!(success, Ok(7));
        assert_eq!(failure, Err(StorageErrorCode::DiskFull));
    }
}
