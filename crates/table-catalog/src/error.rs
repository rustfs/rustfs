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

use std::fmt;

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum CatalogIdentifierError {
    Empty,
    TooLong { max: usize },
    NamespaceTooLong { max: usize },
    InvalidCharacter,
    InvalidBoundary,
    Ambiguous,
}

impl fmt::Display for CatalogIdentifierError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Empty => f.write_str("catalog identifier segment is empty"),
            Self::TooLong { max } => write!(f, "catalog identifier segment exceeds {max} characters"),
            Self::NamespaceTooLong { max } => write!(f, "catalog namespace exceeds {max} characters"),
            Self::InvalidCharacter => f.write_str("catalog identifier segment contains invalid characters"),
            Self::InvalidBoundary => {
                f.write_str("catalog identifier segment must start and end with a lowercase letter or digit")
            }
            Self::Ambiguous => f.write_str("catalog identifier segment is ambiguous"),
        }
    }
}

impl std::error::Error for CatalogIdentifierError {}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum TableObjectMutationError {
    ReservedCatalogObject,
}

impl fmt::Display for TableObjectMutationError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::ReservedCatalogObject => f.write_str("object key is reserved for the table catalog"),
        }
    }
}

impl std::error::Error for TableObjectMutationError {}
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CatalogIoErrorKind {
    Denied,
    Conflict,
    Unavailable,
    Internal,
}

#[derive(Debug)]
pub enum TableCatalogStoreError {
    NotFound(String),
    NamespaceNotFound(String),
    TableNotFound(String),
    AlreadyExists(String),
    Conflict(String),
    Invalid(String),
    Unsupported(String),
    Unavailable(String),
    LockUnavailable {
        message: String,
        source: Box<rustfs_lock::LockError>,
    },
    Internal(String),
    Io {
        classification: CatalogIoErrorKind,
        context: &'static str,
        source: Box<dyn std::error::Error + Send + Sync>,
    },
}

impl fmt::Display for TableCatalogStoreError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::NotFound(message) => write!(f, "table catalog entry not found: {message}"),
            Self::NamespaceNotFound(message) => write!(f, "table catalog namespace not found: {message}"),
            Self::TableNotFound(message) => write!(f, "table catalog table not found: {message}"),
            Self::AlreadyExists(message) => write!(f, "table catalog entry already exists: {message}"),
            Self::Conflict(message) => write!(f, "table catalog conflict: {message}"),
            Self::Invalid(message) => write!(f, "invalid table catalog entry: {message}"),
            Self::Unsupported(message) => write!(f, "unsupported table catalog operation: {message}"),
            Self::Unavailable(message) | Self::LockUnavailable { message, .. } => {
                write!(f, "table catalog temporarily unavailable: {message}")
            }
            Self::Internal(message) => write!(f, "table catalog store error: {message}"),
            Self::Io {
                classification, context, ..
            } => write!(f, "catalog I/O {classification:?}: {context}"),
        }
    }
}

pub fn conflict(message: impl Into<String>) -> TableCatalogStoreError {
    TableCatalogStoreError::Conflict(message.into())
}

impl TableCatalogStoreError {
    const VERSION_TOKEN_CONFLICT: &'static str = "current table version token does not match expected token";

    pub(crate) fn version_token_conflict() -> Self {
        Self::Conflict(Self::VERSION_TOKEN_CONFLICT.into())
    }

    /// Whether the catalog rejected publication because the expected version token changed.
    pub fn is_version_token_conflict(&self) -> bool {
        matches!(self, Self::Conflict(reason) if reason == Self::VERSION_TOKEN_CONFLICT)
    }

    pub fn is_unavailable(&self) -> bool {
        matches!(
            self,
            Self::Unavailable(_)
                | Self::LockUnavailable { .. }
                | Self::Io {
                    classification: CatalogIoErrorKind::Unavailable,
                    ..
                }
        )
    }
}

impl std::error::Error for TableCatalogStoreError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::LockUnavailable { source, .. } => Some(source.as_ref()),
            Self::Io { source, .. } => Some(source.as_ref()),
            _ => None,
        }
    }
}

pub type TableCatalogStoreResult<T> = Result<T, TableCatalogStoreError>;

pub(crate) fn invalid(message: impl Into<String>) -> TableCatalogStoreError {
    TableCatalogStoreError::Invalid(message.into())
}

pub(crate) fn ensure(condition: bool, message: &str) -> TableCatalogStoreResult<()> {
    if condition { Ok(()) } else { Err(invalid(message)) }
}

#[test]
fn version_token_conflict_requires_the_exact_catalog_rejection() {
    use TableCatalogStoreError as Error;

    assert!(Error::version_token_conflict().is_version_token_conflict());
    assert!(
        !Error::Conflict("current table metadata location does not match expected location".into()).is_version_token_conflict()
    );
    assert!(!Error::Unavailable(Error::VERSION_TOKEN_CONFLICT.into()).is_version_token_conflict());
}
