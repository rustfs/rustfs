// Copyright 2026 RustFS Team
// SPDX-License-Identifier: Apache-2.0

//! Persisted binary format (`RFSVINV1`) for per-field, per-fragment immutable
//! full-text inverted index artifacts.

use bytes::{Bytes, BytesMut};
use lance_table::format::{DeletionFile, DeletionFileType};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use uuid::Uuid;

use crate::lance::LanceManifestError;

/// Eight-byte file magic identifying a v1 persisted full-text inverted index artifact.
pub const INVERTED_ARTIFACT_MAGIC: [u8; 8] = *b"RFSVINV1";

/// Format version of the persisted binary inverted index artifact.
pub const INVERTED_ARTIFACT_FORMAT_VERSION: u16 = 1;

/// Maximum encoded size of a single fragment inverted index artifact.
pub const MAX_INVERTED_ARTIFACT_BYTES: usize = 64 * 1024 * 1024;

/// Maximum UTF-8 byte length of a single normalized term in an inverted index dictionary.
///
/// `lance::text::analyzer` applies `RemoveLongFilter::limit(256)` (`<= 255` UTF-8 bytes) before
/// `LowerCaser` and language stemmers, and Unicode case folding can expand UTF-8 byte length up to
/// 3x per character (for example `'İ'` 2 -> 3 bytes or `'ΐ'` 2 -> 6 bytes). `1024` bytes covers
/// worst-case post-analyzer expansion while keeping dictionary entries tightly bounded within `u16`.
pub const MAX_TERM_BYTES: usize = 1024;
const FOOTER_SHA256_BYTES: usize = 32;

/// Lance deletion file representation covered by an inverted index artifact.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum DeletionFileKind {
    ArrowArray,
    Bitmap,
}

impl DeletionFileKind {
    const fn to_tag(self) -> u8 {
        match self {
            Self::ArrowArray => 0,
            Self::Bitmap => 1,
        }
    }

    const fn from_tag(tag: u8) -> Result<Self, LanceManifestError> {
        match tag {
            0 => Ok(Self::ArrowArray),
            1 => Ok(Self::Bitmap),
            _ => Err(LanceManifestError::CorruptManifest {
                reason: "inverted artifact deletion file type tag is invalid",
            }),
        }
    }

    const fn from_lance(file_type: &DeletionFileType) -> Self {
        match file_type {
            DeletionFileType::Array => Self::ArrowArray,
            DeletionFileType::Bitmap => Self::Bitmap,
        }
    }
}

/// Exact deletion-vector identity bound to a fragment's inverted index artifact.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub struct FragmentDeletionState {
    pub file_kind: DeletionFileKind,
    pub read_version: u64,
    pub id: u64,
    pub num_deleted_rows: u32,
}

impl FragmentDeletionState {
    /// Extract the validated deletion-vector state from a Lance fragment's deletion metadata.
    ///
    /// # Errors
    /// Returns [`LanceManifestError`] if the deletion file uses unsupported inline/custom paths
    /// or its deleted count exceeds `physical_rows`.
    pub fn from_lance(deletion: Option<&DeletionFile>, physical_rows: u32) -> Result<Option<Self>, LanceManifestError> {
        let Some(deletion) = deletion else {
            return Ok(None);
        };
        if deletion.is_inline() || deletion.path.is_some() || deletion.base_id.is_some() || deletion.read_version == 0 {
            return Err(LanceManifestError::UnsupportedFormat {
                reason: "inverted index requires standard external Lance deletion files",
            });
        }
        let num_deleted_rows = match deletion.num_deleted_rows {
            Some(count) => u32::try_from(count).map_err(|_| LanceManifestError::CorruptManifest {
                reason: "fragment deleted row count exceeds u32",
            })?,
            None => 0,
        };
        if num_deleted_rows > physical_rows {
            return Err(LanceManifestError::CorruptManifest {
                reason: "fragment deleted row count exceeds physical rows",
            });
        }
        Ok(Some(Self {
            file_kind: DeletionFileKind::from_lance(&deletion.file_type),
            read_version: deletion.read_version,
            id: deletion.id,
            num_deleted_rows,
        }))
    }
}

/// One posting entry mapping a fragment-local row offset to its exact term frequency.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct InvertedPosting {
    pub row_offset: u32,
    pub tf: u32,
}

/// One dictionary term with its fragment document frequency and sorted postings list.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct InvertedTermEntry {
    pub term: String,
    pub doc_freq: u32,
    pub postings: Vec<InvertedPosting>,
}

/// Fragment-local row offset and total analyzed token count for a live document carrying the field.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RowFieldLength {
    pub row_offset: u32,
    pub field_len: u32,
}

/// Fragment-level BM25 corpus statistics for one configured full-text field.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct FragmentBm25Stats {
    pub physical_rows: u32,
    pub live_rows: u32,
    pub num_docs: u32,
    pub total_tokens: u64,
    pub term_count: u32,
}

/// Resource, field configuration version, and fragment coverage header persisted in each artifact.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FragmentInvertedHeader {
    pub bucket_incarnation: Uuid,
    pub table_id: String,
    pub field_name: String,
    pub language: Option<String>,
    pub field_config_version: u64,
    pub fragment_id: u64,
    pub physical_rows: u32,
    pub deletion: Option<FragmentDeletionState>,
}

/// Decoded per-field, per-fragment immutable inverted index artifact.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FragmentInvertedIndex {
    pub header: FragmentInvertedHeader,
    pub live_rows: u32,
    pub total_tokens: u64,
    pub doc_lengths: Vec<RowFieldLength>,
    pub terms: Vec<InvertedTermEntry>,
}

impl FragmentInvertedIndex {
    /// Return the fragment-level BM25 statistics summarized by this artifact.
    pub fn stats(&self) -> FragmentBm25Stats {
        FragmentBm25Stats {
            physical_rows: self.header.physical_rows,
            live_rows: self.live_rows,
            num_docs: u32::try_from(self.doc_lengths.len()).unwrap_or(u32::MAX),
            total_tokens: self.total_tokens,
            term_count: u32::try_from(self.terms.len()).unwrap_or(u32::MAX),
        }
    }

    /// Binary-search the sorted dictionary for `term`.
    pub fn lookup_term(&self, term: &str) -> Option<&InvertedTermEntry> {
        let index = self
            .terms
            .binary_search_by(|entry| entry.term.as_bytes().cmp(term.as_bytes()))
            .ok()?;
        self.terms.get(index)
    }

    /// Binary-search the sorted per-row length table for `row_offset`.
    pub fn field_length(&self, row_offset: u32) -> Option<u32> {
        let index = self
            .doc_lengths
            .binary_search_by_key(&row_offset, |entry| entry.row_offset)
            .ok()?;
        self.doc_lengths.get(index).map(|entry| entry.field_len)
    }

    /// Compute the Lance dataset `_rowid` (`(fragment_id << 32) | row_offset`) for `row_offset`.
    pub const fn row_id(&self, row_offset: u32) -> u64 {
        (self.header.fragment_id << 32) | (row_offset as u64)
    }

    /// Validate all identity, sorting, bounds, and BM25 token-accounting invariants.
    ///
    /// # Errors
    /// Returns [`LanceManifestError`] if any header field, row offset, term ordering, posting
    /// frequency, or aggregate token count violates the persisted format contract.
    pub fn validate(&self) -> Result<(), LanceManifestError> {
        let corrupt = |reason| LanceManifestError::CorruptManifest { reason };
        if self.header.bucket_incarnation.is_nil()
            || self.header.table_id.is_empty()
            || self.header.table_id.len() > usize::from(u16::MAX)
            || self.header.field_config_version == 0
            || self.header.fragment_id > u64::from(u32::MAX)
            || self.header.physical_rows == 0
        {
            return Err(corrupt("inverted artifact header identity or fragment range is invalid"));
        }
        let field_chars = self.header.field_name.chars().count();
        if !(1..=63).contains(&field_chars) || self.header.field_name.len() > usize::from(u16::MAX) {
            return Err(LanceManifestError::SchemaMismatch {
                reason: "inverted artifact field name length is invalid",
            });
        }
        if let Some(lang) = self.header.language.as_deref()
            && !matches!(lang, "en" | "fr" | "es" | "pt" | "it" | "de" | "nl" | "zh" | "ja" | "ko")
        {
            return Err(LanceManifestError::SchemaMismatch {
                reason: "inverted artifact analyzer language is unsupported",
            });
        }
        let max_live_rows = if let Some(deletion) = &self.header.deletion {
            if deletion.read_version == 0 || deletion.num_deleted_rows > self.header.physical_rows {
                return Err(corrupt("inverted artifact deletion state is invalid"));
            }
            self.header.physical_rows - deletion.num_deleted_rows
        } else {
            self.header.physical_rows
        };
        if self.live_rows > max_live_rows {
            return Err(corrupt("inverted artifact live row count exceeds fragment capacity"));
        }
        let num_docs = u32::try_from(self.doc_lengths.len()).map_err(|_| corrupt("inverted artifact doc count overflow"))?;
        if num_docs > self.live_rows {
            return Err(corrupt("inverted artifact field doc count exceeds live rows"));
        }
        let _ = u32::try_from(self.terms.len()).map_err(|_| corrupt("inverted artifact term count overflow"))?;
        if num_docs == 0 && (self.total_tokens != 0 || !self.terms.is_empty()) {
            return Err(corrupt("empty inverted artifact carries non-zero tokens or terms"));
        }

        let mut prev_doc_offset: Option<u32> = None;
        let mut expected_total_tokens = 0_u64;
        for entry in &self.doc_lengths {
            if entry.row_offset >= self.header.physical_rows
                || entry.field_len == 0
                || prev_doc_offset.is_some_and(|prev| entry.row_offset <= prev)
            {
                return Err(corrupt("inverted artifact doc length table is unsorted or out of bounds"));
            }
            prev_doc_offset = Some(entry.row_offset);
            expected_total_tokens = expected_total_tokens
                .checked_add(u64::from(entry.field_len))
                .ok_or_else(|| corrupt("inverted artifact total token count overflowed"))?;
        }
        if expected_total_tokens != self.total_tokens {
            return Err(corrupt("inverted artifact total_tokens differs from doc_lengths sum"));
        }

        let mut observed_doc_tokens = vec![0_u32; self.doc_lengths.len()];
        let mut prev_term: Option<&[u8]> = None;
        for term_entry in &self.terms {
            let term_bytes = term_entry.term.as_bytes();
            if term_bytes.is_empty() || term_bytes.len() > MAX_TERM_BYTES || prev_term.is_some_and(|prev| term_bytes <= prev) {
                return Err(corrupt("inverted artifact term dictionary is empty, oversized, or unsorted"));
            }
            prev_term = Some(term_bytes);
            if term_entry.doc_freq == 0
                || term_entry.doc_freq > num_docs
                || usize::try_from(term_entry.doc_freq).ok() != Some(term_entry.postings.len())
            {
                return Err(corrupt("inverted artifact doc_freq differs from postings length"));
            }
            let mut prev_posting_offset: Option<u32> = None;
            for posting in &term_entry.postings {
                if posting.tf == 0
                    || posting.row_offset >= self.header.physical_rows
                    || prev_posting_offset.is_some_and(|prev| posting.row_offset <= prev)
                {
                    return Err(corrupt("inverted artifact postings are unsorted or contain zero tf"));
                }
                prev_posting_offset = Some(posting.row_offset);
                let doc_idx = self
                    .doc_lengths
                    .binary_search_by_key(&posting.row_offset, |doc| doc.row_offset)
                    .map_err(|_| corrupt("inverted artifact posting references a missing or deleted row"))?;
                observed_doc_tokens[doc_idx] = observed_doc_tokens[doc_idx]
                    .checked_add(posting.tf)
                    .ok_or_else(|| corrupt("inverted artifact per-row token sum overflowed"))?;
            }
        }
        for (doc, observed) in self.doc_lengths.iter().zip(observed_doc_tokens) {
            if doc.field_len != observed {
                return Err(corrupt("inverted artifact per-row field_len differs from postings tf sum"));
            }
        }
        Ok(())
    }

    /// Encode this validated inverted index into immutable bytes and return `(bytes, file_sha256)`.
    ///
    /// # Errors
    /// Returns [`LanceManifestError`] if validation fails or the encoded artifact exceeds
    /// [`MAX_INVERTED_ARTIFACT_BYTES`].
    pub fn encode(&self) -> Result<(Bytes, [u8; 32]), LanceManifestError> {
        let (bytes, digest, ()) = self.encode_with_reservation(|_| Ok(()))?;
        Ok((bytes, digest))
    }

    /// Count the wire bytes before allocating either the output or the validation scratch space.
    fn encoded_len(&self, limit: usize) -> Result<usize, LanceManifestError> {
        const PREFIX: usize = 8 + 2 + 2 + 16; // magic, version, flags, bucket incarnation
        const FRAGMENT: usize = 8 + 8 + 4; // configuration version, fragment ID, physical rows
        const STATS: usize = 4 + 4 + 8 + 4; // live rows, documents, total tokens, terms
        let names = 2 + self.header.table_id.len() + 2 + self.header.field_name.len();
        let language = 1 + self.header.language.as_ref().map_or(0, |lang| 2 + lang.len());
        let deletion = 1 + self.header.deletion.as_ref().map_or(0, |_| 1 + 8 + 8 + 4);
        let header = PREFIX + names + language + FRAGMENT + deletion + STATS;
        let mut size = (header + FOOTER_SHA256_BYTES).saturating_add(self.doc_lengths.len().saturating_mul(8));
        for term in &self.terms {
            size = size
                .saturating_add(2 + term.term.len() + 4)
                .saturating_add(term.postings.len().saturating_mul(8));
        }
        if size > limit {
            return Err(LanceManifestError::ReadLimitExceeded {
                length: size as u64,
                limit: limit as u64,
            });
        }
        Ok(size)
    }

    pub(super) fn encode_with_reservation<R>(
        &self,
        reserve: impl FnOnce(usize) -> Result<R, LanceManifestError>,
    ) -> Result<(Bytes, [u8; 32], R), LanceManifestError> {
        let size = self.encoded_len(MAX_INVERTED_ARTIFACT_BYTES)?;
        let reservation = reserve(size)?;
        self.validate()?;
        let mut buf = BytesMut::with_capacity(size);
        buf.extend_from_slice(&INVERTED_ARTIFACT_MAGIC);
        buf.extend_from_slice(&INVERTED_ARTIFACT_FORMAT_VERSION.to_le_bytes());
        buf.extend_from_slice(&0_u16.to_le_bytes());
        buf.extend_from_slice(self.header.bucket_incarnation.as_bytes());
        write_str_u16(&mut buf, &self.header.table_id)?;
        write_str_u16(&mut buf, &self.header.field_name)?;
        match &self.header.language {
            None => buf.extend_from_slice(&[0_u8]),
            Some(lang) => {
                buf.extend_from_slice(&[1_u8]);
                write_str_u16(&mut buf, lang)?;
            }
        }
        buf.extend_from_slice(&self.header.field_config_version.to_le_bytes());
        buf.extend_from_slice(&self.header.fragment_id.to_le_bytes());
        buf.extend_from_slice(&self.header.physical_rows.to_le_bytes());
        match &self.header.deletion {
            None => buf.extend_from_slice(&[0_u8]),
            Some(deletion) => {
                buf.extend_from_slice(&[1_u8, deletion.file_kind.to_tag()]);
                buf.extend_from_slice(&deletion.read_version.to_le_bytes());
                buf.extend_from_slice(&deletion.id.to_le_bytes());
                buf.extend_from_slice(&deletion.num_deleted_rows.to_le_bytes());
            }
        }
        let num_docs = u32::try_from(self.doc_lengths.len()).map_err(|_| LanceManifestError::CorruptManifest {
            reason: "inverted artifact doc count overflow",
        })?;
        let term_count = u32::try_from(self.terms.len()).map_err(|_| LanceManifestError::CorruptManifest {
            reason: "inverted artifact term count overflow",
        })?;
        buf.extend_from_slice(&self.live_rows.to_le_bytes());
        buf.extend_from_slice(&num_docs.to_le_bytes());
        buf.extend_from_slice(&self.total_tokens.to_le_bytes());
        buf.extend_from_slice(&term_count.to_le_bytes());

        for doc in &self.doc_lengths {
            buf.extend_from_slice(&doc.row_offset.to_le_bytes());
            buf.extend_from_slice(&doc.field_len.to_le_bytes());
        }
        for term in &self.terms {
            write_str_u16(&mut buf, &term.term)?;
            buf.extend_from_slice(&term.doc_freq.to_le_bytes());
            for posting in &term.postings {
                buf.extend_from_slice(&posting.row_offset.to_le_bytes());
                buf.extend_from_slice(&posting.tf.to_le_bytes());
            }
        }
        let body_sha256: [u8; 32] = Sha256::digest(&buf).into();
        buf.extend_from_slice(&body_sha256);
        if buf.len() != size {
            return Err(LanceManifestError::LengthMismatch {
                expected: size as u64,
                actual: buf.len() as u64,
            });
        }
        let bytes = buf.freeze();
        let file_sha256: [u8; 32] = Sha256::digest(&bytes).into();
        Ok((bytes, file_sha256, reservation))
    }

    /// Decode and cryptographically + structurally verify a persisted inverted index artifact.
    ///
    /// # Errors
    /// Returns [`LanceManifestError::DigestMismatch`] on any outer or body SHA-256 mismatch, and
    /// [`LanceManifestError::CorruptManifest`] or [`LanceManifestError::UnsupportedFormat`] on
    /// truncated, trailing, or structurally invalid content.
    pub fn decode(bytes: &[u8], expected_file_sha256: Option<&[u8; 32]>) -> Result<Self, LanceManifestError> {
        if bytes.len() > MAX_INVERTED_ARTIFACT_BYTES {
            return Err(LanceManifestError::ReadLimitExceeded {
                length: bytes.len() as u64,
                limit: MAX_INVERTED_ARTIFACT_BYTES as u64,
            });
        }
        if let Some(expected) = expected_file_sha256 {
            let actual: [u8; 32] = Sha256::digest(bytes).into();
            if &actual != expected {
                return Err(LanceManifestError::DigestMismatch);
            }
        }
        if bytes.len() < 12 + FOOTER_SHA256_BYTES {
            return Err(LanceManifestError::CorruptManifest {
                reason: "inverted artifact is shorter than header and SHA-256 footer",
            });
        }
        let (body, footer) = bytes.split_at(bytes.len() - FOOTER_SHA256_BYTES);
        let body_digest: [u8; 32] = Sha256::digest(body).into();
        if body_digest.as_slice() != footer {
            return Err(LanceManifestError::DigestMismatch);
        }

        let mut cursor = ByteCursor::new(body);
        let magic = cursor.read_array::<8>()?;
        if magic != INVERTED_ARTIFACT_MAGIC {
            return Err(LanceManifestError::CorruptManifest {
                reason: "inverted artifact magic header is invalid",
            });
        }
        let version = cursor.read_u16()?;
        if version != INVERTED_ARTIFACT_FORMAT_VERSION {
            return Err(LanceManifestError::UnsupportedFormat {
                reason: "unsupported inverted artifact format version",
            });
        }
        let flags = cursor.read_u16()?;
        if flags != 0 {
            return Err(LanceManifestError::UnsupportedFormat {
                reason: "unsupported inverted artifact flags",
            });
        }
        let bucket_incarnation = Uuid::from_bytes(cursor.read_array::<16>()?);
        let table_id = cursor.read_str_u16()?;
        let field_name = cursor.read_str_u16()?;
        let language = match cursor.read_u8()? {
            0 => None,
            1 => Some(cursor.read_str_u16()?),
            _ => {
                return Err(LanceManifestError::CorruptManifest {
                    reason: "inverted artifact language presence tag is invalid",
                });
            }
        };
        let field_config_version = cursor.read_u64()?;
        let fragment_id = cursor.read_u64()?;
        let physical_rows = cursor.read_u32()?;
        let deletion = match cursor.read_u8()? {
            0 => None,
            1 => {
                let file_kind = DeletionFileKind::from_tag(cursor.read_u8()?)?;
                let read_version = cursor.read_u64()?;
                let id = cursor.read_u64()?;
                let num_deleted_rows = cursor.read_u32()?;
                Some(FragmentDeletionState {
                    file_kind,
                    read_version,
                    id,
                    num_deleted_rows,
                })
            }
            _ => {
                return Err(LanceManifestError::CorruptManifest {
                    reason: "inverted artifact deletion presence tag is invalid",
                });
            }
        };
        let live_rows = cursor.read_u32()?;
        let num_docs = cursor.read_u32()?;
        let total_tokens = cursor.read_u64()?;
        let term_count = cursor.read_u32()?;

        let num_docs_usize = usize::try_from(num_docs).map_err(|_| LanceManifestError::CorruptManifest {
            reason: "inverted artifact doc count exceeds address space",
        })?;
        let min_doc_bytes = num_docs_usize.checked_mul(8).ok_or(LanceManifestError::CorruptManifest {
            reason: "inverted artifact doc table length overflow",
        })?;
        if cursor.remaining() < min_doc_bytes {
            return Err(LanceManifestError::CorruptManifest {
                reason: "inverted artifact truncated in doc length table",
            });
        }
        let mut doc_lengths = Vec::with_capacity(num_docs_usize);
        for _ in 0..num_docs_usize {
            doc_lengths.push(RowFieldLength {
                row_offset: cursor.read_u32()?,
                field_len: cursor.read_u32()?,
            });
        }

        let term_count_usize = usize::try_from(term_count).map_err(|_| LanceManifestError::CorruptManifest {
            reason: "inverted artifact term count exceeds address space",
        })?;
        // Each term requires at least u16 len (2) + 1 byte term + u32 df (4) + 1 posting (8) = 15 bytes.
        let min_term_bytes = term_count_usize.checked_mul(15).ok_or(LanceManifestError::CorruptManifest {
            reason: "inverted artifact term dictionary length overflow",
        })?;
        if cursor.remaining() < min_term_bytes {
            return Err(LanceManifestError::CorruptManifest {
                reason: "inverted artifact truncated in term dictionary",
            });
        }
        let mut terms = Vec::with_capacity(term_count_usize);
        for _ in 0..term_count_usize {
            let term = cursor.read_str_u16()?;
            let doc_freq = cursor.read_u32()?;
            let postings_count = usize::try_from(doc_freq).map_err(|_| LanceManifestError::CorruptManifest {
                reason: "inverted artifact postings count exceeds address space",
            })?;
            let postings_bytes = postings_count.checked_mul(8).ok_or(LanceManifestError::CorruptManifest {
                reason: "inverted artifact postings byte length overflow",
            })?;
            if cursor.remaining() < postings_bytes {
                return Err(LanceManifestError::CorruptManifest {
                    reason: "inverted artifact truncated in postings list",
                });
            }
            let mut postings = Vec::with_capacity(postings_count);
            for _ in 0..postings_count {
                postings.push(InvertedPosting {
                    row_offset: cursor.read_u32()?,
                    tf: cursor.read_u32()?,
                });
            }
            terms.push(InvertedTermEntry {
                term,
                doc_freq,
                postings,
            });
        }
        if cursor.remaining() != 0 {
            return Err(LanceManifestError::CorruptManifest {
                reason: "inverted artifact contains unexpected trailing bytes",
            });
        }
        let decoded = Self {
            header: FragmentInvertedHeader {
                bucket_incarnation,
                table_id,
                field_name,
                language,
                field_config_version,
                fragment_id,
                physical_rows,
                deletion,
            },
            live_rows,
            total_tokens,
            doc_lengths,
            terms,
        };
        decoded.validate()?;
        Ok(decoded)
    }
}

fn write_str_u16(buf: &mut BytesMut, value: &str) -> Result<(), LanceManifestError> {
    let len = u16::try_from(value.len()).map_err(|_| LanceManifestError::CorruptManifest {
        reason: "inverted artifact string exceeds u16 length",
    })?;
    buf.extend_from_slice(&len.to_le_bytes());
    buf.extend_from_slice(value.as_bytes());
    Ok(())
}

struct ByteCursor<'a> {
    slice: &'a [u8],
    offset: usize,
}

impl<'a> ByteCursor<'a> {
    const fn new(slice: &'a [u8]) -> Self {
        Self { slice, offset: 0 }
    }

    const fn remaining(&self) -> usize {
        self.slice.len().saturating_sub(self.offset)
    }

    fn read_bytes(&mut self, len: usize) -> Result<&'a [u8], LanceManifestError> {
        let end = self.offset.checked_add(len).ok_or(LanceManifestError::CorruptManifest {
            reason: "inverted artifact read offset overflow",
        })?;
        let out = self.slice.get(self.offset..end).ok_or(LanceManifestError::CorruptManifest {
            reason: "inverted artifact ended unexpectedly",
        })?;
        self.offset = end;
        Ok(out)
    }

    fn read_array<const N: usize>(&mut self) -> Result<[u8; N], LanceManifestError> {
        let bytes = self.read_bytes(N)?;
        let mut array = [0_u8; N];
        array.copy_from_slice(bytes);
        Ok(array)
    }

    fn read_u8(&mut self) -> Result<u8, LanceManifestError> {
        Ok(self.read_array::<1>()?[0])
    }

    fn read_u16(&mut self) -> Result<u16, LanceManifestError> {
        Ok(u16::from_le_bytes(self.read_array::<2>()?))
    }

    fn read_u32(&mut self) -> Result<u32, LanceManifestError> {
        Ok(u32::from_le_bytes(self.read_array::<4>()?))
    }

    fn read_u64(&mut self) -> Result<u64, LanceManifestError> {
        Ok(u64::from_le_bytes(self.read_array::<8>()?))
    }

    fn read_str_u16(&mut self) -> Result<String, LanceManifestError> {
        let len = usize::from(self.read_u16()?);
        let raw = self.read_bytes(len)?;
        std::str::from_utf8(raw)
            .map(str::to_owned)
            .map_err(|_| LanceManifestError::CorruptManifest {
                reason: "inverted artifact string is not valid UTF-8",
            })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use proptest::prelude::*;
    use std::collections::BTreeMap;

    fn sample_header(deletion: Option<FragmentDeletionState>) -> FragmentInvertedHeader {
        FragmentInvertedHeader {
            bucket_incarnation: Uuid::from_u128(0x1234_5678),
            table_id: Uuid::from_u128(0x9abc_def0).to_string(),
            field_name: "body".to_owned(),
            language: Some("en".to_owned()),
            field_config_version: 2,
            fragment_id: 7,
            physical_rows: 32,
            deletion,
        }
    }

    #[test]
    fn encode_decode_roundtrip_and_tamper_detection() {
        let artifact = FragmentInvertedIndex {
            header: sample_header(Some(FragmentDeletionState {
                file_kind: DeletionFileKind::ArrowArray,
                read_version: 3,
                id: 99,
                num_deleted_rows: 4,
            })),
            live_rows: 28,
            total_tokens: 7,
            doc_lengths: vec![
                RowFieldLength {
                    row_offset: 1,
                    field_len: 3,
                },
                RowFieldLength {
                    row_offset: 9,
                    field_len: 4,
                },
            ],
            terms: vec![
                InvertedTermEntry {
                    term: "amber".to_owned(),
                    doc_freq: 2,
                    postings: vec![
                        InvertedPosting { row_offset: 1, tf: 2 },
                        InvertedPosting { row_offset: 9, tf: 1 },
                    ],
                },
                InvertedTermEntry {
                    term: "fox".to_owned(),
                    doc_freq: 2,
                    postings: vec![
                        InvertedPosting { row_offset: 1, tf: 1 },
                        InvertedPosting { row_offset: 9, tf: 3 },
                    ],
                },
            ],
        };

        let (encoded, sha256) = artifact.encode().expect("encode valid artifact");
        let limit = encoded.len();
        assert_eq!(artifact.encoded_len(limit).expect("exact limit"), limit);
        assert!(matches!(
            artifact.encoded_len(limit - 1),
            Err(LanceManifestError::ReadLimitExceeded { length, .. }) if length == limit as u64
        ));
        let rejected = artifact.encode_with_reservation(|size| {
            assert_eq!(size, limit);
            Err::<(), _>(LanceManifestError::Budget(
                crate::table_catalog::VectorMaintenanceBudgetError::Unavailable,
            ))
        });
        assert!(matches!(rejected, Err(LanceManifestError::Budget(_))));
        let decoded = FragmentInvertedIndex::decode(&encoded, Some(&sha256)).expect("decode valid artifact");
        assert_eq!(decoded, artifact);
        assert_eq!(decoded.field_length(1), Some(3));
        assert_eq!(decoded.field_length(2), None);
        assert_eq!(decoded.lookup_term("fox").expect("lookup fox").doc_freq, 2);
        assert_eq!(decoded.row_id(9), (7_u64 << 32) | 9);

        // Single-bit flip anywhere in body or footer must fail with DigestMismatch.
        for pos in [0, 10, encoded.len() / 2, encoded.len() - 1] {
            let mut tampered = encoded.to_vec();
            tampered[pos] ^= 0x01;
            assert!(
                matches!(
                    FragmentInvertedIndex::decode(&tampered, Some(&sha256)),
                    Err(LanceManifestError::DigestMismatch)
                ),
                "expected DigestMismatch at byte {pos}"
            );
            assert!(
                matches!(FragmentInvertedIndex::decode(&tampered, None), Err(LanceManifestError::DigestMismatch)),
                "expected internal footer DigestMismatch at byte {pos}"
            );
        }
    }

    #[test]
    fn structural_invariants_reject_unsorted_or_mismatched_stats() {
        let mut bad_unsorted = FragmentInvertedIndex {
            header: sample_header(None),
            live_rows: 10,
            total_tokens: 2,
            doc_lengths: vec![RowFieldLength {
                row_offset: 0,
                field_len: 2,
            }],
            terms: vec![
                InvertedTermEntry {
                    term: "zeta".into(),
                    doc_freq: 1,
                    postings: vec![InvertedPosting { row_offset: 0, tf: 1 }],
                },
                InvertedTermEntry {
                    term: "alpha".into(),
                    doc_freq: 1,
                    postings: vec![InvertedPosting { row_offset: 0, tf: 1 }],
                },
            ],
        };
        assert!(bad_unsorted.encode().is_err(), "unsorted terms must fail validation");

        bad_unsorted.terms.swap(0, 1);
        bad_unsorted.total_tokens = 3;
        assert!(bad_unsorted.encode().is_err(), "mismatched total_tokens must fail validation");
    }

    #[test]
    fn unicode_lowercase_byte_expansion_terms_roundtrip_and_oversized_rejected() {
        // `'İ'` (U+0130: 2 bytes -> 3 bytes `"i\u{307}"`) and `'Ⱥ'` (U+023A: 2 bytes -> 3 bytes `'ⱥ'`)
        // pass `< 256`-byte pre-lowercasing filters at 100..127 chars and expand to 300..381 UTF-8 bytes (> 255).
        let expanded_300 = "İ".repeat(100).to_lowercase();
        let expanded_381 = "Ⱥ".repeat(127).to_lowercase();
        let max_exact = "x".repeat(MAX_TERM_BYTES);
        assert_eq!(expanded_300.len(), 300);
        assert_eq!(expanded_381.len(), 381);

        let mut terms = vec![
            InvertedTermEntry {
                term: expanded_300,
                doc_freq: 1,
                postings: vec![InvertedPosting { row_offset: 0, tf: 1 }],
            },
            InvertedTermEntry {
                term: max_exact,
                doc_freq: 1,
                postings: vec![InvertedPosting { row_offset: 0, tf: 1 }],
            },
            InvertedTermEntry {
                term: expanded_381,
                doc_freq: 1,
                postings: vec![InvertedPosting { row_offset: 0, tf: 1 }],
            },
        ];
        terms.sort_by(|a, b| a.term.as_bytes().cmp(b.term.as_bytes()));

        let mut artifact = FragmentInvertedIndex {
            header: sample_header(None),
            live_rows: 4,
            total_tokens: 3,
            doc_lengths: vec![RowFieldLength {
                row_offset: 0,
                field_len: 3,
            }],
            terms,
        };
        let (encoded, sha) = artifact.encode().expect("expanded Unicode terms <= 1024 bytes must encode");
        let decoded = FragmentInvertedIndex::decode(&encoded, Some(&sha)).expect("expanded Unicode terms must decode");
        assert_eq!(decoded, artifact);

        artifact.terms = vec![InvertedTermEntry {
            term: "x".repeat(MAX_TERM_BYTES + 1),
            doc_freq: 1,
            postings: vec![InvertedPosting { row_offset: 0, tf: 1 }],
        }];
        artifact.total_tokens = 1;
        artifact.doc_lengths[0].field_len = 1;
        assert!(artifact.encode().is_err(), "terms > MAX_TERM_BYTES must still be rejected");
    }

    proptest! {
        #[test]
        fn arbitrary_bytes_never_panic_inverted_decoder(raw in proptest::collection::vec(any::<u8>(), 0..512)) {
            let _ = FragmentInvertedIndex::decode(&raw, None);
        }

        #[test]
        fn generated_fragment_postings_roundtrip_exact(
            docs in proptest::collection::btree_map(
                0_u32..64,
                proptest::collection::btree_map("[a-z]{1,12}", 1_u32..8, 1..6),
                0..16,
            )
        ) {
            let mut doc_lengths = Vec::with_capacity(docs.len());
            let mut total_tokens = 0_u64;
            let mut inverted: BTreeMap<String, Vec<InvertedPosting>> = BTreeMap::new();
            for (row_offset, terms) in &docs {
                let mut len = 0_u32;
                for (term, &tf) in terms {
                    len += tf;
                    inverted.entry(term.clone()).or_default().push(InvertedPosting {
                        row_offset: *row_offset,
                        tf,
                    });
                }
                total_tokens += u64::from(len);
                doc_lengths.push(RowFieldLength { row_offset: *row_offset, field_len: len });
            }
            let terms = inverted
                .into_iter()
                .map(|(term, postings)| InvertedTermEntry {
                    doc_freq: u32::try_from(postings.len()).expect("doc_freq fits u32"),
                    term,
                    postings,
                })
                .collect();
            let artifact = FragmentInvertedIndex {
                header: FragmentInvertedHeader {
                    physical_rows: 64,
                    ..sample_header(None)
                },
                live_rows: 64,
                total_tokens,
                doc_lengths,
                terms,
            };
            let (bytes, sha256) = artifact.encode().expect("encode proptest artifact");
            let decoded = FragmentInvertedIndex::decode(&bytes, Some(&sha256)).expect("decode proptest artifact");
            prop_assert_eq!(decoded, artifact);
        }
    }
}
