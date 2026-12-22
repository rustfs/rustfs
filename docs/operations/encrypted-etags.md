# Encrypted object ETags

**Use this when:** upgrading encrypted storage or investigating missing ETags
in object listings after an upgrade.

New single-part SSE-S3 writes return the MD5 of the original bytes, including
when a bucket default selects AES256. Clients such as rclone use this value to
verify uploads. SSE-S3 parts use the same content MD5 and their completed
ETag combines the part digests and part count. SSE-C and SSE-KMS writes use
keyed fingerprints. Request checksums cover the original plaintext in every
mode. [Amazon S3 ETag semantics](https://docs.aws.amazon.com/AmazonS3/latest/API/API_Object.html)

## Listings and older objects

ListObjects, ListObjectsV2 and ListObjectVersions expose the stored ETag of an
SSE-S3 object created through the new writer. The same ETag appears on GET and
HEAD and in conditional requests. Earlier versions keep their stored ETags
and listing visibility, including opaque SSE-S3 fingerprints. Old writers can
omit the listing ETag for objects created by a new SSE-S3 writer during a
rolling upgrade. Older encrypted objects without a format marker require HEAD.

SSE-C and SSE-KMS expose keyed ETags in listings when the producer recorded
the protected format. Completed multipart uploads can attest an opaque ETag
when every selected part has quorum-backed proof and the final ETag matches
the aggregate of those parts.

Each new encrypted part records its producer proof in optional part metadata. Older part metadata defaults to unproven. Mixing proven and unproven selected parts, or preserving a different source ETag, keeps the completed object unproven. The proof is checked during completion using the existing part metadata reads, so listings need no additional object reads or KMS requests. Internal same-version data movement, including rebalance and decommission, retains an existing source proof when quorum-validated staging metadata and the completed object agree on the version and preserved ETag. Tier restore also retains the proof for the same version and ETag when it commits under the matching restore operation. Sources without proof continue to require authorized HEAD access or a credentialed rewrite.

Clients that require an ETag for unproven objects must issue an authorized HeadObject request, including the SSE-C key when required. GET, HEAD, and conditional requests use the object's stored ETag. Already-completed encrypted multipart versions keep their original metadata and can still have no listing ETag after upgrading. Clients that enumerate historical versions, including backup software, may therefore require migration or an application change even after new uploads work. See the existing-data guidance below.

## Replication

Bucket and site replication forward the stored ETag on `x-rustfs-source-etag`
(with its `x-minio-source-*` twin). A target that adopts it (RustFS, MinIO)
reports that ETag for the replica. A target that computes its own ETag can
return a different value for SSE-KMS or for an older SSE-S3 source. The
post-PUT replica ETag audit skips encrypted sources. Managed-SSE sources forward no checksum on
the replication PUT either, so a target that transforms their payload is not
detected. See
`docs/operations/replication-outbound-transport.md`.

The same mismatch affects finding an existing replica on a target that mints
its own version ids (AWS S3, Wasabi), which a heal, MRF retry or
existing-object resync does before writing again:

- A replica recorded in the source's target-version ledger is addressed by
  that id, on a 404 and on an AWS-style 400 for the source id alike. For an
  encrypted source the replica counts when its size matches the bytes
  replication sent (plaintext for SSE-S3 / SSE-KMS, ciphertext for SSE-C) and
  it was written no earlier than the source version.
- A target that was removed and added again gets a new ARN, so its ledger entries start empty, while the id its bucket assigned to each replica stays recorded under the former ARN. That id is tried next, before any listing: on the same bucket it still addresses the replica exactly, so same-size generations of an encrypted key are told apart and nothing is written again. It counts only for a replica stored no earlier than the source version was written, that was not on the target before the version's first write to it, and that no other version of the key claims. When several versions of a key carry the same recorded id, it belongs to the oldest of them: a version restored through CopyObject can carry the records of the version it was copied from. For the same reason the first write of a version never reads a former record. If the versions of the key cannot all be read, the lookup is retried; if another version's records are inconsistent, former records are not used. Ids recorded for targets the bucket still has are not tried, and an id the bucket does not know (the former target pointed elsewhere) is skipped.
- Without a ledger entry (for example a PUT whose response was lost), the
  replica is located through `ListObjectVersions` by the same size and
  write-time rule, after removing versions that other generations of the key
  recorded for any target, former ones included. Only a single remaining match is adopted and recorded in the
  ledger. Several matches are never resolved by picking one: convergence writes
  the replica again, and a version purge is refused with the usual backoff.
  The `null` version of an unversioned target is never matched this way, and
  a target that refuses the listing keeps the earlier current-version check,
  which writes the replica again.
- Plaintext sources keep exact ETag identity. A target that adopts the source
  ETag still matches encrypted sources by ETag first.
- A plaintext replica addressed through a ledger entry (its own or a former target's) can report another ETag than the source. It counts when its size is exact and either the target reports it as KMS-encrypted, or the two ETags are not both plain MD5 values (a replica uploaded in a part layout the source ETag does not describe). Two plain MD5 values that differ prove different bytes, and the version is written again.

Two same-size generations of a key with no ledger entry under any ARN can still
be confused, and a version purge with no ledger and no shape match reports the
replica as already gone. Delete a leftover replica on the target by hand if a
`replication-check` VersionFidelity report shows one.

## Existing data and migration

The upgrade does not rewrite existing object metadata or erase fingerprints
already copied to backups, logs, caches, or replicas. Restrict access to those
copies separately. Rolling back to an older server also restores its listing
behavior, so keep the upgraded listing protection on every serving node.

To migrate an older SSE-S3 object to a content MD5, read it with authorization
and upload it through the new SSE-S3 writer. SSE-C and SSE-KMS use the same
procedure to migrate to a protected ETag. Verify the resulting plaintext
and application references before retiring an old copy. A server-side copy
that preserves the source ETag is insufficient.

In a versioned bucket, a new write creates a new version; historical versions
keep their original metadata. Object Lock retention and legal holds still
apply. Do not bypass them or delete retained versions to migrate an ETag.
There is no automatic in-place migration of retained metadata in this upgrade.
Unfinished uploads also keep their original part metadata. Restart an upload
through the upgraded path when its legacy part fingerprints need to be replaced.
