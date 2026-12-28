# FTPS uploads

Protected FTPS data connections must resume the TLS session of their own control connection. Configure clients to reuse the control connection’s TLS session for each protected transfer. Clients that open a fresh TLS session for the data connection receive FTP status `522`.

FTPS `STOR` buffers at most one 16 MiB payload chunk per active upload in the
protocol driver. It waits for the storage backend to consume each chunk before
reading the next. Backend, TLS, connection, and allocator overhead are additional;
this is not a process-wide memory limit. Concurrent uploads each have their own
buffer.

Files smaller than 16 MiB, including empty files, use `PutObject`. Files at or
above that threshold use sequential S3 multipart uploads, so they can exceed the
5 GiB single-`PutObject` limit. Multipart ETags differ from single-PUT ETags and
must not be interpreted as a whole-file MD5 checksum. An upload is successful only
after the multipart completion succeeds. The fixed part size and S3's 10,000-part
limit allow up to 156.25 GiB per FTPS upload; a larger input fails and cleanup is
attempted. Resuming or appending with a nonzero offset remains unsupported.

Each write operation requires `s3:PutObject`. Failed or cancelled transfers also
attempt `s3:AbortMultipartUpload` using the authenticated user's permissions;
cleanup does not bypass IAM. Grant that permission on the upload prefix to allow
immediate cleanup. Cancellation cleanup has a bounded task count and timeout.
Configure an `AbortIncompleteMultipartUpload` bucket lifecycle rule as a fallback
for denied/failed cleanup, process crashes, or losing the upload ID while upload
initiation is in flight. Before completion, received parts do not replace an existing completed object.
A lost or failed completion response may have an ambiguous outcome; clients
should verify the destination before retrying.

## Directory listings

FTP and FTPS `LIST` and `NLST` return direct children of a bucket or directory. Each page requires authorization. The server skips `.` and `..` entries and fails the entire listing if a page request fails or a continuation token is missing, empty or repeated on a truncated page.

The server buffers the listing before transfer. A request can return up to 10,000 entries and read up to 1,000 S3 pages. More than 16 consecutive truncated pages without a visible child also fail the request. If a directory exceeds these limits, use S3 ListObjectsV2 to retrieve its contents in pages.

## Rename

`RNFR`/`RNTO` copies an individual object to the destination and then deletes the source. The rename requires `s3:GetObject` on the source, `s3:PutObject` on the destination, and `s3:DeleteObject` on the source; all three are authorized before the copy starts. Directory renames and sources larger than the 5 GiB single-`CopyObject` limit are refused.

The copy and delete are separate commits. RustFS checks the source bucket and object generation under the delete lock. If a concurrent writer replaces the source, cleanup fails and the new source survives, even when the content has the same ETag. A failed or interrupted rename can leave both objects present. Backends without guarded deletion cannot perform this rename.

## Authorization

FTP and FTPS operations use RustFS's S3 IAM and bucket-policy evaluator. An
applicable bucket-policy Deny blocks an operation even when an identity policy
allows it. Source-IP conditions use the FTP control connection's peer address;
concurrent sessions using the same access key retain their own addresses.

`aws:SecureTransport` is true when the control connection uses TLS and the
listener requires TLS for data connections. With optional data-channel TLS,
the authorization context conservatively reports false because the driver's
operation interface does not expose the data connection's negotiated state.
HTTP-only attributes such as `UserAgent` and `Referer` are absent and retain
normal policy missing-key semantics.

Directory listing conditions (`s3:prefix`, `s3:delimiter`, and `s3:max-keys`) use the actual `ListObjectsV2` parameters. Directory prefixes include their trailing `/`. Each listing page checks the current policies.

Upgrades enforce restrictions that older protocol listeners could bypass.
Previously accepted operations can therefore return permission denied. No
object format or policy migration is required.
