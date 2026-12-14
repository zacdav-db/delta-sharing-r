# delta.sharing (development version)

- Keep distinct file IDs separate on case-insensitive filesystems and handle
  long IDs without using them as R variable names.
- Reject malformed file actions, blank response pages and mismatched snapshot
  versions before downloading files. Check metadata streams for server errors.
- Preserve commit timestamps to the millisecond. Report missing or conflicting
  commit times and accept `integer64` change versions from earlier reads.
- Keep full numeric precision in predicate hints and local log actions.
  Use the version endpoint when a server rejects HEAD requests.
- Removed `demo_profile()` because the public example share is unavailable.
  Use `sharing_client()` with a profile supplied by your data provider.
- Encode share, schema and table names as individual URL segments, including
  on subsequent pages. Stop on repeated page tokens and server errors reported
  at the end of a stream.
- Preserve fractional seconds in `POSIXct` query bounds. Keep change feed
  metadata and files together at large commit versions and check the returned
  range before downloading files.
- Use the downloaded file size when a server omits it. Check sizes across
  duplicate file IDs, reject non-file cache entries and retain existing files
  if a replacement fails.
- Speed up reads with many files by reusing the cache directory URL and
  verified sizes, publishing downloads in batches and encoding matching
  Delta log actions together.
- Release native streams when Arrow reader import fails. Check BIGINT values
  across batches in one operation, including values in structs, lists and maps.
- Write compact change feed logs that skip gaps between provider versions.
  Release each private Delta log when its stream ends, fails or is released.
  The downloaded data files remain available for reuse in the session.

# delta.sharing 0.2.1

- Reject shared file IDs containing path separators or colons before cache
  files are inspected, replaced or downloaded.
- Corrected DuckDB reader cleanup in examples and tests: partial SQL queries
  must not close a reader while Arrow may still be reading ahead.
- Remove private synthetic logs when log writing or native stream creation
  fails, without removing cached data files or replacing the original error.
  Successful logs retain their session lifetime for lazy readers.
- Indexed staged file paths so rewriting large manifests no longer repeatedly
  scans the full list of downloaded assets.
- Retain verified completed downloads when another asset fails, so retrying a
  read reuses those files. Failed responses and incomplete files are discarded.
- Reject invalid batch sizes and invalid or duplicate projection names before
  read requests. Zero-row snapshots resolve their schema without downloading
  data files, even when the server returns files despite the zero limit hint.
- Declared minimum versions for the cli, httr2, purrr, rlang, and testthat APIs
  already used by the package and its tests.
- Fixed partition-only and metadata-only CDF projections for inferred insert
  and delete changes, including tables whose first columns are partitions.
- Eager Arrow materialization now closes its imported reader on success or
  error instead of waiting for garbage collection. Returned table buffers
  remain valid after reader cleanup.
- BIGINT columns automatically use `bit64::integer64` in `to_tibble()` and
  `to_data_frame()`, including empty and nested results. Arrow is a required
  dependency. Valid -9223372036854775808 values raise a clear error instead of
  becoming missing; Arrow materializers retain that value.

# delta.sharing 0.2.0

This release is a clean redesign of `delta.sharing`; it does not provide
compatibility aliases or migration shims for earlier package versions.

- Added an R6 client, table, snapshot, and change data feed interface for
  discovery, metadata inspection, and reads.
- Added Delta Kernel-backed snapshot and change data feed reads with
  projection, limits, predicate hints, version bounds, and timestamp bounds.
- Added direct Arrow stream, Arrow reader, Arrow table, tibble, and data-frame
  materializers, including DuckDB interoperability.
- Added support for bearer, basic, OAuth client-credentials, and private-key
  JWT profiles.
- Added deletion-vector, column-mapping, partitioned, nested, and logical-type
  read support through Delta Kernel.
- Added bounded parallel staging with interactive download progress and a
  table-scoped cache under R's session temporary directory.
