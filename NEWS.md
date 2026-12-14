# delta.sharing 0.3.0

## Upgrading from 0.2.1

- `demo_profile()` has been removed because the public example share is
  unavailable. Pass your provider's profile to `sharing_client()` instead.
- Change feeds now require a timestamp for each commit with files when
  reading `_commit_timestamp`. This includes the default read of all columns.
  If your provider omits timestamps, use `columns` to select other fields.
  Earlier versions could return the local read time.

## Correctness

- Windows builds now choose the Rust target that matches R, fixing
  installation from source on Windows ARM64.
- Profile files opened through symbolic links are read in full. Errors for
  malformed JSON no longer quote profile contents that may include credentials.
- Reads now fail on malformed file actions, blank pages, repeated page tokens
  and server errors at the end of a response. These could lead to incomplete
  results. Snapshot versions and change feed bounds are checked before download.
- Change feeds preserve millisecond timestamps, detect conflicting commit
  times and accept `integer64` versions returned by earlier reads. Query bounds
  preserve fractional seconds and predicate hints retain full numeric precision.
- Share, schema and table names are encoded separately on every page. Version
  lookups fall back to GET when a server rejects HEAD.
- Distinct file IDs stay separate on case-insensitive filesystems. Long IDs
  work without relying on R variable names. Cache checks detect conflicting
  sizes and invalid entries, and a failed replacement preserves the existing file.
  If the provider omits a size, the reader uses the downloaded file's size.

## Performance and resource use

- When collecting a snapshot, eligible Parquet files are scanned as one Arrow
  dataset. For many small files, Delta Kernel avoids a separate pass over the
  Parquet footers.
- Readers batch file staging and log writes, reuse verified file sizes and
  check nested BIGINT values across Arrow batches in one operation.
- Change feeds skip gaps in the local log while preserving the provider's
  commit versions. Readers release private logs when a stream ends, fails or
  is released, and close native streams if Arrow import fails. Downloaded
  files remain available for reuse in the session.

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
