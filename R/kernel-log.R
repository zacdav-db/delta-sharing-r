# Synthetic Delta log construction for the Delta Kernel scan.
#
# R fetches the Delta Sharing Query Table response and writes a local
# `_delta_log/00...0.json` that Delta Kernel reads. Selected data files are
# staged beside that log first, so the native reader performs local I/O only.
#
# Following the Python client, we do not build Delta action structs for the
# Delta-format path: the server already returns fully-formed actions under
# `protocol.deltaProtocol`, `metaData.deltaMetadata`, and `file.deltaSingleAction`,
# so we unwrap and write them verbatim. Parquet-format responses synthesize a
# flat `add` action (that path carries no deletion vectors).

# Synthetic logs live under R's session temporary directory:
#
#   <root .delta-sharing-snapshot-*>/   (mode 0700)
#   `-- table/_delta_log/<commit>.json  (location handed to the kernel)
log_root_prefix <- ".delta-sharing-snapshot-"
log_dir_name <- "_delta_log"
log_commit_name <- "00000000000000000000.json"

# jsonlite can encode whole columns of scalars at once. Keep objects (including
# single-key partition maps), arrays, nulls and mixed types as list columns.
log_column <- function(values) {
  type <- typeof(values[[1L]])
  if (
    type %in%
      c("character", "integer", "double", "logical") &&
      all(lengths(values) == 1L) &&
      all(purrr::map_chr(values, typeof) == type)
  ) {
    return(unlist(values, recursive = FALSE, use.names = FALSE))
  }
  values
}

# Batch only identically shaped file actions. Combining different field sets
# would turn absent fields into explicit nulls and could reorder the log.
log_action_rows <- function(actions) {
  kind <- names(actions[[1L]])
  if (
    length(kind) != 1L ||
      !kind %in% c("add", "remove", "cdc") ||
      !purrr::every(actions, \(action) identical(names(action), kind))
  ) {
    return(actions)
  }
  rows <- purrr::map(actions, 1L)
  fields <- names(rows[[1L]])
  if (
    !length(fields) ||
      anyDuplicated(fields) ||
      !purrr::every(rows, \(row) identical(names(row), fields))
  ) {
    return(actions)
  }
  columns <- purrr::list_transpose(rows, template = fields, simplify = FALSE)
  data <- tibble::new_tibble(
    purrr::map(columns, log_column),
    nrow = length(rows)
  )
  tibble::new_tibble(stats::setNames(list(data), kind), nrow = length(rows))
}

log_json_lines <- function(actions) {
  actions <- unname(actions)
  # Transposing a handful of rows costs more than encoding them directly.
  if (length(actions) >= 16L) actions <- log_action_rows(actions)
  as.character(encode_json(actions, collapse = FALSE))
}

# Encode the protocol and metadata lines that begin a snapshot commit.
synthetic_log_header <- function(
  response_format,
  protocol,
  metadata,
  operation = "read"
) {
  if (identical(response_format, "delta")) {
    c(
      encode_json(list(protocol = protocol$deltaProtocol %||% protocol)),
      encode_json(list(metaData = metadata$deltaMetadata %||% metadata))
    )
  } else {
    c(
      encode_json(list(protocol = parquet_protocol_action(protocol))),
      encode_json(list(
        metaData = parquet_metadata_action(metadata, operation)
      ))
    )
  }
}

# Delta format: the file action already carries a fully-formed single action.
# Parquet format: synthesize a flat `add` from the sharing file fields.
synthetic_file_action <- function(file, response_format, operation) {
  if (identical(response_format, "delta")) {
    file$deltaSingleAction %||% file
  } else {
    list(add = parquet_add_action(file$file %||% file, operation))
  }
}

# Remove a private log if its writer or native stream constructor fails.
# Cleanup must preserve the original condition, including user interrupts.
with_failed_log_cleanup <- function(root, code) {
  on.exit(try(fs::dir_delete(root), silent = TRUE))
  result <- force(code)
  on.exit(NULL) # Keep the log once preparation succeeds.
  result
}

# Successful logs retain their session lifetime so lazy readers remain valid.
prepare_log <- function(write) {
  root <- fs::file_temp(pattern = log_root_prefix)
  with_failed_log_cleanup(root, {
    log_dir <- fs::path(root, "table", log_dir_name)
    fs::dir_create(log_dir, mode = "u=rwx,go=")
    details <- write(log_dir)
    c(
      list(
        root = fs::path_real(root),
        path = fs::path_real(fs::path(root, "table"))
      ),
      details
    )
  })
}

# Numeric bounds and integer wire versions must share keys regardless of scipen.
cdf_version_key <- function(version) {
  sprintf("%.0f", version)
}

# Change data feed: the kernel's TableChanges reads a real multi-version log,
# so this writes one commit per version across the observed `[start, end]` range
# (including interior versions with no changes). The protocol goes in the first
# commit and each commit's mtime is set to the version timestamp (the kernel
# derives `_commit_timestamp` from it). When the range does not start at 0 a
# fake checkpoint at `{start-1}` lets the kernel begin there without earlier
# commits.
# `by_version` is keyed by cdf_version_key(version) ->
# list(timestamp_ms=, actions=list(...)); `protocol` is pre-unwrapped.
write_cdf_log <- function(
  log_dir,
  protocol,
  by_version,
  start_version,
  end_version
) {
  if (start_version > 0) {
    write_fake_checkpoint(log_dir, start_version - 1)
  }

  versions <- seq.int(start_version, end_version)
  commits <- by_version[cdf_version_key(versions)]
  purrr::walk2(versions, commits, function(version, version_data) {
    actions <- version_data$actions %||% list()

    if (version == start_version) {
      actions <- c(list(list(protocol = protocol)), actions)
    }

    write_cdf_commit(
      log_dir,
      version,
      actions,
      timestamp_ms = version_data$timestamp_ms
    )
  })
  invisible(NULL)
}

cdf_commit_name <- function(version) {
  sprintf("%020.0f.json", version)
}

# Write one CDF commit and preserve the provider's timestamp. Empty `actions`
# deliberately create an empty commit so the synthetic log has no version gaps.
write_cdf_commit <- function(log_dir, version, actions, timestamp_ms = NULL) {
  commit <- fs::path(log_dir, cdf_commit_name(version))
  writeLines(log_json_lines(actions), commit, useBytes = TRUE)

  if (length(timestamp_ms) == 1L && is.finite(timestamp_ms)) {
    timestamp <- as.POSIXct(
      timestamp_ms / 1000,
      origin = "1970-01-01",
      tz = "UTC"
    )
    fs::file_touch(commit, modification_time = timestamp)
  }

  invisible(commit)
}

# A minimal valid checkpoint lets the kernel treat `checkpoint_version` as the
# log's starting point, so a CDF range that begins above 0 needs no earlier
# commits. The parquet bytes are a shared fixture (see inst/extdata).
write_fake_checkpoint <- function(log_dir, checkpoint_version) {
  src <- system.file(
    "extdata",
    "fake_checkpoint.parquet",
    package = "delta.sharing"
  )
  bytes <- readBin(src, "raw", fs::file_size(src))
  name <- sprintf("%020.0f.checkpoint.parquet", checkpoint_version)
  writeBin(bytes, fs::path(log_dir, name))
  last <- sprintf(
    '{"version":%.0f,"size":%d}',
    checkpoint_version,
    length(bytes)
  )
  writeChar(last, fs::path(log_dir, "_last_checkpoint"), eos = NULL)
}
