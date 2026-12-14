# Read orchestration: turn a snapshot/changes spec into a Delta Kernel Arrow
# stream. R performs the Query Table request, downloads the selected files into
# the table's session cache, writes a synthetic `_delta_log`, and hands the
# local path to the native kernel scan.

# Query pages carry their cursor in an optional final NDJSON action.
query_page <- function(req, operation) {
  resp <- httr2::req_perform(req)
  actions <- parse_ndjson_response(resp, operation)
  list(
    items = actions,
    nextPageToken = find_next_page_token(actions, operation)
  )
}

# Fetch every Query Table page before starting one read-wide download pool.
sharing_query_snapshot <- function(profile, auth, identifier, spec, format) {
  pages <- collect_pages("read", function(page_token) {
    req <- sharing_request(
      profile,
      auth,
      c(table_path(identifier), "query"),
      method = "POST"
    )
    req <- httr2::req_headers(
      req,
      `delta-sharing-capabilities` = capability_header(format)
    )
    req <- httr2::req_body_json(req, query_body(spec, page_token))
    query_page(req, "read")
  })

  actions <- purrr::list_c(pages)
  protocol <- NULL
  metadata <- NULL
  for (action in actions) {
    protocol <- action$protocol %||% protocol
    metadata <- action$metaData %||% action$metadata %||% metadata
  }

  if (is.null(protocol) || is.null(metadata)) {
    abort(
      "The query response did not include protocol and metadata.",
      type = "protocol",
      operation = "read"
    )
  }

  list(
    protocol = protocol,
    metadata = metadata,
    page_count = length(pages),
    files = purrr::compact(purrr::map(actions, "file"))
  )
}

# Download the complete query result and write its private synthetic log.
prepare_snapshot_query_log <- function(
  profile,
  auth,
  identifier,
  spec,
  format,
  cache_path = table_download_cache(profile, identifier),
  concurrency = 4L,
  collect = FALSE
) {
  query_result <- sharing_query_snapshot(
    profile,
    auth,
    identifier,
    spec,
    format
  )
  # The query still resolves the requested snapshot and schema. A zero-row
  # result only needs the log header, even if the server ignores limitHint.
  files <- if (!is.null(spec$limit) && spec$limit == 0) {
    list()
  } else {
    query_result$files
  }
  staged <- stage_file_wrappers(
    files,
    format,
    cache_path,
    concurrency,
    "read"
  )
  prepare_log(function(log_dir) {
    lines <- c(
      synthetic_log_header(
        format,
        query_result$protocol,
        query_result$metadata,
        "read"
      ),
      log_json_lines(staged$actions)
    )
    writeLines(lines, fs::path(log_dir, log_commit_name), useBytes = TRUE)
    list(
      parquet_paths = if (collect && format == "parquet") {
        plain_snapshot_paths(query_result, staged, spec)
      },
      response_format = format,
      page_count = query_result$page_count,
      file_count = length(query_result$files),
      downloaded = staged$downloaded,
      cache_hits = staged$cache_hits
    )
  })
}

prepare_cdf_query_log <- function(parsed) {
  prepare_log(function(log_dir) {
    write_cdf_log(
      log_dir,
      parsed$protocol,
      parsed$by_version,
      parsed$start_version,
      parsed$end_version
    )
    list(
      start_version = parsed$start_version,
      end_version = parsed$end_version,
      downloaded = parsed$downloaded,
      cache_hits = parsed$cache_hits
    )
  })
}

changes_query <- function(spec, page_token) {
  query <- list(includeHistoricalMetadata = "true")
  if (!is.null(spec$starting_version)) {
    query$startingVersion <- spec$starting_version
  }
  if (!is.null(spec$ending_version)) {
    query$endingVersion <- spec$ending_version
  }
  if (!is.null(spec$starting_timestamp)) {
    query$startingTimestamp <- format_timestamp(spec$starting_timestamp)
  }
  if (!is.null(spec$ending_timestamp)) {
    query$endingTimestamp <- format_timestamp(spec$ending_timestamp)
  }
  if (!is.null(page_token)) {
    query$pageToken <- page_token
  }
  query
}

# Fetch a change data feed and bucket its file actions by commit version, so
# the synthetic log can be written as one commit per version. The returned
# effective bounds come from the versions represented in the response, as in
# the Python Kernel reader.
sharing_query_changes <- function(
  profile,
  auth,
  identifier,
  spec,
  cache_path,
  concurrency
) {
  pages <- collect_pages("changes", function(page_token) {
    req <- sharing_request(
      profile,
      auth,
      c(table_path(identifier), "changes"),
      query = changes_query(spec, page_token)
    )
    req <- httr2::req_headers(
      req,
      `delta-sharing-capabilities` = capability_header(
        "delta",
        for_cdf = TRUE
      )
    )
    query_page(req, "changes")
  })
  parsed <- parse_cdf_actions(
    purrr::list_c(pages),
    spec$starting_version,
    spec$ending_version
  )
  staged <- stage_file_wrappers(
    parsed$files,
    "delta",
    cache_path,
    concurrency,
    "changes"
  )
  list(
    protocol = parsed$protocol,
    by_version = cdf_commits(parsed, staged$actions),
    start_version = parsed$start_version,
    end_version = parsed$end_version,
    downloaded = staged$downloaded,
    cache_hits = staged$cache_hits
  )
}

# EndStreamAction is optional, but servers use it for pagination and failures.
find_next_page_token <- function(actions, operation) {
  action <- purrr::detect(
    actions,
    function(action) !is.null(action$endStreamAction),
    .dir = "backward"
  )
  terminal <- action$endStreamAction
  status <- terminal$httpStatusErrorCode
  message <- terminal$errorMessage
  if (
    is_nonnegative_whole(status) &&
      status >= 400 &&
      !is_scalar_character(message)
  ) {
    message <- paste("HTTP", status)
  }
  if (is_scalar_character(message)) {
    abort(
      "The server ended the query with an error: {message}",
      type = "protocol",
      operation = operation,
      status_code = status
    )
  }
  terminal[["nextPageToken"]]
}

# Validate the entire response before staging any data. Keep the original
# action order so that file actions can be inserted alongside metadata.
parse_cdf_actions <- function(actions, start_version, end_version) {
  # Once the server accepts a bound, it must also be usable as a log version.
  if (!is.null(start_version)) {
    start_version <- cdf_whole_version(start_version, "starting_version")
  }
  if (!is.null(end_version)) {
    end_version <- cdf_whole_version(end_version, "ending_version")
  }
  protocol_action <- purrr::detect(
    actions,
    function(action) !is.null(action$protocol),
    .dir = "backward"
  )
  protocol <- protocol_action$protocol$deltaProtocol %||%
    protocol_action$protocol
  if (is.null(protocol)) {
    abort(
      "The change data feed response did not include a protocol.",
      type = "protocol",
      operation = "changes"
    )
  }
  # Preserve the protocol error class for callers handling missing versions.
  entries <- lapply(actions, function(action) {
    metadata <- action$metaData %||% action$metadata
    if (!is.null(metadata)) {
      # Some servers omit the version of metadata valid at the lower bound.
      version <- metadata$version %||% start_version
      if (is.null(version)) {
        abort(
          "Timestamp-bounded change metadata did not include its version.",
          type = "protocol",
          operation = "changes"
        )
      }
      return(list(
        version = version,
        action = list(metaData = metadata$deltaMetadata %||% metadata)
      ))
    }
    if (!is.null(action$file)) {
      return(list(version = action$file$version, file = action$file))
    }
  })
  entries <- purrr::compact(entries)
  if (length(entries) == 0L) {
    abort(
      "The change data feed response did not include metadata or file actions.",
      type = "protocol",
      operation = "changes"
    )
  }
  if (!purrr::every(entries, \(entry) is_nonnegative_whole(entry$version))) {
    abort(
      "A change data feed action is missing a valid version.",
      type = "protocol",
      operation = "changes"
    )
  }
  versions <- purrr::map_dbl(entries, "version")
  below_start <- !is.null(start_version) && any(versions < start_version)
  above_end <- !is.null(end_version) && any(versions > end_version)
  if (below_start || above_end) {
    abort(
      "The change data feed response contained actions outside the requested range.",
      type = "protocol",
      operation = "changes"
    )
  }
  files <- purrr::map(entries, "file")
  file_indices <- which(!purrr::map_lgl(files, is.null))
  list(
    protocol = protocol,
    versions = versions,
    timestamps = purrr::map(entries, list("file", "timestamp")),
    actions = purrr::map(entries, "action"),
    files = files[file_indices],
    file_indices = file_indices,
    start_version = start_version %||% min(versions),
    end_version = max(versions)
  )
}

cdf_commits <- function(parsed, file_actions) {
  actions <- parsed$actions
  actions[parsed$file_indices] <- file_actions
  groups <- split(seq_along(actions), cdf_version_key(parsed$versions))
  purrr::map(groups, function(indices) {
    list(
      timestamp_ms = purrr::detect(
        parsed$timestamps[indices],
        function(value) !is.null(value),
        .dir = "backward"
      ),
      actions = actions[indices]
    )
  })
}

query_body <- function(spec, page_token) {
  body <- list()
  if (!is.null(spec$predicate)) {
    body$jsonPredicateHints <- encode_json(spec$predicate)
  }
  if (!is.null(spec$limit)) body$limitHint <- spec$limit
  if (!is.null(spec$version)) {
    body$version <- spec$version
  }
  if (!is.null(spec$timestamp)) {
    body$timestamp <- format_timestamp(spec$timestamp)
  }
  if (!is.null(page_token)) body$pageToken <- page_token
  # An empty body must serialize as a JSON object `{}`, not an array `[]`; the
  # server rejects the latter. This is the common case: a plain latest-version
  # snapshot with no options.
  if (length(body) == 0L) {
    return(rlang::set_names(list(), character()))
  }
  body
}

# Build a synthetic log from a parsed query and open a native snapshot stream.
prepare_snapshot_read <- function(
  profile,
  auth,
  identifier,
  spec,
  cache_path,
  batch_size = 65536L,
  concurrency = 4L,
  collect = FALSE
) {
  batch_size <- validate_native_batch_size(batch_size)
  fmt <- resolve_query_format(
    profile,
    auth,
    identifier,
    spec$response_format
  )
  log <- prepare_snapshot_query_log(
    profile,
    auth,
    identifier,
    spec,
    format = fmt,
    cache_path = cache_path,
    concurrency = concurrency,
    collect = collect
  )

  stream <- with_failed_log_cleanup(
    log$root,
    native_snapshot_stream(
      table_location = log$path,
      columns = spec$columns,
      limit = spec$limit,
      batch_size = batch_size
    )
  )
  list(stream = stream, parquet_paths = log$parquet_paths)
}

sharing_changes_stream <- function(
  profile,
  auth,
  identifier,
  spec,
  cache_path,
  batch_size = 65536L,
  concurrency = 4L
) {
  batch_size <- validate_native_batch_size(batch_size)
  parsed <- sharing_query_changes(
    profile,
    auth,
    identifier,
    spec,
    cache_path,
    concurrency
  )
  log <- prepare_cdf_query_log(parsed)

  with_failed_log_cleanup(
    log$root,
    native_cdf_stream(
      table_location = log$path,
      start_version = log$start_version,
      end_version = log$end_version,
      columns = spec$columns,
      batch_size = batch_size
    )
  )
}

# ---- Materializers ---------------------------------------------------------

sharing_stream_to_arrow_reader <- function(stream) {
  arrow::RecordBatchReader$import_from_c(stream)
}

sharing_stream_to_arrow <- function(
  stream,
  parquet_paths = NULL,
  batch_size = 65536L
) {
  force(stream)
  on.exit(release_materializer_stream(stream), add = TRUE)
  reader <- sharing_stream_to_arrow_reader(stream)
  # Import moves stream ownership into the Arrow reader. Closing the original
  # R pointer alone cannot release it after an eager read.
  on.exit(try(reader$Close(), silent = TRUE), add = TRUE)
  with_native_stream_conditions(
    {
      if (length(parquet_paths)) {
        table <- scan_plain_parquet(parquet_paths, reader$schema, batch_size)
        if (!is.null(table)) return(table)
      }
      reader$read_table()
    },
    operation = "read_arrow_stream",
    stream = stream
  )
}

sharing_stream_to_tibble <- function(stream) {
  force(stream)
  on.exit(release_materializer_stream(stream), add = TRUE)
  previous <- options(arrow.int64_downcast = FALSE)
  on.exit(options(previous), add = TRUE)
  reader <- with_native_stream_conditions(
    sharing_stream_to_arrow_reader(stream),
    operation = "read_arrow_stream",
    stream = stream
  )
  # Import moves ownership to the reader. Close it before restoring options,
  # including when reading or conversion fails.
  on.exit(try(reader$Close(), silent = TRUE), add = TRUE, after = FALSE)
  with_native_stream_conditions(
    {
      table <- reader$read_table()
      for (column in table$columns) {
        check_arrow_integer64(column)
      }
      tibble::as_tibble(as.data.frame(table))
    },
    operation = "read_arrow_stream",
    stream = stream
  )
}
