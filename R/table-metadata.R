# Table control-plane queries: version, protocol, metadata, and schema. These
# do not scan rows. Version comes from the `delta-table-version` response
# header; protocol and metadata come from the NDJSON body of the metadata
# endpoint. Returned values are safe projections; storage locations are omitted.

# The `delta-sharing-capabilities` request header. `/metadata` accepts both
# formats and resolves one; `queryTable`/`queryTableChanges` require exactly
# one, so the read path resolves the format first (see resolve_query_format).
#
# Reader features are a delta-format concept: the server rejects them alongside
# a parquet response format, so they are only advertised when delta is possible
# (i.e. not for a resolved parquet query).
capability_header <- function(response_format = "auto", for_cdf = FALSE) {
  formats <- switch(
    response_format,
    delta = "responseformat=delta",
    parquet = "responseformat=parquet",
    "responseformat=delta,parquet"
  )
  if (identical(response_format, "parquet")) {
    return(formats)
  }
  features <- if (for_cdf) {
    "readerfeatures=deletionvectors,columnmapping"
  } else {
    "readerfeatures=deletionvectors,columnmapping,timestampntz"
  }
  paste(
    formats,
    features,
    sep = ";"
  )
}

# Length prefixes keep components containing separators unambiguous.
table_cache_key <- function(identifier) {
  parts <- purrr::map_chr(
    c("share", "schema", "table"),
    function(part) identifier[[part]]
  )
  paste0(nchar(parts, type = "bytes"), ":", parts, collapse = "|")
}

remember_response_format <- function(auth, identifier, response_format) {
  auth$response_format_cache[[table_cache_key(identifier)]] <- response_format
  response_format
}

# Resolve "auto" from the response capabilities header once per table.
resolve_query_format <- function(profile, auth, identifier, requested) {
  if (!identical(requested, "auto")) {
    return(requested)
  }
  cached <- auth$response_format_cache[[table_cache_key(identifier)]]
  if (!is.null(cached)) {
    return(cached)
  }
  resp <- fetch_metadata(profile, auth, identifier)
  # A successful HTTP status can still carry a terminal error. Never cache
  # a format negotiated by a failed request.
  if (httr2::resp_has_body(resp)) parse_ndjson_response(resp, "read")
  caps <- httr2::resp_header(resp, "delta-sharing-capabilities") %||% ""
  delta <- grepl(
    "(^|;)\\s*responseformat\\s*=\\s*delta\\s*(;|$)",
    caps,
    ignore.case = TRUE
  )
  remember_response_format(auth, identifier, if (delta) "delta" else "parquet")
}

table_path <- function(identifier) {
  c(
    "shares",
    identifier$share,
    "schemas",
    identifier$schema,
    "tables",
    identifier$table
  )
}

fetch_metadata <- function(profile, auth, identifier) {
  sharing_request(profile, auth, c(table_path(identifier), "metadata")) |>
    httr2::req_headers(`delta-sharing-capabilities` = capability_header()) |>
    httr2::req_perform()
}

parse_version_header <- function(resp, operation) {
  value <- as.numeric(httr2::resp_header(resp, "delta-table-version"))
  if (!is_nonnegative_whole(value)) {
    abort(
      "The server did not return a valid table version.",
      type = "protocol",
      operation = operation
    )
  }
  value
}

#' @export
print.delta_sharing_protocol <- function(x, ...) {
  cat(sprintf("<Delta Sharing protocol> %s\n", x$response_format))
  cat(sprintf("  reader version: %s\n", x$min_reader_version))
  if (length(x$reader_features) > 0L) {
    cat(
      "  reader features: ",
      paste(x$reader_features, collapse = ", "),
      "\n",
      sep = ""
    )
  }
  invisible(x)
}

#' @export
print.delta_sharing_metadata <- function(x, ...) {
  cat(sprintf("<Delta Sharing metadata> %s\n", x$name))
  cat(sprintf(
    "  table version: %s | response format: %s\n",
    x$table_version,
    x$response_format
  ))
  cat(sprintf("  files: %s | size: %s bytes\n", x$num_files, x$size))
  invisible(x)
}

#' @export
print.delta_sharing_schema <- function(x, ...) {
  fields <- x$fields %||% list()
  field_names <- purrr::map_chr(fields, "name")
  cat(sprintf(
    "<Delta Sharing schema> %d field%s\n",
    length(fields),
    if (length(fields) == 1L) "" else "s"
  ))
  shown <- utils::head(field_names, 10L)
  if (length(shown) > 0L) {
    cat("  ", paste(shown, collapse = ", "), "\n", sep = "")
  }
  remaining <- length(field_names) - length(shown)
  if (remaining > 0L) {
    cat(sprintf("  ... and %d more\n", remaining))
  }
  invisible(x)
}

parse_ndjson_response <- function(resp, operation) {
  actions <- if (httr2::resp_has_body(resp)) {
    parse_ndjson_lines(httr2::resp_body_string(resp), operation)
  }
  if (!length(actions)) {
    abort(
      "The server returned an empty action stream.",
      type = "protocol",
      operation = operation
    )
  }
  list(
    items = actions,
    nextPageToken = find_next_page_token(actions, operation)
  )
}

# All action streams can fail after HTTP headers have been sent. Only query
# responses use the optional cursor, but metadata must check errors too.
find_next_page_token <- function(actions, operation) {
  index <- purrr::detect_index(actions, \(x) !is.null(x[["endStreamAction"]]))
  if (index == 0L) return(NULL)
  terminal <- actions[[index]][["endStreamAction"]]
  status <- terminal[["httpStatusErrorCode"]]
  message <- terminal[["errorMessage"]] %||% ""
  if (
    index != length(actions) ||
      (!is.null(status) && !is_nonnegative_whole(status)) ||
      (!identical(message, "") && !is_scalar_character(message))
  ) {
    abort(
      "The server returned an invalid end-of-stream action.",
      type = "protocol",
      operation = operation
    )
  }
  if (!is.null(status) && status >= 400 && !nzchar(message)) {
    message <- paste("HTTP", status)
  }
  if (nzchar(message)) {
    abort(
      "The server ended the query with an error: {message}",
      type = "protocol",
      operation = operation,
      status_code = status
    )
  }
  terminal[["nextPageToken"]]
}

# Check known envelopes before accessing their fields. Providers can include
# other action types or null placeholders for actions absent from a line.
is_stream_action <- function(action) {
  if (!is_json_object(action)) return(FALSE)
  if (length(action) > 1L && anyDuplicated(names(action))) return(FALSE)
  seen <- FALSE
  for (i in seq_along(action)) {
    key <- names(action)[[i]]
    value <- action[[i]]
    if (
      is.null(value) ||
        !key %in%
          c("protocol", "metaData", "metadata", "file", "endStreamAction")
    ) {
      next
    }
    if (seen || !is_json_object(value)) return(FALSE)
    if (key == "file" && !length(value)) return(FALSE)
    nested <- switch(
      key,
      protocol = value[["deltaProtocol"]],
      metaData = ,
      metadata = value[["deltaMetadata"]]
    )
    if (!is.null(nested) && !is_json_object(nested)) return(FALSE)
    seen <- TRUE
  }
  # Keep forward-compatible actions, but a line of only null placeholders
  # is indistinguishable from a missing file record.
  seen || purrr::some(action, \(value) !is.null(value))
}

# Parse one buffered NDJSON page as a JSON array, ignoring empty lines.
parse_ndjson_lines <- function(text, operation) {
  lines <- strsplit(text, "\n", fixed = TRUE)[[1L]]
  lines <- lines[nzchar(trimws(lines))]
  if (length(lines) == 0L) {
    return(list())
  }
  message <- "The server returned an invalid action line."
  parsed <- parse_protocol_json(
    paste0("[", paste(lines, collapse = ","), "]"),
    message,
    operation
  )
  # A comma between objects on the same line would also parse as an array.
  if (
    length(parsed) != length(lines) || !purrr::every(parsed, is_stream_action)
  ) {
    abort(message, type = "protocol", operation = operation)
  }
  parsed
}

# Match Python's integer conversion for optional protocol version fields.
wire_integer <- function(x) {
  if (is.null(x)) {
    return(NA_integer_)
  }
  as.integer(x)
}

# Combine a protocol string array without coercing values of another type.
wire_character_vector <- function(x) {
  purrr::list_c(as.list(x %||% list()), ptype = character())
}

# Extract protocol and metadata actions from the metadata NDJSON body.
parse_table_actions <- function(resp, operation) {
  actions <- parse_ndjson_response(resp, operation)$items

  protocol <- NULL
  metadata <- NULL
  response_format <- "parquet"
  for (action in actions) {
    p <- action[["protocol"]]
    m <- action[["metaData"]] %||% action[["metadata"]]
    if (!is.null(p)) {
      dp <- p[["deltaProtocol"]]
      if (!is.null(dp)) {
        response_format <- "delta"
        protocol <- list(
          response_format = "delta",
          min_reader_version = wire_integer(dp$minReaderVersion),
          min_writer_version = wire_integer(dp$minWriterVersion),
          reader_features = wire_character_vector(dp$readerFeatures),
          writer_features = wire_character_vector(dp$writerFeatures)
        )
      } else {
        protocol <- list(
          response_format = "parquet",
          min_reader_version = wire_integer(p$minReaderVersion),
          min_writer_version = wire_integer(p$minWriterVersion),
          reader_features = character(0),
          writer_features = character(0)
        )
      }
    } else if (!is.null(m)) {
      envelope <- m[["deltaMetadata"]] %||% m
      if (!is.null(m[["deltaMetadata"]])) response_format <- "delta"
      metadata <- list(
        id = envelope$id %||% NA_character_,
        name = envelope$name %||% NA_character_,
        description = envelope$description %||% NA_character_,
        format = envelope$format,
        schema_string = envelope$schemaString %||% NA_character_,
        partition_columns = wire_character_vector(
          envelope$partitionColumns
        ),
        configuration = envelope$configuration,
        num_files = m$numFiles %||% NA_real_,
        size = m$size %||% NA_real_,
        created_time = envelope$createdTime %||% NA_real_
      )
    }
  }
  if (is.null(protocol) || is.null(metadata)) {
    abort(
      "The metadata response did not include protocol and metadata.",
      type = "protocol",
      operation = operation
    )
  }
  list(
    protocol = protocol,
    metadata = metadata,
    response_format = response_format
  )
}

sharing_table_version <- function(profile, auth, identifier) {
  path <- table_path(identifier)
  req <- sharing_request(profile, auth, path, method = "HEAD")
  # Some servers only implement the newer GET route. Retry only when HEAD
  # is unsupported, preserving authorization and missing-table errors.
  get_version <- function(cnd) {
    sharing_request(profile, auth, c(path, "version")) |>
      httr2::req_perform()
  }
  resp <- tryCatch(
    httr2::req_perform(req),
    httr2_http_405 = get_version,
    httr2_http_501 = get_version
  )
  parse_version_header(resp, "table_version")
}

fetch_table_actions <- function(profile, auth, identifier, operation) {
  resp <- fetch_metadata(profile, auth, identifier)
  parsed <- parse_table_actions(resp, operation)
  if (operation == "table_metadata") {
    parsed$table_version <- parse_version_header(resp, operation)
  }
  remember_response_format(auth, identifier, parsed$response_format)
  parsed
}

sharing_table_protocol <- function(profile, auth, identifier) {
  parsed <- fetch_table_actions(profile, auth, identifier, "table_protocol")
  structure(parsed$protocol, class = c("delta_sharing_protocol", "list"))
}

sharing_table_metadata <- function(profile, auth, identifier) {
  parsed <- fetch_table_actions(profile, auth, identifier, "table_metadata")
  structure(
    c(parsed[c("table_version", "response_format")], parsed$metadata),
    class = c("delta_sharing_metadata", "list")
  )
}

sharing_table_schema <- function(profile, auth, identifier) {
  parsed <- fetch_table_actions(profile, auth, identifier, "table_schema")
  schema_string <- parsed$metadata$schema_string
  if (!is_scalar_character(schema_string)) {
    abort(
      "The table schema is not available.",
      type = "protocol",
      operation = "table_schema"
    )
  }
  schema <- parse_protocol_json(
    schema_string,
    "The table schema is not a valid struct schema.",
    "table_schema"
  )
  if (
    !is_json_object(schema) ||
      !identical(schema[["type"]], "struct") ||
      !is.list(schema[["fields"]]) ||
      !is.null(names(schema$fields)) ||
      !purrr::every(schema$fields, function(field) {
        is_json_object(field) && is_scalar_character(field[["name"]])
      })
  ) {
    abort(
      "The table schema is not a valid struct schema.",
      type = "protocol",
      operation = "table_schema"
    )
  }
  structure(schema, class = c("delta_sharing_schema", "list"))
}
