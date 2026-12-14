# Authenticated HTTP against the Delta Sharing REST API, built on httr2.
# The client owns the profile (endpoint) and auth context; this module builds,
# authenticates, retries, and performs requests. HTTP failures retain httr2's
# native condition classes, with provider error messages where available.

# Signed downloads share the retry policy but never receive profile credentials.
base_request <- function(url) {
  agent <- paste0("r-delta-sharing/", getNamespaceVersion("delta.sharing"))
  httr2::request(url) |>
    httr2::req_user_agent(agent) |>
    httr2::req_retry(
      max_tries = 5,
      is_transient = \(resp) {
        httr2::resp_status(resp) %in% c(429, 500, 502, 503, 504)
      }
    )
}

# Avoid running the encoder on every ordinary filename in a large manifest.
encode_path_segments <- function(path) {
  path <- enc2utf8(path)
  escape <- grepl("[^A-Za-z0-9._~-]", path, perl = TRUE)
  path[escape] <- utils::URLencode(
    path[escape],
    reserved = TRUE,
    repeated = TRUE
  )
  path[path == "."] <- "%2E"
  path[path == ".."] <- "%2E%2E"
  path
}

# Append literal segments after setting the query. Rebuilding the query with
# httr2 after appending the path would decode embedded %2F separators.
sharing_request <- function(
  profile,
  auth,
  path,
  method = "GET",
  query = list()
) {
  req <- base_request(profile$endpoint) |>
    httr2::req_url_query(!!!query) |>
    httr2::req_url_path_append(encode_path_segments(path)) |>
    httr2::req_method(method) |>
    # Preserve httr2's native HTTP errors while displaying provider messages.
    httr2::req_error(body = sharing_http_error_body)
  auth$authenticate(req)
}

sharing_http_error_body <- function(resp) {
  # An empty or non-JSON body must not mask the original HTTP status.
  parsed <- tryCatch(
    jsonlite::parse_json(httr2::resp_body_string(resp)),
    error = function(cnd) NULL
  )
  if (is.list(parsed)) {
    if (!is.null(parsed$message)) {
      return(paste(c(parsed$errorCode, parsed$message), collapse = ": "))
    }
    if (length(parsed) == 1L && is.character(parsed[[1]])) {
      return(parsed[[1]])
    }
  }
  NULL
}

# Preserve full numeric precision in both predicate hints and local log files.
encode_json <- function(value, collapse = TRUE) {
  jsonlite::toJSON(
    value,
    auto_unbox = TRUE,
    null = "null",
    digits = NA,
    collapse = collapse
  )
}

# Decode server JSON and translate malformed input to a public protocol error.
parse_protocol_json <- function(json, message, operation) {
  tryCatch(
    jsonlite::parse_json(json),
    error = function(cnd) {
      abort(message, type = "protocol", operation = operation)
    }
  )
}

# With jsonlite simplification disabled, only JSON objects have named fields.
is_json_object <- function(x) {
  is.list(x) && !is.null(names(x))
}

# Decode each page once and reject cycles before sending another request.
collect_pages <- function(operation, fetch) {
  pages <- list()
  seen <- character()
  token <- NULL
  repeat {
    page <- fetch(token)
    pages[[length(pages) + 1L]] <- page[["items"]] %||% list()
    token <- page[["nextPageToken"]]
    if (is.null(token) || identical(token, "")) {
      return(pages)
    }
    if (!is_scalar_character(token) || token %in% seen) {
      abort(
        "The server returned an invalid or repeated page token.",
        type = "protocol",
        operation = operation
      )
    }
    seen[[length(pages)]] <- token
  }
}

sharing_paginate <- function(profile, auth, path, operation) {
  pages <- collect_pages(operation, function(token) {
    req <- sharing_request(
      profile,
      auth,
      path,
      query = list(maxResults = 500L, pageToken = token)
    )
    resp <- httr2::req_perform(req)
    discovery_body(resp, operation)
  })
  purrr::list_flatten(pages)
}

discovery_body <- function(resp, operation) {
  message <- "The server returned an invalid discovery page."
  body <- parse_protocol_json(httr2::resp_body_string(resp), message, operation)
  if (!is_json_object(body)) {
    abort(message, type = "protocol", operation = operation)
  }
  items <- body[["items"]] %||% list()
  if (
    !is.list(items) ||
      !is.null(names(items)) ||
      !purrr::every(items, is_json_object)
  ) {
    abort(message, type = "protocol", operation = operation)
  }
  body
}
