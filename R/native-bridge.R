# Internal native lifecycle and compact Kernel invocation. R completes all
# control-plane and synthetic-log work, then supplies a local table path to the
# Delta Kernel scan.

release_materializer_stream <- function(stream) {
  if (inherits(stream, "nanoarrow_array_stream")) {
    # Cleanup must not replace the consumer error that triggered it.
    try(stream$release(), silent = TRUE)
  }
  invisible(NULL)
}

# Maximum Arrow output batch size (rows) accepted by native scan validation.
MAX_BATCH_SIZE <- 1000000L

# Shared native-scan argument validation. The native functions accept only a
# prepared local table path (or file:// URI); everything else is an R bug or a
# caller error, so all failures are validation conditions.
validate_native_location <- function(table_location) {
  if (!is_scalar_character(table_location)) {
    abort(
      "`table_location` must be one non-empty local path or `file://` URI.",
      type = "validation",
      operation = "read_arrow_stream"
    )
  }
  if (startsWith(table_location, "file://")) {
    return(table_location)
  }
  if (grepl("^[A-Za-z][A-Za-z0-9+.-]*://", table_location)) {
    abort(
      "The native scan accepts only a local path or `file://` URI.",
      type = "validation",
      operation = "read_arrow_stream"
    )
  }
  if (!fs::dir_exists(table_location)) {
    abort(
      "The prepared local table does not exist.",
      type = "validation",
      operation = "read_arrow_stream"
    )
  }
  fs::path_abs(table_location)
}

validate_native_batch_size <- function(batch_size) {
  if (
    !rlang::is_scalar_integerish(batch_size, finite = TRUE) ||
      batch_size < 1 ||
      batch_size > MAX_BATCH_SIZE
  ) {
    abort(
      "{.arg batch_size} must be one whole number between 1 and \
       {MAX_BATCH_SIZE}.",
      type = "validation",
      operation = "read_arrow_stream"
    )
  }
  as.integer(batch_size)
}

cdf_whole_version <- function(value, label) {
  # A previous change read supplies bit64::integer64 commit versions. Convert
  # through its numeric method before inspecting the underlying double.
  if (inherits(value, "integer64")) value <- as.double(value)
  if (!is_nonnegative_whole(value)) {
    abort(
      "{.arg {label}} must be a supported provider version.",
      type = "validation",
      operation = "read_arrow_stream"
    )
  }
  as.double(value)
}

native_stream_interrupt_message <- "delta-sharing stream interrupted"

native_stream_was_interrupted <- function(condition) {
  inherits(condition, "error") &&
    grepl(
      native_stream_interrupt_message,
      conditionMessage(condition),
      fixed = TRUE
    )
}

abort_native_stream_interrupt <- function(operation) {
  abort(
    "The Delta Sharing read was interrupted.",
    type = "cancelled",
    operation = operation
  )
}

with_native_stream_conditions <- function(code, operation, stream = NULL) {
  tryCatch(
    code,
    error = function(condition) {
      release_materializer_stream(stream)
      if (native_stream_was_interrupted(condition)) {
        abort_native_stream_interrupt(operation)
      }
      stop(condition)
    },
    interrupt = function(condition) {
      release_materializer_stream(stream)
      abort_native_stream_interrupt(operation)
    }
  )
}

interruptible_native_stream <- function(stream) {
  class(stream) <- c(
    "delta_sharing_interruptible_stream",
    setdiff(class(stream), "delta_sharing_interruptible_stream")
  )
  stream
}

#' @export
`$.delta_sharing_interruptible_stream` <- function(x, name) {
  method <- NextMethod("$")
  if (!identical(name, "get_next")) {
    return(method)
  }

  function(...) {
    with_native_stream_conditions(
      method(...),
      operation = "read_arrow_stream",
      stream = x
    )
  }
}

native_snapshot_stream <- function(
  table_location,
  columns = NULL,
  limit = NULL,
  batch_size = 65536L,
  private_log = FALSE
) {
  table_location <- validate_native_location(table_location)
  batch_size <- validate_native_batch_size(batch_size)

  stream <- nanoarrow::nanoarrow_allocate_array_stream()
  .Call(
    C_delta_sharing_stream_from_snapshot,
    stream,
    table_location,
    if (private_log) fs::path_real(tempdir()),
    columns,
    limit,
    batch_size
  )
  interruptible_native_stream(stream)
}

native_cdf_stream <- function(
  table_location,
  start_version,
  end_version,
  columns = NULL,
  batch_size = 65536L,
  private_log = FALSE,
  provider_versions = NULL
) {
  table_location <- validate_native_location(table_location)
  batch_size <- validate_native_batch_size(batch_size)
  start_version <- cdf_whole_version(start_version, "start_version")
  end_version <- cdf_whole_version(end_version, "end_version")
  if (end_version < start_version) {
    abort(
      "`end_version` must be greater than or equal to `start_version`.",
      type = "validation",
      operation = "read_arrow_stream"
    )
  }

  stream <- nanoarrow::nanoarrow_allocate_array_stream()
  .Call(
    C_delta_sharing_stream_from_cdf,
    stream,
    table_location,
    if (private_log) fs::path_real(tempdir()),
    columns,
    start_version,
    end_version,
    provider_versions,
    batch_size
  )
  interruptible_native_stream(stream)
}
