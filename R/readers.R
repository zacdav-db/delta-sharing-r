# Reader objects returned by SharingTable$snapshot() / $changes(). Query options
# are fixed at construction. Each materializer call reads a new snapshot or
# change range and opens its own stream.
# SharingReader holds that shared behaviour; the subclasses differ only in how
# they validate options and open the native stream.

# Check projection shape before requests; Kernel still resolves schema names.
validate_read_columns <- function(columns, operation) {
  if (is.null(columns)) {
    return(invisible(NULL))
  }
  if (
    !is.character(columns) ||
      length(columns) == 0L ||
      anyNA(columns) ||
      !all(nzchar(columns))
  ) {
    abort(
      "{.arg columns} must be NULL or a character vector of non-empty names.",
      type = "validation",
      operation = operation
    )
  }
  if (anyDuplicated(tolower(columns))) {
    abort(
      "{.arg columns} must not contain duplicate Delta column names (ignoring case).",
      type = "validation",
      operation = operation
    )
  }
  invisible(NULL)
}

#' Read results as R or Arrow objects
#'
#' @description
#' [SharingSnapshot] and [SharingChanges] both provide these methods. Each
#' call starts a fresh read. Use `to_tibble()` or `to_data_frame()` for R
#' analysis, `to_arrow()` for an in-memory Arrow table, or `to_arrow_reader()`
#' to consume batches after the files have been downloaded.
SharingReader <- R6Class(
  "SharingReader",
  cloneable = FALSE,
  public = list(
    # pkgdown links inherited methods without the class name in the anchor.
    #' @description <a id="method-to_arrow"></a>
    #'   Materialize as an Arrow table.
    #' @param batch_size Rows per batch.
    #' @return An `arrow::Table`.
    to_arrow = function(batch_size = 65536L) {
      private$collect_arrow(batch_size)
    },

    #' @description <a id="method-to_arrow_reader"></a>
    #'   Expose a lazy Arrow record batch reader.
    #'   Consume it or call `Close()` when reading it directly. Once passed
    #'   to a scanner such as DuckDB, let Arrow manage its lifetime rather
    #'   than closing the underlying stream while it may still be in use.
    #' @param batch_size Rows per batch.
    #' @return An `arrow::RecordBatchReader`.
    to_arrow_reader = function(batch_size = 65536L) {
      sharing_stream_to_arrow_reader(
        self$to_arrow_stream(batch_size = batch_size)
      )
    },

    #' @description <a id="method-to_tibble"></a>
    #'   Return a tibble. BIGINT columns use `bit64::integer64` even for
    #'   small values, empty results and nested columns. Decimal columns
    #'   become doubles.
    #'
    #'   The `bit64` package reserves `-9223372036854775808` for `NA`. If this
    #'   value occurs in the data, conversion fails. Use `to_arrow()` or
    #'   `to_arrow_reader()` to keep the value.
    #' @param batch_size Rows per batch.
    #' @return A `tibble::tbl_df`.
    to_tibble = function(batch_size = 65536L) {
      sharing_stream_to_tibble(
        self$to_arrow_stream(batch_size = batch_size)
      )
    },

    #' @description <a id="method-to_data_frame"></a>
    #'   Materialize as a base data frame by dropping the tibble
    #'   class from `to_tibble()`.
    #' @param batch_size Rows per batch.
    #' @return A data frame.
    to_data_frame = function(batch_size = 65536L) {
      as.data.frame(
        self$to_tibble(batch_size = batch_size)
      )
    },

    #' @description <a id="method-to_arrow_stream"></a>
    #'   Materialize as a lazy Arrow C stream.
    #' @param batch_size Rows per batch (1..1,000,000; default 65,536).
    #' @return A `nanoarrow_array_stream`.
    to_arrow_stream = function(batch_size = 65536L) {
      private$open_stream(batch_size)
    },

    #' @description <a id="method-print"></a>
    #'   Print the reader.
    #' @param ... Ignored.
    print = function(...) {
      id <- private$identifier
      cat(sprintf(
        "<%s> %s.%s.%s\n",
        class(self)[[1]],
        id$share,
        id$schema,
        id$table
      ))
      spec <- private$spec
      read <- if (inherits(self, "SharingSnapshot")) {
        read <- "latest snapshot"
        if (!is.null(spec$version)) {
          read <- paste("version", spec$version)
        }
        if (!is.null(spec$timestamp)) {
          read <- paste("at", format_timestamp(spec$timestamp))
        }
        read
      } else {
        start <- if (is.null(spec$starting_version)) {
          format_timestamp(spec$starting_timestamp %||% "?")
        } else {
          spec$starting_version
        }
        end <- if (is.null(spec$ending_version)) {
          format_timestamp(spec$ending_timestamp %||% "latest")
        } else {
          spec$ending_version
        }
        paste("changes", start, "to", end)
      }
      details <- c(
        read,
        if (!is.null(spec$columns)) {
          paste(
            length(spec$columns),
            if (length(spec$columns) == 1L) "column" else "columns"
          )
        },
        if (!is.null(spec$limit)) paste0("limit ", spec$limit)
      )
      cat("  ", paste(details, collapse = " | "), "\n", sep = "")
      invisible(self)
    }
  ),
  private = list(
    profile = NULL,
    auth = NULL,
    identifier = NULL,
    spec = NULL,
    cache_path = NULL,
    concurrency = NULL,
    collect_arrow = function(batch_size) {
      sharing_stream_to_arrow(self$to_arrow_stream(batch_size = batch_size))
    },
    open_stream = function(batch_size) {
      stop(
        "`open_stream()` must be implemented by a SharingReader subclass.",
        call. = FALSE
      )
    }
  )
)

#' Delta Sharing snapshot reader
#'
#' @description
#' Use `table$snapshot()` to configure a snapshot read. Set `version` or
#' `timestamp` to read a specific snapshot. Otherwise each read queries the
#' latest version. See [SharingReader] for the available result formats.
#'
#' @export
SharingSnapshot <- R6Class(
  "SharingSnapshot",
  inherit = SharingReader,
  cloneable = FALSE,
  public = list(
    #' @description Create a snapshot reader. Prefer `SharingTable$snapshot()`.
    #' @param profile,auth,identifier Internal client state.
    #' @param version,timestamp A version or timestamp for time travel.
    #' @param columns,limit,predicate,response_format Read options described
    #'   in [SharingTable]'s `snapshot()` method.
    #' @param cache_path,concurrency Internal table execution settings.
    initialize = function(
      profile,
      auth,
      identifier,
      version = NULL,
      timestamp = NULL,
      columns = NULL,
      limit = NULL,
      predicate = NULL,
      response_format = "auto",
      cache_path,
      concurrency
    ) {
      if (!is.null(limit) && !is_nonnegative_whole(limit)) {
        abort(
          "{.arg limit} must be a non-negative whole number.",
          type = "validation",
          operation = "snapshot"
        )
      }
      validate_read_columns(columns, "snapshot")
      if (!is.null(predicate) && !is.list(predicate)) {
        abort(
          "{.arg predicate} must be a list.",
          type = "validation",
          operation = "snapshot"
        )
      }
      private$profile <- profile
      private$auth <- auth
      private$identifier <- identifier
      private$cache_path <- cache_path
      private$concurrency <- concurrency
      private$spec <- list(
        version = normalize_read_version(version),
        timestamp = timestamp,
        columns = columns,
        limit = limit,
        predicate = predicate,
        response_format = rlang::arg_match0(
          response_format,
          c("auto", "delta", "parquet")
        )
      )
      invisible(self)
    }
  ),
  private = list(
    collect_arrow = function(batch_size) {
      read <- private$prepare_snapshot(batch_size, collect = TRUE)
      sharing_stream_to_arrow(read$stream, read$parquet_paths, batch_size)
    },
    open_stream = function(batch_size) {
      private$prepare_snapshot(batch_size)$stream
    },
    prepare_snapshot = function(batch_size, collect = FALSE) {
      prepare_snapshot_read(
        private$profile,
        private$auth,
        private$identifier,
        private$spec,
        private$cache_path,
        batch_size = batch_size,
        concurrency = private$concurrency,
        collect = collect
      )
    }
  )
)

#' Delta Sharing change data feed reader
#'
#' @description
#' Use `table$changes()` to read an inclusive range of changes. The server
#' validates the supplied bounds. See [SharingReader] for result formats.
#'
#' To read `_commit_timestamp`, the server must supply a timestamp for each
#' commit with files. If these times are missing, use `columns` to select
#' other fields.
#'
#' @export
SharingChanges <- R6Class(
  "SharingChanges",
  inherit = SharingReader,
  cloneable = FALSE,
  public = list(
    #' @description Create a changes reader. Prefer `SharingTable$changes()`.
    #' @param profile,auth,identifier Internal client state.
    #' @param starting_version,ending_version Inclusive version bounds.
    #' @param starting_timestamp,ending_timestamp Inclusive timestamp bounds.
    #' @param columns Column names to return. See [SharingTable]'s `changes()`
    #'   method for details.
    #' @param cache_path,concurrency Internal table execution settings.
    initialize = function(
      profile,
      auth,
      identifier,
      starting_version = NULL,
      ending_version = NULL,
      starting_timestamp = NULL,
      ending_timestamp = NULL,
      columns = NULL,
      cache_path,
      concurrency
    ) {
      validate_read_columns(columns, "changes")
      private$profile <- profile
      private$auth <- auth
      private$identifier <- identifier
      private$cache_path <- cache_path
      private$concurrency <- concurrency
      private$spec <- list(
        starting_version = normalize_read_version(starting_version),
        ending_version = normalize_read_version(ending_version),
        starting_timestamp = starting_timestamp,
        ending_timestamp = ending_timestamp,
        columns = columns
      )
      invisible(self)
    }
  ),
  private = list(
    open_stream = function(batch_size) {
      sharing_changes_stream(
        private$profile,
        private$auth,
        private$identifier,
        private$spec,
        private$cache_path,
        batch_size = batch_size,
        concurrency = private$concurrency
      )
    }
  )
)
