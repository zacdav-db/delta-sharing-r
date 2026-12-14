# Small value helpers shared across package boundaries.

is_scalar_character <- function(x) {
  is.character(x) && length(x) == 1L && !is.na(x) && nzchar(x)
}

is_nonnegative_whole <- function(x) {
  rlang::is_scalar_integerish(x, finite = TRUE) && x >= 0
}

# A saved _commit_version can be restored before Arrow or bit64 has loaded.
# Register the conversion method before building URLs or comparing headers.
normalize_read_version <- function(value) {
  if (!inherits(value, "integer64")) return(value)
  if (!requireNamespace("bit64", quietly = TRUE)) {
    abort(
      "Reading {.cls integer64} versions requires the {.pkg bit64} package.",
      type = "unsupported",
      operation = "read",
      feature = "integer64"
    )
  }
  # bit64 warns when a conversion could round the requested version.
  value <- tryCatch(as.double(value), warning = function(cnd) NA_real_)
  if (!is_nonnegative_whole(value)) {
    abort(
      "The {.cls integer64} version is outside the supported range.",
      type = "validation",
      operation = "read"
    )
  }
  value
}

format_timestamp <- function(x) {
  if (is.character(x)) {
    return(x)
  }
  # Round just the fraction. Adding half a microsecond to the full epoch
  # time can move it by a whole microsecond for dates far from 1970.
  x <- as.POSIXct(x, tz = "UTC")
  micros <- round((as.numeric(x) %% 1) * 1e6)
  stamp <- format(x + (micros == 1e6), "%Y-%m-%dT%H:%M:%S", tz = "UTC")
  suffix <- sub("\\.?0+$", "", sprintf(".%06d", micros %% 1e6))
  ifelse(is.na(x), NA_character_, paste0(stamp, suffix, "Z"))
}
