# Small value helpers shared across package boundaries.

is_scalar_character <- function(x) {
  is.character(x) && length(x) == 1L && !is.na(x) && nzchar(x)
}

is_nonnegative_whole <- function(x) {
  rlang::is_scalar_integerish(x, finite = TRUE) && x >= 0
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
