# bit64 reserves the minimum signed int64 for NA. Check the Arrow values before
# converting them, while their validity bitmap still distinguishes nulls.
# The lazy default creates one scalar per read, only if an INT64 is encountered.
check_arrow_integer64 <- function(
  columns,
  minimum = arrow::Scalar$create("-9223372036854775808")$cast(arrow::int64())
) {
  for (column in columns) {
    check_integer64_column(column, minimum)
  }
  invisible(NULL)
}

check_integer64_column <- function(array, minimum) {
  type <- array$type_id()
  if (type == arrow::Type$INT64) {
    # Arrow can reduce a whole chunked column without allocating a boolean
    # array or crossing the R boundary for each batch.
    found <- arrow::call_function("min", array)
    if (found$Equals(minimum)) {
      abort(
        c(
          "Cannot convert BIGINT -9223372036854775808 to R integer64.",
          "i" = "bit64 reserves that value for NA.",
          "i" = "Use to_arrow() or to_arrow_reader() to retain this value."
        ),
        type = "unsupported",
        operation = "read_arrow_stream",
        feature = "int64_min"
      )
    }
  } else if (type == arrow::Type$STRUCT) {
    # Apply the parent's validity and offsets across all chunks at once.
    for (i in seq_len(array$type$num_fields)) {
      child <- arrow::call_function(
        "struct_field",
        array,
        options = list(indices = i - 1L)
      )
      check_integer64_column(child, minimum)
    }
  } else if (
    type %in%
      c(
        arrow::Type$LIST,
        arrow::Type$LARGE_LIST,
        arrow::Type$FIXED_SIZE_LIST,
        arrow::Type$MAP
      )
  ) {
    # A map has the layout of a list of key/value structs. A view lets the
    # same flatten operation skip null containers without copying their data.
    if (type == arrow::Type$MAP) {
      array <- array$View(arrow::list_of(array$type$value_type))
    }
    # Inspect only entries in the logical slice and in non-null lists.
    check_integer64_column(arrow::call_function("list_flatten", array), minimum)
  }
  invisible(NULL)
}
