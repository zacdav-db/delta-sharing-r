# Kernel plans the snapshot and supplies its logical schema. Arrow can scan the
# staged files directly only when there are no row or schema transformations.
plain_snapshot_paths <- function(query, staged, spec) {
  actions <- staged$actions
  if (
    length(actions) < 2L ||
      !is.null(spec$columns) ||
      !is.null(spec$limit) ||
      # Staging deduplicates assets. Repeated adds need Kernel reconciliation.
      length(actions) != length(staged$targets) ||
      length(query$metadata$partitionColumns) ||
      length(query$metadata$configuration) ||
      !isTRUE(query$protocol$minReaderVersion == 1L) ||
      purrr::some(actions, function(x) length(x$add$partitionValues) > 0L)
  ) {
    return(NULL)
  }
  # The separate Arrow footer pass dominates a scan of many tiny files.
  # Keep Kernel's single pass for this case. Staging already checked sizes.
  if (
    length(actions) >= 16L &&
      purrr::every(actions, \(x) isTRUE(x$add$size <= 256 * 1024))
  ) {
    return(NULL)
  }
  as.character(staged$targets)
}

scan_plain_parquet <- function(paths, schema, batch_size) {
  types <- purrr::map_chr(schema$fields, function(field) field$type$ToString())
  if (
    anyDuplicated(tolower(schema$names)) ||
      !all(
        types %in%
          c(
            "bool",
            "int8",
            "int16",
            "int32",
            "int64",
            "float",
            "double",
            "string"
          )
      ) ||
      !arrow::arrow_with_dataset() ||
      !arrow::arrow_with_parquet()
  ) {
    return(NULL)
  }
  fields <- schema$WithMetadata(NULL)
  matches_schema <- function(path) {
    input <- arrow::ReadableFile$create(path)
    on.exit(input$close())
    file <- arrow::ParquetFileReader$create(
      input,
      props = props,
      reader_props = reader_props
    )
    file$num_rows > 0 &&
      fields$Equals(file$GetSchema()$WithMetadata(NULL), check_metadata = TRUE)
  }
  # All footers must match. Fall back as soon as one differs.
  # On an Arrow error let the already-open Kernel reader handle this snapshot.
  tryCatch(
    {
      props <- arrow::ParquetArrowReaderProperties$create()
      reader_props <- arrow::ParquetReaderProperties$create()
      if (!purrr::every(paths, matches_schema)) return(NULL)
      dataset <- arrow::open_dataset(
        paths,
        schema = schema,
        partitioning = NULL
      )
      table <- arrow::Scanner$create(dataset, batch_size = batch_size)$ToTable()
      if (table$ValidateFull()) table
    },
    error = function(e) NULL
  )
}
