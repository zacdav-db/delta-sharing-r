test_that("eager Parquet snapshots match Kernel before and after cache reuse", {
  skip_if_not(arrow::arrow_with_dataset() && arrow::arrow_with_parquet())
  dir <- withr::local_tempdir()
  paths <- fs::path(dir, c("z.parquet", "a.parquet"))
  for (i in seq_along(paths)) {
    data <- arrow::arrow_table(id = c(i, NA_integer_), label = c("\u00e9", NA))
    data <- data$ReplaceSchemaMetadata(list(writer = "parquet-fixture"))
    arrow::write_parquet(data, paths[[i]])
  }

  fields <- list(
    list(
      name = "id",
      type = "integer",
      nullable = TRUE,
      metadata = as_json_map(NULL)
    ),
    list(
      name = "label",
      type = "string",
      nullable = TRUE,
      metadata = as_json_map(NULL)
    )
  )
  metadata <- list(
    id = "plain",
    schemaString = as.character(jsonlite::toJSON(
      list(type = "struct", fields = fields),
      auto_unbox = TRUE
    )),
    partitionColumns = list()
  )
  file_action <- function(path) {
    list(
      file = list(
        id = fixture_file_id(path),
        url = local_file_url(path),
        size = as.numeric(fs::file_size(path))
      )
    )
  }
  files <- purrr::map(paths, file_action)
  queries <- 0L
  httr2::local_mocked_responses(function(req) {
    queries <<- queries + 1L
    actions <- c(
      list(
        list(protocol = list(minReaderVersion = 1L)),
        list(metaData = metadata)
      ),
      files
    )
    httr2::response(200, body = charToRaw(ndjson_body(actions)))
  })
  tbl <- test_client()$table("sales.default.plain-parquet")
  withr::defer(fs::dir_delete(tbl$cache_path))
  snap <- tbl$snapshot(response_format = "parquet")
  scan <- scan_plain_parquet
  prepare <- prepare_log
  roots <- character()
  used <- logical()
  testthat::local_mocked_bindings(
    prepare_log = function(write) {
      log <- prepare(write)
      roots <<- c(roots, log$root)
      log
    },
    scan_plain_parquet = function(...) {
      result <- scan(...)
      used <<- c(used, !is.null(result))
      result
    }
  )
  first <- snap$to_arrow(batch_size = 1L)
  expect_false(fs::dir_exists(roots[[1L]]))
  reader <- snap$to_arrow_reader(batch_size = 1L)
  withr::defer(reader$Close())
  expect_true(first$schema$Equals(reader$schema, check_metadata = TRUE))
  expect_true(first$Equals(reader$read_table()))
  expect_true(all(purrr::map_int(first$id$chunks, length) == 1L))
  fs::file_delete(paths)
  expect_true(snap$to_arrow()$Equals(first))
  expect_identical(used, c(TRUE, TRUE))
  expect_identical(queries, 3L)

  # The next manifest replaces only the second file with an older schema.
  # Inferring the whole dataset from its first footer could hide this change.
  older <- fs::path(dir, "older.parquet")
  arrow::write_parquet(arrow::arrow_table(id = 9L), older)
  files[[2]] <- file_action(older)
  evolved <- snap$to_arrow()
  reference <- snap$to_arrow_reader()
  withr::defer(reference$Close())
  expect_true(evolved$Equals(reference$read_table()))
  expect_identical(as.vector(evolved$label), c("\u00e9", NA, NA))
  expect_identical(used, c(TRUE, TRUE, FALSE))

  # The value of this column lives in the manifest, not in either footer.
  metadata$partitionColumns <- list("label")
  files[[1]]$file$partitionValues <- list(label = "west")
  files[[2]]$file$partitionValues <- list(label = "east")
  expect_identical(as.vector(snap$to_arrow()$label), c("west", "west", "east"))
  expect_identical(used, c(TRUE, TRUE, FALSE))

  # A corrupt replacement must surface the native scan failure after fallback.
  metadata$partitionColumns <- list()
  files[[1]]$file$partitionValues <- NULL
  broken <- fs::path(dir, "broken.parquet")
  writeBin(charToRaw("invalid"), broken)
  files[[2]] <- file_action(broken)
  expect_error(snap$to_arrow(), "Delta Kernel data scan failed", fixed = TRUE)
  expect_identical(used, c(TRUE, TRUE, FALSE, FALSE))
  expect_false(any(fs::dir_exists(roots)))
})

test_that("reads requiring Delta semantics keep their Kernel plan", {
  action <- list(add = list(path = local_file_url(tempfile())))
  query <- list(protocol = list(minReaderVersion = 1L), metadata = list())
  other <- list(add = list(path = local_file_url(tempfile())))
  paths <- function(q = query, a = list(action, other), spec = list()) {
    targets <- unique(purrr::map_chr(a, function(x) x$add$path))
    plain_snapshot_paths(q, list(actions = a, targets = targets), spec)
  }
  expect_length(paths(), 2L)
  expect_null(paths(a = list(action)))
  expect_null(paths(a = list()))
  expect_null(paths(a = list(action, action)))
  expect_null(paths(spec = list(limit = 0)))
  expect_null(paths(spec = list(columns = "id")))
  small <- purrr::map(seq_len(32L), function(i) {
    list(add = list(path = paste0("part-", i), size = 12000L))
  })
  expect_null(paths(a = small))
  small[[1L]]$add$size <- 2^22
  expect_length(paths(a = small), length(small))
  partitioned <- query
  partitioned$metadata$partitionColumns <- list("region")
  expect_null(paths(q = partitioned))
  action$add$partitionValues <- list(region = "east")
  expect_null(paths())
})

test_that("logical types and empty files use the native reader", {
  skip_if_not(arrow::arrow_with_dataset() && arrow::arrow_with_parquet())
  path <- fs::path(withr::local_tempdir(), "data.parquet")
  for (table in list(
    arrow::arrow_table(day = as.Date("2000-01-01")),
    arrow::arrow_table(id = integer())
  )) {
    arrow::write_parquet(table, path)
    expect_null(scan_plain_parquet(path, table$schema, 2L))
  }
})

test_that("a schema mismatch skips the remaining Parquet footers", {
  skip_if_not(arrow::arrow_with_dataset() && arrow::arrow_with_parquet())
  path <- fs::path(withr::local_tempdir(), "mismatch.parquet")
  arrow::write_parquet(arrow::arrow_table(other = 1L), path)
  schema <- arrow::schema(id = arrow::int32())
  opened <- character()
  open <- arrow::ReadableFile$create
  local_mocked_bindings(
    ReadableFile = list(create = function(path) {
      opened <<- c(opened, as.character(path))
      open(path)
    }),
    .package = "arrow"
  )
  expect_null(scan_plain_parquet(rep(path, 3L), schema, 2L))
  expect_identical(opened, as.character(path))
})
