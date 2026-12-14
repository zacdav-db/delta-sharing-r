test_that("CDF requests include versioned metadata and CDF capabilities", {
  spec <- list(
    starting_version = 1,
    ending_version = 4,
    starting_timestamp = NULL,
    ending_timestamp = NULL
  )
  query <- changes_query(spec, "next")

  expect_equal(query$startingVersion, 1)
  expect_equal(query$endingVersion, 4)
  expect_equal(query$includeHistoricalMetadata, "true")
  expect_equal(query$pageToken, "next")

  capabilities <- capability_header("delta", for_cdf = TRUE)
  expect_match(capabilities, "responseformat=delta", fixed = TRUE)
  expect_match(capabilities, "deletionvectors,columnmapping", fixed = TRUE)
  expect_false(grepl("timestampntz", capabilities, fixed = TRUE))
  expect_false(grepl("includeendstreamaction", capabilities, fixed = TRUE))
})

test_that("CDF requests support open version and timestamp ranges", {
  open_versions <- changes_query(
    list(
      starting_version = 3,
      ending_version = NULL,
      starting_timestamp = NULL,
      ending_timestamp = NULL
    ),
    NULL
  )
  expect_equal(open_versions$startingVersion, 3)
  expect_null(open_versions$endingVersion)

  start <- as.POSIXct("2026-07-01 00:00:00", tz = "UTC")
  end <- as.POSIXct("2026-07-02 00:00:00", tz = "UTC")
  timestamps <- changes_query(
    list(
      starting_version = NULL,
      ending_version = NULL,
      starting_timestamp = start,
      ending_timestamp = end
    ),
    NULL
  )
  expect_equal(timestamps$startingTimestamp, format_timestamp(start))
  expect_equal(timestamps$endingTimestamp, format_timestamp(end))
  expect_null(timestamps$startingVersion)
})

test_that("CDF actions retain versioned metadata and response bounds", {
  actions <- list(
    list(protocol = list(deltaProtocol = list(minReaderVersion = 3))),
    list(metaData = list(deltaMetadata = list(id = "table"))),
    list(
      file = list(
        version = 1,
        timestamp = 1000,
        deltaSingleAction = list(add = list(path = "one.parquet"))
      )
    ),
    list(
      file = list(
        version = 3,
        timestamp = 3000,
        deltaSingleAction = list(cdc = list(path = "three.parquet"))
      )
    ),
    list(
      metaData = list(
        version = 4,
        deltaMetadata = list(id = "table", name = "renamed")
      )
    )
  )

  parsed <- parse_cdf_actions(actions, 1, 4)

  expect_equal(parsed$versions, c(1, 3, 4))
  commits <- cdf_commits(parsed, purrr::map(parsed$files, "deltaSingleAction"))
  expect_length(commits, 3L)
  expect_equal(commits[[1]]$actions[[1]]$metaData$id, "table")
  expect_equal(
    commits[[1]]$actions[[2]]$add$path,
    "one.parquet"
  )
  expect_equal(
    commits[[3]]$actions[[1]]$metaData$name,
    "renamed"
  )
})

test_that("CDF effective end contracts to the last returned version", {
  actions <- list(
    list(protocol = list(deltaProtocol = list(minReaderVersion = 1))),
    list(metaData = list(deltaMetadata = list(id = "table"))),
    list(
      file = list(
        version = 3,
        timestamp = 3000,
        deltaSingleAction = list(add = list(path = "three.parquet"))
      )
    )
  )

  parsed <- parse_cdf_actions(actions, 1, 4)

  expect_equal(parsed$versions, c(1, 3))
})

test_that("CDF groups integer and numeric versions independent of scientific notation", {
  actions <- local_cdf_actions()
  for (i in seq_along(actions)) {
    if (!is.null(actions[[i]]$metaData)) {
      # The server can omit this version, so we use the caller's numeric bound.
      actions[[i]]$metaData$version <- NULL
    }
    if (!is.null(actions[[i]]$file)) {
      actions[[i]]$file$version <- actions[[i]]$file$version + 99999L
    }
  }
  httr2::local_mocked_responses(list(httr2::response(
    200,
    body = charToRaw(ndjson_body(actions))
  )))
  table <- test_client()$table("sales.default.large-versions")
  result <- table$changes(
    starting_version = 1e5,
    ending_version = 100001
  )$to_tibble()

  expect_setequal(as.numeric(result$`_commit_version`), c(100000, 100001))
  expect_setequal(as.numeric(result$`_commit_timestamp`), c(1, 2))
})

test_that("commit versions from a tibble can bound a subsequent read", {
  body <- charToRaw(ndjson_body(local_cdf_actions()))
  httr2::local_mocked_responses(function(req) {
    query <- httr2::url_parse(req$url)$query
    expect_identical(query$startingVersion, "1")
    expect_identical(query$endingVersion, "2")
    httr2::response(200, body = body)
  })
  table <- test_client()$table("sales.default.resume")
  result <- table$changes(starting_version = 1, ending_version = 2)$to_tibble()
  versions <- result$`_commit_version`
  expect_s3_class(versions, "integer64")
  again <- table$changes(
    starting_version = min(versions),
    ending_version = max(versions)
  )$to_tibble()
  expect_identical(again, result)
})

test_that("invalid integer64 versions cannot turn into different requests", {
  table <- test_client()$table("sales.default.integer64-bounds")
  for (value in list(NA_real_, -1, 2^53, c(1, 2))) {
    version <- bit64::as.integer64(value)
    expect_error(
      table$changes(starting_version = version),
      class = "delta_sharing_validation_error"
    )
    expect_error(
      table$snapshot(version = version),
      class = "delta_sharing_validation_error"
    )
  }
})

test_that("CDF preserves exact millisecond timestamps in the Arrow result", {
  actions <- local_cdf_actions()
  timestamps <- c(1728000000001, 1728000000002)
  for (i in seq_along(actions)) {
    file <- actions[[i]]$file
    if (!is.null(file)) {
      actions[[i]]$file$timestamp <- timestamps[[file$version]]
    }
  }
  httr2::local_mocked_responses(list(httr2::response(
    200,
    body = charToRaw(ndjson_body(actions))
  )))
  result <- test_client()$table("sales.default.milliseconds")$changes(
    starting_version = 1,
    ending_version = 2,
    columns = c("_commit_version", "_commit_timestamp")
  )$to_arrow()

  versions <- as.numeric(as.vector(result[[1]]))
  millis <- round(as.numeric(as.vector(result[[2]])) * 1000)
  expect_setequal(versions, 1:2)
  expect_identical(millis, timestamps[versions])
})

test_that("malformed CDF action versions produce protocol errors", {
  for (version in list(NULL, -1, NA_real_, Inf, 1.5, "2", c(1, 2))) {
    actions <- list(
      list(protocol = list(minReaderVersion = 1)),
      list(metaData = list(deltaMetadata = list(id = "table"))),
      list(file = list(version = version, deltaSingleAction = list()))
    )
    expect_error(
      parse_cdf_actions(actions, 0, 2),
      class = "delta_sharing_protocol_error"
    )
  }
})

test_that("CDF never substitutes the time of a read for a missing timestamp", {
  actions <- local_cdf_actions()
  for (i in seq_along(actions)) {
    if (!is.null(actions[[i]]$file)) actions[[i]]$file$timestamp <- NULL
  }
  body <- charToRaw(ndjson_body(actions))
  httr2::local_mocked_responses(function(req) httr2::response(200, body = body))
  table <- test_client()$table("sales.default.no_commit_times")
  for (columns in list(NULL, "_commit_timestamp")) {
    expect_error(
      table$changes(starting_version = 1, columns = columns)$to_arrow(),
      "timestamp",
      class = "delta_sharing_protocol_error"
    )
  }
  expect_length(fs::dir_ls(table$cache_path, all = TRUE), 0L)
  versions <- table$changes(
    starting_version = 1,
    columns = "_commit_version"
  )$to_tibble()
  expect_setequal(as.numeric(versions$`_commit_version`), 1:2)
})

test_that("CDF validates metadata and timestamps before any download", {
  original <- local_cdf_actions()
  table <- test_client()$table("sales.default.invalid_change_metadata")
  for (timestamp in list("bad", -1, 1.25, 9999)) {
    actions <- original
    actions[[3]]$file$timestamp <- timestamp
    httr2::local_mocked_responses(list(httr2::response(
      200,
      body = charToRaw(ndjson_body(actions))
    )))
    expect_error(
      table$changes(starting_version = 1)$to_tibble(),
      "timestamp",
      class = "delta_sharing_protocol_error"
    )
    expect_length(fs::dir_ls(table$cache_path, all = TRUE), 0L)
  }

  httr2::local_mocked_responses(list(httr2::response(
    200,
    body = charToRaw(ndjson_body(original[-2]))
  )))
  expect_error(
    table$changes(starting_version = 1)$to_tibble(),
    "metadata",
    class = "delta_sharing_protocol_error"
  )
  expect_length(fs::dir_ls(table$cache_path, all = TRUE), 0L)
})

test_that("a commit can supply its timestamp on just one file", {
  actions <- local_cdf_actions()
  actions[[3]]$file$timestamp <- NULL
  httr2::local_mocked_responses(list(httr2::response(
    200,
    body = charToRaw(ndjson_body(actions))
  )))
  result <- test_client()$table("sales.default.shared_time")$changes(
    starting_version = 1
  )$to_tibble()
  expect_identical(
    as.numeric(result$`_commit_timestamp`),
    as.numeric(result$`_commit_version`)
  )
})

test_that("CDF response versions define timestamp-bounded log bounds", {
  actions <- list(
    list(protocol = list(deltaProtocol = list(minReaderVersion = 1))),
    list(
      metaData = list(
        version = 2,
        deltaMetadata = list(id = "table")
      )
    ),
    list(
      file = list(
        version = 3,
        timestamp = 3000,
        deltaSingleAction = list(add = list(path = "three.parquet"))
      )
    )
  )

  parsed <- parse_cdf_actions(actions, NULL, NULL)

  expect_equal(parsed$versions, c(2, 3))
})

test_that("timestamp-bounded CDF metadata must identify its version", {
  actions <- list(
    list(protocol = list(deltaProtocol = list(minReaderVersion = 1))),
    list(metaData = list(deltaMetadata = list(id = "table")))
  )

  caught <- tryCatch(
    parse_cdf_actions(actions, NULL, NULL),
    delta_sharing_error = identity
  )
  expect_s3_class(caught, "delta_sharing_protocol_error")
  expect_identical(caught$operation, "changes")
})

test_that("CDF responses cannot widen the requested range", {
  actions <- list(
    list(protocol = list(deltaProtocol = list(minReaderVersion = 1))),
    list(metaData = list(deltaMetadata = list(id = "table"))),
    list(
      file = list(
        version = 5,
        timestamp = 5000,
        deltaSingleAction = list(add = list(path = "five.parquet"))
      )
    )
  )

  expect_error(
    parse_cdf_actions(actions, 1, 4),
    class = "delta_sharing_protocol_error"
  )
})

test_that("an invalid CDF range fails before downloading any files", {
  actions <- local_cdf_actions()
  httr2::local_mocked_responses(list(httr2::response(
    200,
    body = charToRaw(ndjson_body(actions))
  )))
  table <- test_client()$table("sales.default.invalid-range")
  expect_error(
    table$changes(starting_version = 1, ending_version = 1)$to_tibble(),
    class = "delta_sharing_protocol_error"
  )
  expect_length(fs::dir_ls(table$cache_path), 0L)
})

test_that("local CDF commits are compact and retain provider timestamps", {
  protocol <- list(minReaderVersion = 1, minWriterVersion = 2)
  commits <- list(
    list(
      timestamp_ms = 1000,
      actions = list(list(metaData = list(id = "table")))
    ),
    list(
      timestamp_ms = 3000,
      actions = list(list(add = list(path = "three.parquet")))
    )
  )

  log <- prepare_cdf_query_log(list(
    protocol = protocol,
    commits = commits,
    versions = c(1, 3),
    downloaded = 2L,
    cache_hits = 1L
  ))
  withr::defer(fs::dir_delete(log$root))
  log_dir <- fs::path(log$path, "_delta_log")
  entries <- fs::dir_ls(log_dir, type = "file") |>
    fs::path_file() |>
    as.character()

  expect_equal(log$start_version, 1)
  expect_equal(log$end_version, 3)
  expect_equal(log$provider_versions, c(1, 3))
  expect_equal(log$downloaded, 2L)
  expect_equal(log$cache_hits, 1L)
  expect_setequal(entries, cdf_commit_name(0:1))
  expect_equal(
    readLines(fs::path(log_dir, cdf_commit_name(0))),
    c(
      encode_json(list(protocol = protocol)),
      encode_json(list(metaData = list(id = "table")))
    )
  )
  expect_equal(
    readLines(fs::path(log_dir, cdf_commit_name(1))),
    '{"add":{"path":"three.parquet"}}'
  )

  commit_times <- fs::file_info(
    fs::path(log_dir, cdf_commit_name(0:1))
  )
  expect_equal(
    as.numeric(commit_times$modification_time),
    c(1, 3),
    tolerance = 0.01
  )
})

test_that("sparse logs order unsorted actions after the initial protocol", {
  dir <- withr::local_tempdir()
  protocol <- list(minReaderVersion = 1L, minWriterVersion = 2L)
  actions <- list(
    list(protocol = protocol),
    list(file = list(version = 8)),
    list(file = list(version = 3, timestamp = 1234000))
  )
  parsed <- parse_cdf_actions(actions, 0, 8)
  commits <- cdf_commits(
    parsed,
    list(
      list(add = list(path = "last.parquet")),
      list(add = list(path = "first.parquet"))
    )
  )
  write_cdf_log(dir, protocol, commits)
  paths <- fs::path(dir, cdf_commit_name(0:2))
  expect_setequal(list.files(dir), cdf_commit_name(0:2))
  expect_equal(parsed$versions, c(0, 3, 8))
  expect_equal(
    readLines(paths[1]),
    '{"protocol":{"minReaderVersion":1,"minWriterVersion":2}}'
  )
  expect_equal(readLines(paths[2]), '{"add":{"path":"first.parquet"}}')
  expect_equal(as.numeric(file.mtime(paths[2])), 1234, tolerance = 0.01)
  expect_equal(readLines(paths[3]), '{"add":{"path":"last.parquet"}}')
})

test_that("sparse streams expose provider versions in projected Arrow batches", {
  actions <- local_cdf_actions()
  last <- 4294967301
  for (i in seq_along(actions)) {
    if (isTRUE(actions[[i]]$file$version == 2)) {
      actions[[i]]$file$version <- last
    }
  }
  body <- charToRaw(ndjson_body(actions))
  httr2::local_mocked_responses(function(req) httr2::response(200, body = body))
  table <- test_client()$table("tests.default.sparse-versions")
  withr::defer(fs::dir_delete(table$cache_path))
  read <- table$changes(
    starting_version = 1,
    ending_version = last,
    columns = c("_commit_timestamp", "_commit_version", "id")
  )
  reader <- read$to_arrow_reader(batch_size = 1L)
  withr::defer(reader$Close())
  data <- reader$read_table()
  expect_true(data[[2]]$type$Equals(arrow::int64()))
  times <- as.numeric(as.vector(data[[1]]))
  versions <- as.numeric(as.vector(data[[2]]))
  expect_setequal(times, c(1, 2))
  expect_equal(versions, ifelse(times == 1, 1, last))
  expect_identical(
    read$to_tibble(batch_size = 2L)$id,
    table$changes(starting_version = 1, columns = "id")$to_tibble()$id
  )
})

test_that("CDF action buckets require protocol and represented versions", {
  expect_error(
    parse_cdf_actions(
      list(list(metaData = list(deltaMetadata = list(id = "table")))),
      1,
      2
    ),
    class = "delta_sharing_protocol_error"
  )
  expect_error(
    parse_cdf_actions(
      list(list(protocol = list(deltaProtocol = list(minReaderVersion = 1)))),
      1,
      2
    ),
    class = "delta_sharing_protocol_error"
  )
  expect_null(find_next_page_token(list(list(protocol = list())), "changes"))
})

test_that("query pagination follows nested end stream actions", {
  expect_equal(
    find_next_page_token(
      list(list(endStreamAction = list(nextPageToken = "next"))),
      "changes"
    ),
    "next"
  )
  expect_null(find_next_page_token(list(list(protocol = list())), "changes"))
  expect_error(
    find_next_page_token(
      list(list(
        endStreamAction = list(
          errorMessage = "query failed",
          httpStatusErrorCode = 500L
        )
      )),
      "changes"
    ),
    "query failed",
    class = "delta_sharing_protocol_error"
  )
})

test_that("an end stream error status alone stops a query", {
  terminal <- list(httpStatusErrorCode = 503L)
  error <- expect_error(
    find_next_page_token(list(list(endStreamAction = terminal)), "read"),
    class = "delta_sharing_protocol_error"
  )
  expect_identical(error$status_code, 503L)

  success <- list(errorMessage = "", httpStatusErrorCode = 0L)
  expect_null(find_next_page_token(
    list(list(endStreamAction = success)),
    "read"
  ))
})

test_that("malformed or misplaced terminal actions cannot hide a query failure", {
  for (terminal in list(
    list(httpStatusErrorCode = "503"),
    list(errorMessage = list("failed"))
  )) {
    expect_error(
      find_next_page_token(list(list(endStreamAction = terminal)), "changes"),
      class = "delta_sharing_protocol_error"
    )
  }
  expect_error(
    find_next_page_token(
      list(
        list(endStreamAction = list(errorMessage = "failed")),
        list(endStreamAction = list(nextPageToken = "next"))
      ),
      "changes"
    ),
    class = "delta_sharing_protocol_error"
  )
})
