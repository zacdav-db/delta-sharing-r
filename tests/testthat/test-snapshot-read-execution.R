snapshot_identifier <- function() {
  sharing_table_identifier("sales.default.events")
}

snapshot_file_url <- function(name = "part-00000.parquet") {
  local_file_url(fs::path(fixture_table("local-table"), name))
}

snapshot_delta_actions <- function() {
  list(
    list(
      protocol = list(
        deltaProtocol = list(
          minReaderVersion = 3L,
          minWriterVersion = 7L
        )
      )
    ),
    list(
      metaData = list(
        deltaMetadata = list(
          id = "events",
          schemaString = "{\"type\":\"struct\",\"fields\":[]}",
          partitionColumns = list()
        )
      )
    ),
    list(
      file = list(
        id = fixture_file_id(snapshot_file_url()),
        size = as.numeric(fs::file_size(
          local_file_path(snapshot_file_url())
        )),
        deltaSingleAction = list(
          add = list(
            path = snapshot_file_url(),
            size = as.numeric(fs::file_size(
              local_file_path(snapshot_file_url())
            )),
            dataChange = TRUE,
            stats = "{\"numRecords\":10}"
          )
        )
      )
    )
  )
}

test_that("snapshot pages append to one private commit", {
  state <- new.env(parent = emptyenv())
  state$page <- 0L
  mock <- function(req) {
    state$page <- state$page + 1L
    if (state$page == 1L) {
      expect_null(req$body$data$pageToken)
      actions <- c(
        snapshot_delta_actions(),
        list(list(endStreamAction = list(nextPageToken = "page-two")))
      )
    } else {
      expect_equal(req$body$data$pageToken, "page-two")
      actions <- list(list(
        file = list(
          id = fixture_file_id(snapshot_file_url("part-00001.parquet")),
          size = as.numeric(fs::file_size(
            local_file_path(snapshot_file_url("part-00001.parquet"))
          )),
          deltaSingleAction = list(
            add = list(
              path = snapshot_file_url("part-00001.parquet"),
              size = as.numeric(fs::file_size(
                local_file_path(snapshot_file_url("part-00001.parquet"))
              )),
              dataChange = TRUE,
              stats = "{\"numRecords\":7}",
              deletionVector = list(cardinality = 2)
            )
          )
        )
      ))
    }
    httr2::response(200, body = charToRaw(ndjson_body(actions)))
  }
  httr2::local_mocked_responses(mock)
  profile <- test_profile()
  cache <- table_download_cache(profile, snapshot_identifier())
  if (fs::dir_exists(cache)) {
    fs::dir_delete(cache)
  }
  withr::defer(if (fs::dir_exists(cache)) fs::dir_delete(cache))
  log <- prepare_snapshot_query_log(
    profile,
    sharing_auth_context(profile),
    snapshot_identifier(),
    list(
      predicate = NULL,
      limit = NULL,
      version = NULL,
      timestamp = NULL
    ),
    "delta"
  )
  withr::defer(fs::dir_delete(log$root))

  log_dir <- fs::path(log$path, "_delta_log")
  commit <- fs::path(log_dir, log_commit_name)
  lines <- readLines(commit)

  expect_equal(state$page, 2L)
  expect_identical(log$page_count, 2L)
  expect_identical(log$file_count, 2L)
  expect_identical(log$response_format, "delta")
  expect_setequal(fs::path_file(fs::dir_ls(log_dir)), log_commit_name)
  expect_length(lines, 4L)
  expect_equal(jsonlite::fromJSON(lines[[1L]])$protocol$minReaderVersion, 3L)
  expect_equal(
    httr2::url_parse(jsonlite::fromJSON(lines[[3L]])$add$path)$scheme,
    "file"
  )
  expect_equal(
    httr2::url_parse(jsonlite::fromJSON(lines[[4L]])$add$path)$scheme,
    "file"
  )
  expect_equal(length(fs::dir_ls(cache)), 2L)
})

test_that("parquet snapshot pages use the same preparation path", {
  actions <- list(
    list(protocol = list(minReaderVersion = 1L, minWriterVersion = 2L)),
    list(
      metaData = list(
        id = "events",
        schemaString = "{\"type\":\"struct\",\"fields\":[]}",
        partitionColumns = list()
      )
    ),
    list(
      file = list(
        id = fixture_file_id(snapshot_file_url()),
        url = snapshot_file_url(),
        size = as.numeric(fs::file_size(
          local_file_path(snapshot_file_url())
        )),
        stats = "{\"numRecords\":4}"
      )
    )
  )
  httr2::local_mocked_responses(
    function(req) {
      httr2::response(200, body = charToRaw(ndjson_body(actions)))
    }
  )
  profile <- test_profile()
  log <- prepare_snapshot_query_log(
    profile,
    sharing_auth_context(profile),
    snapshot_identifier(),
    list(
      predicate = NULL,
      limit = NULL,
      version = NULL,
      timestamp = NULL
    ),
    "parquet"
  )
  withr::defer(fs::dir_delete(log$root))

  lines <- readLines(fs::path(log$path, "_delta_log", log_commit_name))
  expect_identical(log$page_count, 1L)
  expect_identical(log$file_count, 1L)
  expect_identical(log$response_format, "parquet")
  expect_equal(
    httr2::url_parse(jsonlite::fromJSON(lines[[3L]])$add$path)$scheme,
    "file"
  )
})

test_that("a malformed later page removes incomplete snapshot staging", {
  roots_before <- as.character(fs::dir_ls(
    fs::path_temp(),
    regexp = paste0("/", log_root_prefix),
    type = "directory",
    fail = FALSE
  ))
  state <- new.env(parent = emptyenv())
  state$page <- 0L
  httr2::local_mocked_responses(function(req) {
    state$page <- state$page + 1L
    if (state$page == 1L) {
      actions <- c(
        snapshot_delta_actions(),
        list(list(endStreamAction = list(nextPageToken = "broken-page")))
      )
      return(httr2::response(
        200,
        body = charToRaw(ndjson_body(actions))
      ))
    }
    httr2::response(200, body = charToRaw("{not-json"))
  })
  profile <- test_profile()

  expect_error(
    prepare_snapshot_query_log(
      profile,
      sharing_auth_context(profile),
      snapshot_identifier(),
      list(
        predicate = NULL,
        limit = NULL,
        version = NULL,
        timestamp = NULL
      ),
      "delta"
    ),
    class = "delta_sharing_protocol_error"
  )

  roots_after <- as.character(fs::dir_ls(
    fs::path_temp(),
    regexp = paste0("/", log_root_prefix),
    type = "directory",
    fail = FALSE
  ))
  expect_setequal(roots_after, roots_before)
})

test_that("malformed file actions cannot silently return a partial snapshot", {
  invalid <- list(
    NULL,
    list(),
    as_json_map(NULL),
    list(version = 2),
    list(deltaSingleAction = list(add = "invalid")),
    list(
      id = "bad-vector",
      deltaSingleAction = list(add = list(path = "a", deletionVector = 1))
    ),
    list(
      deltaSingleAction = list(add = list(path = "a"), cdc = list(path = "b"))
    )
  )
  for (i in seq_along(invalid)) {
    actions <- local_snapshot_actions()
    actions[[length(actions)]] <- list(file = invalid[[i]])
    httr2::local_mocked_responses(list(httr2::response(
      200,
      body = charToRaw(ndjson_body(actions))
    )))
    table <- test_client()$table(paste0("sales.default.incomplete-", i))
    expect_error(
      table$snapshot(response_format = "delta")$to_tibble(),
      class = "delta_sharing_protocol_error"
    )
    expect_length(fs::dir_ls(table$cache_path, all = TRUE), 0L)
  }
})

test_that("a blank continuation page cannot truncate a snapshot", {
  first <- c(
    local_snapshot_actions(),
    list(list(endStreamAction = list(nextPageToken = "second")))
  )
  httr2::local_mocked_responses(list(
    httr2::response(200, body = charToRaw(ndjson_body(first))),
    httr2::response(200, body = charToRaw(" \r\n\t"))
  ))
  table <- test_client()$table("sales.default.blank_page")
  expect_error(
    table$snapshot(response_format = "delta")$to_tibble(),
    "empty action stream",
    class = "delta_sharing_protocol_error"
  )
  expect_length(fs::dir_ls(table$cache_path, all = TRUE), 0L)
})

test_that("inconsistent snapshot versions fail before staging", {
  actions <- local_snapshot_actions()
  first <- c(
    actions[-length(actions)],
    list(list(endStreamAction = list(nextPageToken = "second")))
  )
  response <- function(items, version) {
    httr2::response(
      200,
      headers = list(`delta-table-version` = version),
      body = charToRaw(ndjson_body(items))
    )
  }
  httr2::local_mocked_responses(list(
    response(first, "10"),
    response(actions[length(actions)], "11"),
    response(actions, "11"),
    response(actions, "11")
  ))
  table <- test_client()$table("sales.default.crossed_versions")
  for (version in list(NULL, 10, bit64::as.integer64(10))) {
    expect_error(
      table$snapshot(version = version, response_format = "delta")$to_tibble(),
      class = "delta_sharing_protocol_error"
    )
    expect_length(fs::dir_ls(table$cache_path, all = TRUE), 0L)
  }
})

test_that("snapshot responses require protocol and metadata", {
  httr2::local_mocked_responses(function(req) {
    httr2::response(
      200,
      body = charToRaw(ndjson_body(list(list(
        endStreamAction = list(nextPageToken = "")
      ))))
    )
  })
  profile <- test_profile()

  expect_error(
    prepare_snapshot_query_log(
      profile,
      sharing_auth_context(profile),
      snapshot_identifier(),
      list(
        predicate = NULL,
        limit = NULL,
        version = NULL,
        timestamp = NULL
      ),
      "delta"
    ),
    class = "delta_sharing_protocol_error"
  )
})
