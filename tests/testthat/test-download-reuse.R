local_mock_download_bodies <- function(.env = parent.frame()) {
  perform <- httr2::req_perform_parallel
  state <- new.env(parent = emptyenv())
  state$failed_bodies <- 0L
  # httr2's mocked queue returns response bodies without writing `paths`.
  # Supply that transport side effect while retaining the real queue's error
  # handling and response ordering.
  testthat::local_mocked_bindings(
    req_perform_parallel = function(reqs, paths, ...) {
      responses <- perform(reqs, paths = paths, ...)
      for (i in seq_along(responses)) {
        response <- if (inherits(responses[[i]], "error")) {
          responses[[i]]$resp
        } else {
          responses[[i]]
        }
        if (inherits(response, "httr2_response")) {
          writeBin(httr2::resp_body_raw(response), paths[[i]])
          if (inherits(responses[[i]], "error")) {
            state$failed_bodies <- state$failed_bodies + 1L
          }
        }
      }
      responses
    },
    .package = "httr2",
    .env = .env
  )
  state
}

test_that("completed HTTP assets survive a sibling failure and are reused", {
  transport <- local_mock_download_bodies()
  cache <- withr::local_tempdir()
  state <- new.env(parent = emptyenv())
  state$attempts <- c(good = 0L, bad = 0L, pending = 0L)
  httr2::local_mocked_responses(function(req) {
    name <- fs::path_file(httr2::url_parse(req$url)$path)
    state$attempts[[name]] <- state$attempts[[name]] + 1L
    status <- if (name == "bad" && state$attempts[[name]] == 1L) 403L else 200L
    # The failed response deliberately has the expected byte count.
    httr2::response(status, body = charToRaw("data"))
  })
  assets <- purrr::map(names(state$attempts), function(name) {
    staged_asset("data", name, paste0("https://storage.example.test/", name), 4)
  })
  expect_error(ensure_staged_assets(assets, cache, 1L), class = "httr2_error")
  expect_identical(state$attempts, c(good = 1L, bad = 1L, pending = 0L))
  expect_equal(transport$failed_bodies, 1L)
  expect_true(fs::file_exists(fs::path(cache, assets[[1]]$name)))
  expect_false(fs::file_exists(fs::path(cache, assets[[2]]$name)))
  expect_length(fs::dir_ls(cache, all = TRUE), 1L)

  result <- ensure_staged_assets(assets, cache, 1L)
  expect_identical(state$attempts, c(good = 1L, bad = 2L, pending = 1L))
  expect_equal(result$downloaded, 2L)
  expect_equal(result$cache_hits, 1L)
  expect_length(fs::dir_ls(cache, all = TRUE), 3L)
})

test_that("mixed downloads retain the right paths, sizes and permissions", {
  local_mock_download_bodies()
  cache <- withr::local_tempdir()
  source <- withr::local_tempfile()
  writeBin(charToRaw("local"), source)
  writeBin(charToRaw("hit"), fs::path(cache, "cached.parquet"))
  httr2::local_mocked_responses(function(req) {
    httr2::response(200L, body = charToRaw(basename(req$url)))
  })
  files <- list(
    list(id = "a", url = "https://storage.example.test/one"),
    list(id = "b", url = local_file_url(source)),
    list(id = "cached", url = "https://storage.example.test/unused"),
    list(id = "c", url = "https://storage.example.test/second")
  )
  staged <- stage_file_wrappers(files, "parquet", cache, 2L, "read")
  paths <- purrr::map_chr(staged$actions, \(x) local_file_path(x$add$path))
  expect_equal(staged$downloaded, 3L)
  expect_equal(staged$cache_hits, 1L)
  expect_equal(purrr::map_dbl(staged$actions, c("add", "size")), c(3, 5, 3, 6))
  expect_equal(
    purrr::map_chr(paths, \(path) rawToChar(readBin(path, "raw", 10))),
    c("one", "local", "hit", "second")
  )
  if (.Platform$OS.type != "windows") {
    expect_true(all(file.info(paths[-3L])$mode == as.octmode("0600")))
  }
})

test_that("partial parallel results retain only confirmed successes", {
  cache <- withr::local_tempdir()
  failure <- rlang::error_cnd("httr2_failure", message = "Connection lost")
  assets <- purrr::map(c("failed", "complete", "pending"), function(name) {
    staged_asset("data", name, paste0("https://storage.example.test/", name))
  })
  testthat::local_mocked_bindings(
    req_perform_parallel = function(reqs, paths, ...) {
      # A complete-looking file without a successful response is not reusable.
      purrr::walk(paths, function(path) writeBin(charToRaw("data"), path))
      list(failure, httr2::response(200L), NULL)
    },
    .package = "httr2"
  )

  caught <- tryCatch(ensure_staged_assets(assets, cache, 4L), error = identity)
  expect_identical(caught, failure)
  expect_identical(
    fs::path_file(fs::dir_ls(cache, all = TRUE)),
    "complete.parquet"
  )
})

test_that("interrupted queues retain successes but still report cancellation", {
  cache <- withr::local_tempdir()
  assets <- purrr::map(c("complete", "pending"), function(name) {
    staged_asset("data", name, paste0("https://storage.example.test/", name), 4)
  })
  testthat::local_mocked_bindings(
    req_perform_parallel = function(reqs, paths, ...) {
      purrr::walk(paths, function(path) writeBin(charToRaw("data"), path))
      list(httr2::response(200L), NULL)
    },
    .package = "httr2"
  )

  expect_error(
    ensure_staged_assets(assets, cache, 4L),
    class = "delta_sharing_cancelled"
  )
  expect_identical(
    fs::path_file(fs::dir_ls(cache, all = TRUE)),
    "complete.parquet"
  )
})

test_that("failed HTTP bodies are discarded even without a declared size", {
  transport <- local_mock_download_bodies()
  cache <- withr::local_tempdir()
  httr2::local_mocked_responses(function(req) {
    httr2::response(403L, body = charToRaw("data"))
  })
  asset <- staged_asset(
    "deletion-vector",
    "failed",
    "https://storage.example.test/failed"
  )
  expect_error(
    ensure_staged_assets(list(asset), cache, 1L),
    class = "httr2_error"
  )
  expect_equal(transport$failed_bodies, 1L)
  expect_false(fs::file_exists(fs::path(cache, asset$name)))
  expect_length(fs::dir_ls(cache, all = TRUE), 0L)
})

test_that("valid assets survive a later size validation failure", {
  local_mock_download_bodies()
  for (remote in c(FALSE, TRUE)) {
    cache <- withr::local_tempdir()
    source <- withr::local_tempfile()
    writeBin(charToRaw("data"), source)
    httr2::local_mocked_responses(function(req) {
      httr2::response(200L, body = charToRaw("data"))
    })
    url <- if (remote) "https://storage.example.test/data" else
      local_file_url(source)
    assets <- list(
      staged_asset("data", "complete", url, 4),
      staged_asset("data", "incomplete", url, 5)
    )
    expect_error(
      ensure_staged_assets(assets, cache, 1L),
      class = "delta_sharing_protocol_error"
    )
    expect_true(fs::file_exists(fs::path(cache, assets[[1]]$name)))
    expect_false(fs::file_exists(fs::path(cache, assets[[2]]$name)))
    expect_length(fs::dir_ls(cache, all = TRUE), 1L)
  }
})
