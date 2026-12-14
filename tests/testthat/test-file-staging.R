staging_identifier <- function(name = "events") {
  sharing_table_identifier(paste0("sales.default.", name))
}

local_empty_cache <- function(identifier) {
  path <- table_download_cache(test_profile(), identifier)
  if (fs::dir_exists(path)) {
    fs::dir_delete(path)
  }
  fs::dir_create(path, mode = "u=rwx,go=")
  withr::defer(
    if (fs::dir_exists(path)) fs::dir_delete(path),
    envir = parent.frame()
  )
  path
}

staging_snapshot_actions <- function(id, url, size) {
  list(
    list(
      protocol = list(
        deltaProtocol = list(
          minReaderVersion = 1L,
          minWriterVersion = 2L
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
        id = id,
        size = size,
        deltaSingleAction = list(
          add = list(
            path = url,
            size = size,
            dataChange = TRUE
          )
        )
      )
    )
  )
}

snapshot_staging_spec <- function() {
  list(
    predicate = NULL,
    limit = NULL,
    version = NULL,
    timestamp = NULL
  )
}

test_that("table handles create and share their session cache", {
  identifier <- staging_identifier("shared-cache")
  path <- local_empty_cache(identifier)
  client <- test_client()

  first <- client$table("sales.default.shared-cache")
  second <- client$table("sales.default.shared-cache", concurrency = 8)

  expect_true(fs::dir_exists(first$cache_path))
  expect_identical(first$cache_path, second$cache_path)
  expect_identical(first$cache_path, fs::path_real(path))
  expect_error(first$cache_path <- "elsewhere", "read-only")
})

test_that("rotated URLs reuse the server file ID", {
  identifier <- staging_identifier("rotated-urls")
  cache <- local_empty_cache(identifier)
  state <- new.env(parent = emptyenv())
  state$query_count <- 0L
  bytes <- charToRaw("parquet-data")
  source <- withr::local_tempfile(fileext = ".parquet")
  writeBin(bytes, source)
  file_id <- paste(rep("a", 64), collapse = "")

  httr2::local_mocked_responses(function(req) {
    state$query_count <- state$query_count + 1L
    token <- c("first", "rotated")[[state$query_count]]
    actions <- staging_snapshot_actions(
      file_id,
      paste0(local_file_url(source), "?token=", token),
      length(bytes)
    )
    httr2::response(200, body = charToRaw(ndjson_body(actions)))
  })

  profile <- test_profile()
  first <- prepare_snapshot_query_log(
    profile,
    sharing_auth_context(profile),
    identifier,
    snapshot_staging_spec(),
    "delta",
    cache_path = cache
  )
  withr::defer(fs::dir_delete(first$root))
  second <- prepare_snapshot_query_log(
    profile,
    sharing_auth_context(profile),
    identifier,
    snapshot_staging_spec(),
    "delta",
    cache_path = cache
  )
  withr::defer(fs::dir_delete(second$root))

  expect_equal(state$query_count, 2L)
  expect_equal(first$downloaded, 1L)
  expect_equal(first$cache_hits, 0L)
  expect_equal(second$downloaded, 0L)
  expect_equal(second$cache_hits, 1L)
  expect_true(fs::file_exists(fs::path(cache, paste0(file_id, ".parquet"))))
})

test_that("a manually removed cache is recreated on the next read", {
  identifier <- staging_identifier("recreated-cache")
  cache <- local_empty_cache(identifier)
  bytes <- charToRaw("parquet-data")
  source <- withr::local_tempfile(fileext = ".parquet")
  writeBin(bytes, source)
  file_id <- paste(rep("b", 64), collapse = "")
  actions <- staging_snapshot_actions(
    file_id,
    local_file_url(source),
    length(bytes)
  )
  httr2::local_mocked_responses(function(req) {
    httr2::response(200, body = charToRaw(ndjson_body(actions)))
  })

  fs::dir_delete(cache)
  profile <- test_profile()
  log <- prepare_snapshot_query_log(
    profile,
    sharing_auth_context(profile),
    identifier,
    snapshot_staging_spec(),
    "delta",
    cache_path = cache
  )
  withr::defer(fs::dir_delete(log$root))

  expect_true(fs::dir_exists(cache))
  expect_equal(log$downloaded, 1L)
})

test_that("a cached file with the wrong size is downloaded again", {
  identifier <- staging_identifier("wrong-size")
  cache <- local_empty_cache(identifier)
  bytes <- charToRaw("complete-parquet")
  source <- withr::local_tempfile(fileext = ".parquet")
  writeBin(bytes, source)
  file_id <- paste(rep("c", 64), collapse = "")
  cache_path <- fs::path(cache, paste0(file_id, ".parquet"))
  writeBin(charToRaw("short"), cache_path)
  asset <- staged_asset("data", file_id, local_file_url(source), length(bytes))

  result <- ensure_staged_assets(list(asset), cache, concurrency = 4L)

  expect_equal(result$downloaded, 1L)
  expect_equal(as.numeric(fs::file_size(cache_path)), length(bytes))
})

test_that("duplicate IDs use every available size check before reusing a file", {
  cache <- withr::local_tempdir()
  target <- fs::path(cache, "shared.parquet")
  writeBin(charToRaw("old"), target)
  source <- withr::local_tempfile()
  writeBin(charToRaw("replaced"), source)
  asset <- staged_asset("data", "shared", local_file_url(source))
  sized <- asset
  sized$size <- 8L

  result <- ensure_staged_assets(list(asset, sized), cache, 1L)
  expect_equal(result$downloaded, 1L)
  expect_identical(readBin(target, "raw", 8L), charToRaw("replaced"))

  asset$size <- 3L
  expect_error(
    ensure_staged_assets(list(sized, asset), cache, 1L),
    class = "delta_sharing_protocol_error"
  )
})

test_that("download progress shows a total only when all sizes are known", {
  asset <- staged_asset("data", "one", "https://example.test/a", 4)
  unknown <- staged_asset("data", "two", "https://example.test/b")
  expect_match(download_progress(list(asset))$format, "4B total", fixed = TRUE)
  expect_match(
    download_progress(list(asset, unknown))$format,
    "Downloading |",
    fixed = TRUE
  )
})

test_that("staging uses file and deletion-vector IDs directly", {
  identifier <- staging_identifier("deletion-vector")
  cache <- local_empty_cache(identifier)
  data <- withr::local_tempfile(fileext = ".parquet")
  dv <- withr::local_tempfile(fileext = ".bin")
  writeBin(charToRaw("parquet"), data)
  writeBin(charToRaw("deletion-vector"), dv)
  file_id <- paste(rep("d", 64), collapse = "")
  dv_id <- paste(rep("e", 64), collapse = "")
  wrapper <- list(
    id = file_id,
    deletionVectorFileId = dv_id,
    size = as.numeric(fs::file_size(data)),
    deltaSingleAction = list(
      add = list(
        path = local_file_url(data),
        deletionVector = list(
          storageType = "p",
          pathOrInlineDv = local_file_url(dv),
          offset = 1,
          sizeInBytes = as.numeric(fs::file_size(dv)) - 9,
          cardinality = 2
        )
      )
    )
  )

  assets <- plan_staged_file(wrapper, "delta", "read")$assets
  expect_null(assets[[2L]]$size)

  result <- stage_file_wrappers(
    list(wrapper),
    "delta",
    cache,
    concurrency = 4L,
    operation = "read"
  )
  staged <- result$actions[[1L]]$add

  expect_true(fs::file_exists(fs::path(cache, paste0(file_id, ".parquet"))))
  expect_true(fs::file_exists(fs::path(cache, paste0(dv_id, ".bin"))))
  expect_identical(
    local_file_path(staged$path),
    as.character(fs::path_abs(fs::path(cache, paste0(file_id, ".parquet"))))
  )
  expect_identical(
    local_file_path(staged$deletionVector$pathOrInlineDv),
    as.character(fs::path_abs(fs::path(cache, paste0(dv_id, ".bin"))))
  )
})

test_that("a missing server file ID is a protocol error", {
  wrapper <- list(
    size = 1,
    deltaSingleAction = list(add = list(path = "file:///missing"))
  )

  cache <- withr::local_tempdir()
  caught <- tryCatch(
    stage_file_wrappers(list(wrapper), "delta", cache, 1L, "read"),
    delta_sharing_error = identity
  )
  expect_s3_class(caught, "delta_sharing_protocol_error")
  expect_identical(caught$operation, "read")
})

test_that("Parquet snapshots without declared sizes use the downloaded lengths", {
  actions <- purrr::map(local_snapshot_actions(), function(action) {
    if (!is.null(action$protocol)) {
      return(list(protocol = action$protocol$deltaProtocol))
    }
    if (!is.null(action$metaData)) {
      return(list(metaData = action$metaData$deltaMetadata))
    }
    file <- action$file
    list(file = list(id = file$id, url = file$deltaSingleAction$add$path))
  })
  httr2::local_mocked_responses(function(req) {
    httr2::response(200, body = charToRaw(ndjson_body(actions)))
  })
  table <- test_client()$table("sales.default.unknown-size")
  snapshot <- table$snapshot(response_format = "parquet")
  expect_equal(nrow(snapshot$to_tibble()), 7L)
  expect_equal(nrow(snapshot$to_tibble()), 7L)
  expect_length(fs::dir_ls(table$cache_path), 2L)
})

test_that("invalid file metadata cannot evict a previously cached asset", {
  cache <- withr::local_tempdir()
  path <- fs::path(cache, "cached.parquet")
  writeBin(charToRaw("keep"), path)
  for (size in list(-1, NaN, 1.5, c(1, 2))) {
    file <- list(id = "cached", size = size, url = local_file_url(path))
    expect_error(
      stage_file_wrappers(list(file), "parquet", cache, 1L, "read"),
      class = "delta_sharing_protocol_error"
    )
    expect_identical(readBin(path, "raw", 4L), charToRaw("keep"))
  }
})

test_that("a wrapper cannot mask a conflicting or invalid Delta action size", {
  cache <- withr::local_tempdir()
  target <- fs::path(cache, "cached.parquet")
  writeBin(charToRaw("keep"), target)
  for (size in list(5L, -1L, "4", c(4L, 4L))) {
    wrapper <- list(
      id = "cached",
      size = 4L,
      deltaSingleAction = list(
        add = list(path = "file:///missing", size = size)
      )
    )
    expect_error(
      stage_file_wrappers(list(wrapper), "delta", cache, 1L, "read"),
      class = "delta_sharing_protocol_error"
    )
  }
  expect_identical(readBin(target, "raw", 4L), charToRaw("keep"))
})

test_that("an incomplete replacement leaves the previous cache entry intact", {
  cache <- withr::local_tempdir()
  target <- fs::path(cache, "cached.parquet")
  source <- withr::local_tempfile()
  writeBin(charToRaw("original"), target)
  writeBin(charToRaw("short"), source)
  asset <- staged_asset("data", "cached", local_file_url(source), 10L)

  expect_error(
    ensure_staged_assets(list(asset), cache, 1L),
    class = "delta_sharing_protocol_error"
  )
  expect_identical(readBin(target, "raw", 10L), charToRaw("original"))
  expect_length(fs::dir_ls(cache, all = TRUE), 1L)
})

test_that("a directory cannot serve as a cached file or receive a download", {
  cache <- withr::local_tempdir()
  target <- fs::path(cache, "cached.parquet")
  fs::dir_create(target)
  source <- withr::local_tempfile()
  writeBin(charToRaw("data"), source)

  for (size in list(NULL, 4L)) {
    asset <- staged_asset("data", "cached", local_file_url(source), size)
    expect_error(
      ensure_staged_assets(list(asset), cache, 1L),
      class = "delta_sharing_validation_error"
    )
    expect_true(fs::dir_exists(target))
    expect_length(fs::dir_ls(target, all = TRUE), 0L)
  }
})

test_that("staging never follows or replaces symbolic links in the cache", {
  cache <- withr::local_tempdir()
  outside <- withr::local_tempfile()
  writeBin(charToRaw("keep"), outside)
  link <- fs::path(cache, "cached.parquet")
  skip_if_not(suppressWarnings(file.symlink(outside, link)))

  asset <- staged_asset("data", "cached", "file:///unused", size = 4L)
  expect_error(
    ensure_staged_assets(list(asset), cache, 1L),
    class = "delta_sharing_validation_error"
  )
  expect_true(fs::is_link(link))
  expect_identical(readBin(outside, "raw", 4L), charToRaw("keep"))
})

test_that("relative deletion vectors are rejected before staging data", {
  cache <- withr::local_tempdir()
  file <- list(
    id = "file",
    deltaSingleAction = list(
      add = list(
        path = "https://example.test/file",
        deletionVector = list(storageType = "u", pathOrInlineDv = "relative")
      )
    )
  )
  error <- expect_error(
    stage_file_wrappers(list(file), "delta", cache, 1L, "changes"),
    class = "delta_sharing_unsupported_error"
  )
  expect_identical(error$feature, "relative_deletion_vector")
  expect_identical(error$operation, "changes")
  expect_length(fs::dir_ls(cache, all = TRUE), 0L)
})

test_that("file and deletion-vector IDs cannot contain path syntax", {
  root <- withr::local_tempdir()
  cache <- fs::path(root, "cache")
  source <- fs::path(root, "source")
  writeBin(charToRaw("data"), source)
  ids <- c(
    "../outside",
    "..\\outside",
    as.character(fs::path(root, "absolute")),
    "nested/file",
    "nested\\file",
    "file:stream"
  )

  purrr::walk(c("data", "deletion-vector"), function(kind) {
    purrr::walk(ids, function(id) {
      asset <- staged_asset(kind, id, local_file_url(source), size = 4)
      expect_error(
        ensure_staged_assets(list(asset), cache, 4L),
        "path separator or colon",
        class = "delta_sharing_protocol_error"
      )
    })
  })
  expect_length(fs::dir_ls(cache, all = TRUE), 0L)
})

test_that("invalid IDs are rejected before cache files are touched", {
  root <- withr::local_tempdir()
  cache <- fs::path(root, "cache")
  fs::dir_create(cache)
  source <- fs::path(root, "source")
  writeBin(charToRaw("download"), source)
  kept <- fs::path(cache, "kept.parquet")
  outside <- fs::path(root, c("outside.parquet", "outside.bin"))
  sentinel <- charToRaw("keep")
  purrr::walk(c(kept, outside), function(path) writeBin(sentinel, path))

  purrr::walk(c("data", "deletion-vector"), function(kind) {
    # The first asset would replace a short cached file if staging began.
    assets <- list(
      staged_asset("data", "kept", local_file_url(source), size = 8),
      staged_asset(kind, "../outside", local_file_url(source), size = 8)
    )
    expect_error(
      ensure_staged_assets(assets, cache, 4L),
      class = "delta_sharing_protocol_error"
    )
    purrr::walk(c(kept, outside), function(path) {
      expect_identical(readBin(path, "raw", 100), sentinel)
    })
    expect_identical(
      fs::path_file(fs::dir_ls(cache, all = TRUE)),
      "kept.parquet"
    )
  })
})

test_that("ordinary IDs retain their filenames and cache reuse", {
  cache <- withr::local_tempdir()
  source <- withr::local_tempfile()
  writeBin(charToRaw("data"), source)
  ids <- c(
    "591723a8-6a27-4240-a90e-57426f4736d2",
    paste(rep("d", 64), collapse = ""),
    "file_123-abc",
    "part.001"
  )
  assets <- purrr::list_flatten(purrr::map(
    c("data", "deletion-vector"),
    function(kind) {
      purrr::map(
        ids,
        function(id) staged_asset(kind, id, local_file_url(source), 4)
      )
    }
  ))
  first <- ensure_staged_assets(assets, cache, 4L)
  fs::file_delete(source)
  second <- ensure_staged_assets(assets, cache, 4L)

  expect_setequal(
    fs::path_file(fs::dir_ls(cache)),
    c(paste0(ids, ".parquet"), paste0(ids, ".bin"))
  )
  expect_equal(first$downloaded, 8L)
  expect_equal(second$downloaded, 0L)
  expect_equal(second$cache_hits, 8L)
  expect_identical(first$urls, second$urls)
  expect_identical(first$sizes, second$sizes)
  expect_equal(first$sizes, rep(4, 8))
})

test_that("distinct file IDs survive case folding and Unicode normalization", {
  cache <- withr::local_tempdir()
  ids <- c("abc", "ABC", "caf\u00e9", "cafe\u0301")
  assets <- purrr::map2(ids, seq_along(ids), function(id, i) {
    path <- fs::path(cache, paste0("source", i))
    writeBin(as.raw(i), path)
    staged_asset("data", id, local_file_url(path), size = 1)
  })

  first <- ensure_staged_assets(assets, cache, 1L)
  expect_equal(anyDuplicated(tolower(first$targets)), 0L)
  expect_identical(
    purrr::map_int(first$targets, \(p) as.integer(readBin(p, "raw", 1))),
    seq_along(ids)
  )
  for (i in seq_along(ids)) {
    hit <- ensure_staged_assets(assets[i], cache, 1L)
    expect_equal(hit$cache_hits, 1L)
    expect_identical(hit$targets, first$targets[i])
  }
})

test_that("nonportable IDs use distinct paths under an escaped cache directory", {
  cache <- withr::local_tempdir(pattern = "dir #+% ")
  ids <- c("plain", "a %2F+#", "caf\u00e9", "con", strrep("x", 10001L))
  files <- purrr::map2(ids, seq_along(ids), function(id, n) {
    source <- fs::path(cache, paste0("source", n))
    writeBin(raw(n), source)
    list(id = id, url = local_file_url(source))
  })

  staged <- stage_file_wrappers(files, "parquet", cache, 1L, "read")
  urls <- purrr::map_chr(staged$actions, c("add", "path"))
  expect_identical(urls, purrr::map_chr(staged$targets, local_file_url))
  expect_equal(purrr::map_dbl(staged$actions, c("add", "size")), seq_along(ids))
  expect_true(all(fs::file_exists(staged$targets)))
  expect_true(all(fs::path_dir(staged$targets) == fs::path(cache)))
  cached <- stage_file_wrappers(files, "parquet", cache, 1L, "read")
  expect_identical(cached$cache_hits, length(ids))
})

test_that("HTTP failures do not publish partial cache files or credentials", {
  identifier <- staging_identifier("failed-download")
  cache <- local_empty_cache(identifier)
  file_id <- paste(rep("f", 64), collapse = "")
  signed_url <- paste0(
    "https://storage.example.test/missing.parquet",
    "?X-Amz-Credential=secret&X-Amz-Signature=private"
  )
  actions <- staging_snapshot_actions(file_id, signed_url, 100L)
  httr2::local_mocked_responses(function(req) {
    if (grepl("/query", req$url, fixed = TRUE)) {
      return(httr2::response(200, body = charToRaw(ndjson_body(actions))))
    }
    httr2::response(403, body = charToRaw("denied"))
  })
  profile <- test_profile()

  condition <- expect_error(
    prepare_snapshot_query_log(
      profile,
      sharing_auth_context(profile),
      identifier,
      snapshot_staging_spec(),
      "delta",
      cache_path = cache
    ),
    class = "httr2_error"
  )

  expect_false(grepl("secret", conditionMessage(condition), fixed = TRUE))
  expect_false(grepl("private", conditionMessage(condition), fixed = TRUE))
  expect_false(fs::file_exists(fs::path(cache, paste0(file_id, ".parquet"))))
  expect_length(fs::dir_ls(cache, fail = FALSE), 0L)
})

test_that("incomplete downloads are not published", {
  identifier <- staging_identifier("short-download")
  cache <- local_empty_cache(identifier)
  source <- withr::local_tempfile(fileext = ".parquet")
  writeBin(charToRaw("short"), source)
  file_id <- paste(rep("1", 64), collapse = "")
  asset <- staged_asset("data", file_id, local_file_url(source), size = 100)

  expect_error(
    ensure_staged_assets(list(asset), cache, concurrency = 4L),
    class = "delta_sharing_protocol_error"
  )
  expect_false(fs::file_exists(fs::path(cache, paste0(file_id, ".parquet"))))
  expect_length(fs::dir_ls(cache, fail = FALSE), 0L)
})

test_that("indexed staging handles empty file lists", {
  cache <- withr::local_tempdir()
  for (format in c("delta", "parquet")) {
    expect_identical(
      stage_file_wrappers(list(), format, cache, 4L, "read"),
      list(
        targets = character(),
        actions = list(),
        downloaded = 0L,
        cache_hits = 0L
      )
    )
  }
})

test_that("indexed Delta paths preserve actions, duplicates and deletion vectors", {
  cache <- withr::local_tempdir()
  source <- withr::local_tempfile()
  writeBin(charToRaw("data"), source)
  original_action <- list(
    path = local_file_url(source),
    size = 4,
    partitionValues = list(region = "west"),
    stats = '{"numRecords":1}',
    deletionVector = list(
      storageType = "p",
      pathOrInlineDv = local_file_url(source),
      offset = 0,
      sizeInBytes = 4,
      cardinality = 1
    )
  )
  # Repeated data/DV IDs share files; their distinct extensions stay distinct.
  files <- purrr::map(c("add", "remove", "cdc"), function(field) {
    list(
      id = if (field == "cdc") "other" else "shared",
      deletionVectorFileId = "shared",
      size = 4,
      deltaSingleAction = stats::setNames(list(original_action), field)
    )
  })
  files <- c(
    files,
    files[1],
    list(list(
      deltaSingleAction = list(commitInfo = list(operation = "WRITE"))
    ))
  )
  original_files <- files
  asset_names <- c("shared.parquet", "shared.bin", "other.parquet")
  paths <- stats::setNames(
    purrr::map(fs::path(cache, asset_names), local_file_url),
    asset_names
  )
  expected <- purrr::map(files, function(file) {
    action <- file$deltaSingleAction
    if (is.null(action$commitInfo)) {
      field <- names(action)[[1L]]
      action[[field]]$path <- paths[[paste0(file$id, ".parquet")]]
      action[[field]]$deletionVector$pathOrInlineDv <- paths[["shared.bin"]]
    }
    action
  })
  result <- stage_file_wrappers(files, "delta", cache, 4L, "changes")

  expect_identical(result$actions, expected)
  expect_identical(files, original_files)
  expect_equal(result$downloaded, 3L)
  expect_equal(result$cache_hits, 0L)
  expect_setequal(fs::path_file(fs::dir_ls(cache)), asset_names)
  cached <- stage_file_wrappers(files, "delta", cache, 4L, "changes")
  expect_identical(cached$actions, expected)
  expect_equal(cached$downloaded, 0L)
  expect_equal(cached$cache_hits, 3L)
})

test_that("indexed Parquet paths preserve synthesized actions and order", {
  cache <- withr::local_tempdir()
  source <- withr::local_tempfile()
  writeBin(charToRaw("data"), source)
  files <- purrr::map(c("second", "first", "second"), function(id) {
    list(
      id = id,
      url = local_file_url(source),
      size = 4,
      partitionValues = list(region = "east"),
      stats = '{"numRecords":1}'
    )
  })
  asset_names <- c("second.parquet", "first.parquet")
  paths <- stats::setNames(
    purrr::map(fs::path(cache, asset_names), local_file_url),
    asset_names
  )
  expected <- purrr::map(files, function(file) {
    list(
      add = list(
        path = paths[[paste0(file$id, ".parquet")]],
        partitionValues = file$partitionValues,
        size = 4,
        modificationTime = 0L,
        dataChange = TRUE,
        stats = file$stats
      )
    )
  })
  result <- stage_file_wrappers(files, "parquet", cache, 4L, "read")

  expect_identical(result$targets, fs::path(cache, asset_names))
  expect_identical(result$actions, expected)
  expect_equal(result$downloaded, 2L)
  expect_equal(result$cache_hits, 0L)
})
