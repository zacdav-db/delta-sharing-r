# Session-scoped local staging for shared data files.
#
# A table handle creates a deterministic cache directory under R's temporary
# directory. File and deletion-vector IDs identify immutable objects across
# reads. Each read creates only a fresh synthetic Delta log.

hash_cache_value <- function(value) {
  unclass(as.character(openssl::sha256(charToRaw(enc2utf8(value)))))
}

session_cache_root <- function() {
  root <- fs::path_temp(".delta-sharing-cache")
  fs::dir_create(root, mode = "u=rwx,go=")
  fs::path_real(root)
}

table_download_cache <- function(profile, identifier) {
  key <- hash_cache_value(paste(
    profile$endpoint,
    identifier$share,
    identifier$schema,
    identifier$table,
    sep = "\n"
  ))
  path <- fs::path(session_cache_root(), key)
  fs::dir_create(path, mode = "u=rwx,go=")
  fs::path_real(path)
}

# A file record must identify one action. Otherwise Kernel can ignore a
# malformed line and return a plausible but incomplete result.
delta_file_field <- function(action, operation) {
  if (is_json_object(action)) {
    kinds <- c("add", "remove", "cdc", "commitInfo")
    fields <- names(action)
    if (length(fields) > 1L) {
      fields <- fields[fields %in% kinds & !purrr::map_lgl(action, is.null)]
    }
    if (
      length(fields) == 1L &&
        fields %in% kinds &&
        is_json_object(action[[fields]])
    ) {
      return(fields)
    }
  }
  abort(
    "A shared file did not contain a valid Delta action.",
    type = "protocol",
    operation = operation
  )
}

staged_asset <- function(kind, id, url, size = NULL, operation = "read") {
  if (!is_scalar_character(id)) {
    abort(
      "A shared file action did not include its ID.",
      type = "protocol",
      operation = operation
    )
  }
  if (
    !is_scalar_character(url) || (!is.null(size) && !is_nonnegative_whole(size))
  ) {
    abort(
      "A shared file action has an invalid URL or size.",
      type = "protocol",
      operation = operation
    )
  }
  extension <- if (identical(kind, "data")) ".parquet" else ".bin"
  list(url = url, size = size, name = paste0(id, extension))
}

# An action or a later reference may repeat a size already checked by
# staged_asset(). JSON numbers may be represented as integers or doubles.
check_asset_size <- function(expected, size, operation) {
  if (!is_nonnegative_whole(size) || expected != size) {
    abort(
      "The server reported conflicting sizes for one shared file.",
      type = "protocol",
      operation = operation
    )
  }
}

# Normalize the action once and retain its asset names for the local log.
plan_staged_file <- function(file, response_format, operation) {
  action <- synthetic_file_action(file, response_format, operation)
  field <- delta_file_field(action, operation)
  if (field == "commitInfo") {
    return(list(action = action, assets = list()))
  }
  data <- action[[field]]
  dv <- data[["deletionVector"]]
  if (!is.null(dv) && !is_json_object(dv)) {
    abort(
      "A shared file contains an invalid deletion vector.",
      type = "protocol",
      operation = operation
    )
  }
  action_size <- data[["size"]]
  asset <- staged_asset(
    "data",
    file[["id"]],
    data[["path"]],
    file[["size"]] %||% action_size,
    operation
  )
  if (!is.null(action_size) && !identical(asset$size, action_size)) {
    check_asset_size(asset$size, action_size, operation)
  }
  assets <- list(asset)

  if (identical(dv[["storageType"]], "p")) {
    # sizeInBytes describes one bitmap payload, not its containing DV file.
    assets[[2L]] <- staged_asset(
      "deletion-vector",
      file[["deletionVectorFileId"]],
      dv[["pathOrInlineDv"]],
      operation = operation
    )
  } else if (identical(dv[["storageType"]], "u")) {
    abort(
      "A change file used a relative deletion vector that was not signed by the server.",
      type = "unsupported",
      operation = operation,
      feature = "relative_deletion_vector"
    )
  }
  list(action = action, field = field, assets = assets)
}

# Return verified byte counts, with NA for missing or stale files. Reject
# directories since file_move() would treat them as destinations.
staged_asset_sizes <- function(paths, assets) {
  info <- fs::file_info(paths, fail = FALSE, follow = FALSE)
  if (any(info$type != "file", na.rm = TRUE)) {
    abort(
      "A download cache path is occupied by something other than a regular file.",
      type = "validation",
      operation = "read"
    )
  }
  expected <- purrr::map_dbl(assets, "size", .default = NA_real_)
  sizes <- as.numeric(info$size)
  sizes[!is.na(expected) & sizes != expected] <- NA_real_
  sizes
}

local_file_path <- function(url) {
  if (grepl("^file:", url, ignore.case = TRUE)) {
    httr2::url_parse(url)$path
  }
}

local_file_url <- function(path) {
  parsed <- httr2::url_parse("file:///")
  parsed$path <- as.character(fs::path_abs(path))
  httr2::url_build(parsed)
}

download_progress <- function(assets) {
  sizes <- purrr::map_dbl(assets, "size", .default = NA_real_)
  label <- "Downloading"
  if (!anyNA(sizes)) {
    label <- paste0(label, " ", fs::as_fs_bytes(sum(sizes)), "B total")
  }
  list(
    format = paste(
      label,
      "| {cli::pb_current}/{cli::pb_total} files |",
      "{cli::pb_bar} {cli::pb_percent}"
    )
  )
}

# Download beside each target so publishing can use a same-filesystem rename.
download_staged_assets <- function(assets, targets, concurrency) {
  sizes <- numeric(length(assets))
  temporary <- fs::file_temp(
    pattern = rep(".download-", length(assets)),
    tmp_dir = fs::path_dir(targets[[1L]])
  )
  on.exit(fs::file_delete(temporary[fs::file_exists(temporary)]), add = TRUE)

  # An error body can have the expected size. Publish only verified successes,
  # even when the rest of the batch failed or was interrupted.
  publish <- function(index, succeeded) {
    verified <- staged_asset_sizes(temporary[index], assets[index])
    verified[!succeeded] <- NA_real_
    ready <- index[!is.na(verified)]
    if (length(ready)) {
      fs::file_chmod(temporary[ready], "u=rw,go=")
      fs::file_move(temporary[ready], targets[ready])
    }
    verified
  }
  incomplete <- function() {
    abort(
      "A shared data file was incomplete.",
      type = "protocol",
      operation = "read"
    )
  }

  sources <- purrr::map_chr(assets, \(asset) {
    local_file_path(asset$url) %||% NA_character_
  })
  local <- which(!is.na(sources))
  remote <- which(is.na(sources))

  if (length(local)) {
    copied <- file.copy(sources[local], temporary[local], copy.mode = FALSE)
    sizes[local] <- publish(local, copied)
    if (anyNA(sizes[local])) incomplete()
  }

  if (length(remote)) {
    downloads <- assets[remote]
    # Stop the queue on error, but retain completed results before rethrowing.
    responses <- httr2::req_perform_parallel(
      purrr::map(downloads, \(asset) base_request(asset$url)),
      paths = temporary[remote],
      on_error = "return",
      progress = if (interactive()) download_progress(downloads) else FALSE,
      max_active = concurrency
    )
    succeeded <- purrr::map_lgl(responses, inherits, "httr2_response")
    sizes[remote] <- publish(remote, succeeded)

    error <- purrr::detect(responses, inherits, "error")
    if (!is.null(error)) {
      stop(error)
    }
    if (any(succeeded & is.na(sizes[remote]))) {
      incomplete()
    }
    if (!all(succeeded)) {
      abort(
        "The shared file download was interrupted.",
        type = "cancelled",
        operation = "read"
      )
    }
  }

  sizes
}

# Keep ordinary lowercase IDs, including UUIDs and digests, on the fast path.
# Hash other names so case folding, Unicode normalization and Windows device
# names cannot alias distinct files. The '~' prefix is reserved for hashes.
cache_filenames <- function(asset_names) {
  encode <- grepl(
    "[^a-z0-9._-]|^(?:con|prn|aux|nul|com[1-9]|lpt[1-9])\\.",
    asset_names,
    perl = TRUE
  ) |
    nchar(asset_names, type = "bytes") > 255L
  if (any(encode)) {
    asset_names[encode] <- purrr::map_chr(asset_names[encode], function(name) {
      ext <- if (endsWith(name, ".bin")) ".bin" else ".parquet"
      paste0("~", hash_cache_value(name), ext)
    })
  }
  asset_names
}

# Reuse complete assets and download only the missing or invalid ones.
ensure_staged_assets <- function(assets, cache_path, concurrency) {
  fs::dir_create(cache_path, mode = "u=rwx,go=")
  if (length(assets) == 0L) {
    return(list(
      targets = character(),
      urls = character(),
      sizes = numeric(),
      downloaded = 0L,
      cache_hits = 0L
    ))
  }

  asset_names <- purrr::map_chr(assets, "name")
  # Shared file IDs are filenames, not paths.
  if (any(grepl("[/\\\\:]", asset_names))) {
    abort(
      "A shared file ID contains a path separator or colon.",
      type = "protocol",
      operation = "read"
    )
  }

  # An immutable asset may appear in several commits. A size supplied by
  # any reference applies to all of them, even if the first one omits it.
  first <- match(asset_names, asset_names)
  keep <- first == seq_along(assets)
  for (i in which(!keep)) {
    size <- assets[[i]]$size
    if (is.null(size)) next
    index <- first[[i]]
    expected <- assets[[index]]$size
    if (is.null(expected)) {
      assets[[index]]$size <- size
    } else {
      check_asset_size(expected, size, "read")
    }
  }
  assets <- assets[keep]
  asset_names <- asset_names[keep]
  filenames <- cache_filenames(asset_names)
  targets <- fs::path(cache_path, filenames)
  sizes <- staged_asset_sizes(targets, assets)
  missing <- is.na(sizes)

  # Replace a stale file only when its new copy has passed verification.
  if (any(missing)) {
    sizes[missing] <- download_staged_assets(
      assets[missing],
      targets[missing],
      concurrency
    )
  }

  # Every target shares the same directory. Build its URL only once.
  root <- sub("/$", "", local_file_url(cache_path))
  urls <- paste0(root, "/", filenames)
  # Map every reference back to its deduplicated target in the original order.
  # Raw IDs need never become R variable names, which have a size limit.
  index <- cumsum(keep)[first]
  list(
    targets = targets,
    urls = urls[index],
    sizes = sizes[index],
    downloaded = sum(missing),
    cache_hits = sum(!missing)
  )
}

# Stage every asset, then return the original actions with local file URLs.
stage_file_wrappers <- function(
  files,
  response_format,
  cache_path,
  concurrency,
  operation
) {
  # Keep validation errors catchable by their Delta Sharing condition class.
  plans <- lapply(files, plan_staged_file, response_format, operation)
  groups <- purrr::map(plans, "assets")
  staged <- ensure_staged_assets(
    purrr::list_flatten(groups),
    cache_path,
    concurrency
  )
  # A file's data asset comes first, followed by its optional deletion vector.
  counts <- lengths(groups)
  starts <- cumsum(counts) - counts + 1L
  actions <- purrr::map2(plans, starts, function(plan, start) {
    if (is.null(plan$field)) {
      return(plan$action)
    }
    entry <- plan$action[[plan$field]]
    entry$path <- staged$urls[[start]]
    if (plan$field == "add" && is.null(entry[["size"]])) {
      entry$size <- staged$sizes[[start]]
    }
    if (length(plan$assets) == 2L) {
      entry$deletionVector$pathOrInlineDv <- staged$urls[[start + 1L]]
    }
    plan$action[[plan$field]] <- entry
    plan$action
  })
  list(
    targets = staged$targets,
    actions = actions,
    downloaded = staged$downloaded,
    cache_hits = staged$cache_hits
  )
}
