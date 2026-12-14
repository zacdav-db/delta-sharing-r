test_that("HTTP error bodies use provider messages when available", {
  message_response <- httr2::response(
    400,
    headers = list(`content-type` = "application/json"),
    body = charToRaw('{"errorCode":"BAD_REQUEST","message":"invalid query"}')
  )
  scalar_response <- httr2::response(
    400,
    headers = list(`content-type` = "application/json"),
    body = charToRaw('{"detail":"permission denied"}')
  )
  invalid_response <- httr2::response(
    400,
    headers = list(`content-type` = "application/json"),
    body = charToRaw("{not-json")
  )

  expect_equal(
    sharing_http_error_body(message_response),
    "BAD_REQUEST: invalid query"
  )
  expect_equal(sharing_http_error_body(scalar_response), "permission denied")
  expect_null(sharing_http_error_body(invalid_response))
})

test_that("HTTP failures retain httr2's class and provider message", {
  profile <- test_profile()
  request <- sharing_request(
    profile,
    sharing_auth_context(profile),
    "protected"
  )
  httr2::local_mocked_responses(function(req) {
    httr2::response(
      401,
      headers = list(`content-type` = "application/json"),
      body = charToRaw('{"message":"expired"}')
    )
  })

  condition <- expect_error(
    httr2::req_perform(request),
    class = "httr2_http_401"
  )

  expect_identical(condition$status, 401L)
  expect_match(conditionMessage(condition), "expired", fixed = TRUE)
})

test_that("a bodyless HEAD failure retains the HTTP status", {
  httr2::local_mocked_responses(list(httr2::response(404)))
  expect_error(
    test_client()$table("sales.default.missing")$version(),
    class = "httr2_http_404"
  )
})

test_that("table paths encode each literal name as one URL segment", {
  httr2::local_mocked_responses(function(req) {
    expect_identical(
      req$url,
      paste0(
        "https://sharing.example.test/api/shares/a%2Fb/schemas/x%20y/",
        "tables/c%252F%3F%23%2B%C3%A9"
      )
    )
    httr2::response(200, headers = list(`delta-table-version` = "9"))
  })
  table <- test_client()$table("c%2F?#+\u00e9", schema = "x y", share = "a/b")
  expect_equal(table$version(), 9)
})

test_that("protocol JSON is always parsed as text", {
  path <- withr::local_tempfile()
  writeLines('{"items":[{"name":"local"}]}', path)
  response <- httr2::response(200, body = charToRaw(path))
  expect_error(
    discovery_body(response, "list_shares"),
    class = "delta_sharing_protocol_error"
  )
})

test_that("discovery, snapshot and change reads stop on a cycle of page tokens", {
  client <- test_client()
  table <- client$table("sales.default.loop")
  requests <- list(
    list_shares = client$list_shares,
    read = table$snapshot(response_format = "delta")$to_tibble,
    changes = table$changes(starting_version = 1)$to_tibble
  )
  for (operation in names(requests)) {
    responses <- purrr::map(c("a", "b", "a"), function(token) {
      cursor <- list(nextPageToken = token)
      if (operation == "list_shares") {
        httr2::response_json(body = c(list(items = list()), cursor))
      } else {
        httr2::response_json(body = list(endStreamAction = cursor))
      }
    })
    httr2::local_mocked_responses(responses)
    error <- expect_error(
      requests[[operation]](),
      class = "delta_sharing_protocol_error"
    )
    expect_identical(error$operation, operation)
    expect_match(conditionMessage(error), "repeated", fixed = TRUE)
  }
})

test_that("invalid discovery JSON becomes a protocol error", {
  response <- httr2::response(
    200,
    headers = list(`content-type` = "application/json"),
    body = charToRaw("{not-json")
  )

  expect_error(
    discovery_body(response, "list_shares"),
    class = "delta_sharing_protocol_error"
  )
})
