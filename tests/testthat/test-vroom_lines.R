test_that("vroom_lines works with normal files", {
  infile <- vroom_example("mtcars.csv")

  expected <- readLines(infile)

  actual <- vroom_lines(infile)

  expect_equal(length(actual), length(expected))

  expect_equal(head(actual), head(expected))

  expect_equal(tail(actual), tail(expected))

  expect_equal(actual, expected)
})

test_that("vroom_lines works with connections files", {
  infile <- vroom_example("mtcars.csv")

  con <- file(infile)
  expected <- readLines(con)
  close(con)

  actual <- vroom_lines(file(infile))

  expect_equal(length(actual), length(expected))

  expect_equal(head(actual), head(expected))

  expect_equal(tail(actual), tail(expected))

  expect_equal(actual, expected)
})


test_that("vroom_lines works with files with no trailing newline", {
  f <- tempfile()
  on.exit(unlink(f))

  writeBin(charToRaw("foo"), f)
  expect_equal(vroom_lines(f), "foo")

  f2 <- tempfile()
  on.exit(unlink(f2), add = TRUE)

  writeBin(charToRaw("foo\nbar"), f2)
  expect_equal(vroom_lines(f2), c("foo", "bar"))
})

test_that("vroom_lines respects n_max", {
  infile <- vroom_example("mtcars.csv")
  expect_equal(vroom_lines(infile, n_max = 2), readLines(infile, n = 2))
})

test_that("vroom_lines works with empty files", {
  f <- tempfile()
  file.create(f)
  on.exit(unlink(f))

  expect_equal(vroom_lines(f), character())
})

test_that("vroom_lines uses na argument", {
  expect_equal(vroom_lines(I("abc\n123"), progress = FALSE), c("abc", "123"))
  expect_equal(
    vroom_lines(I("abc\n123"), na = "abc", progress = FALSE),
    c(NA_character_, "123")
  )
  expect_equal(
    vroom_lines(I("abc\n123"), na = "123", progress = FALSE),
    c("abc", NA_character_)
  )
  expect_equal(
    vroom_lines(I("abc\n123"), na = c("abc", "123"), progress = FALSE),
    c(NA_character_, NA_character_)
  )
})

test_that("vroom_lines works with files with mixed line endings", {
  expect_equal(
    vroom_lines(I("foo\r\n\nbar\n\r\nbaz\r\n")),
    c("foo", "", "bar", "", "baz")
  )
})

test_that("skip preserves carriage returns within LF-delimited lines (#549)", {
  text <- "001\n002\n\r003\n004\n"
  expected <- c("001", "002", "\r003", "004")
  inputs <- list(
    function() I(text),
    function() rawConnection(charToRaw(text))
  )

  for (input in inputs) {
    for (skip in 0:4) {
      expect_identical(
        vroom_lines(input(), skip = skip),
        tail(expected, length(expected) - skip)
      )
    }

    chunks <- lapply(0:4, function(skip) {
      vroom_lines(input(), skip = skip, n_max = 1)
    })
    expect_identical(unlist(chunks), expected)
  }
})

test_that("skip preserves a final empty LF-delimited line (#549)", {
  text <- I("001\n002\n\r003\n\n")
  expect_identical(vroom_lines(text, skip = 3), "")
  expect_identical(vroom_lines(text, skip = 4), character())
})

test_that("skip_empty_rows keeps nonempty lines that start with CR (#549)", {
  expect_identical(
    vroom_lines(I("001\n\n\r003\n\r\n005\n"), skip = 1, skip_empty_rows = TRUE),
    c("\r003", "005")
  )
})

test_that("skip supports a CR-delimited body after an LF-style preamble", {
  expect_identical(
    vroom_lines(I("preamble\nfirst\rsecond\r\n"), skip = 1),
    c("first", "second")
  )
  expect_identical(
    vroom_lines(I("preamble\r\nfirst\rsecond\r\n"), skip = 1),
    c("first", "second")
  )
  expect_identical(
    vroom_lines(
      rawConnection(charToRaw("preamble\nfirst\rsecond\r")),
      skip = 1
    ),
    c("first", "second")
  )
})

test_that("line ending detection can use LF in the next connection buffer", {
  withr::local_envvar(c(VROOM_CONNECTION_SIZE = "11"))
  continued <- rawConnection(charToRaw("one\n\rtwo\r\nthree\n"))
  expect_identical(vroom_lines(continued, skip = 1), c("\rtwo", "three"))

  complete <- rawConnection(charToRaw("one\na\rbc\r\n"))
  expect_identical(vroom_lines(complete, skip = 1), c("a", "bc"))
})

test_that("a CR body does not change confirmed skip offsets", {
  text <- I("metadata\nfoo\rbar\nalpha\rbeta\r\n")
  expect_identical(vroom_lines(text, skip = 2), c("alpha", "beta"))
})
