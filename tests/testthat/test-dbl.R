test_that("Large exponents can parse", {
  res <- vroom(
    I("1e-63,1e-64\n"),
    delim = ",",
    col_types = "dd",
    col_names = FALSE
  )
  expect_equal(res[[1]], 1e-63)
  expect_equal(res[[2]], 1e-64)
})

test_that("Doubles parse correctly with comma as decimal separator", {
  res <- vroom(
    I("23,4\n"),
    delim = '\t',
    altrep = FALSE,
    locale = locale(decimal_mark = ','),
    col_types = 'd',
    col_names = FALSE
  )
  expect_equal(res[[1]], 23.4)
  res2 <- vroom(
    I("23,4\n"),
    delim = '\t',
    altrep = TRUE,
    locale = locale(decimal_mark = ','),
    col_types = 'd',
    col_names = FALSE
  )
  expect_equal(res2[[1]], 23.4)
})

test_that("NA can be a double value", {
  test_vroom(
    I("x\n1\n2\n"),
    delim = ",",
    col_types = "d",
    na = "1",
    equals = tibble::tibble(x = c(NA_real_, 2))
  )
})

test_that("NaN values are guessed and parsed as doubles (https://github.com/tidyverse/readr/issues/1277)", {
  test_vroom(
    I("x\nNaN\n"),
    delim = ",",
    col_types = "?",
    equals = tibble::tibble(x = c(NaN))
  )
})

test_that("Test that values with only a NaN prefix are _not_ parsed as doubles", {
  test_vroom(
    I("x\nNaNa\n"),
    delim = ",",
    col_types = "?",
    equals = tibble::tibble(x = c("NaNa"))
  )
})

test_that("Inf and -Inf values are guessed and parsed as doubles (https://github.com/tidyverse/readr/issues/1283)", {
  test_vroom(
    I("x\nInf\n-Inf\n+Inf"),
    delim = ",",
    col_types = "?",
    equals = tibble::tibble(x = c(Inf, -Inf, Inf))
  )
})

test_that("Test that values with only a Inf prefix are _not_ parsed as doubles", {
  test_vroom(
    I("x\nInfa\n-Infb\n+Infc"),
    delim = ",",
    col_types = "?",
    equals = tibble::tibble(x = c("Infa", "-Infb", "+Infc"))
  )
})

test_that("Small doubles preserve full negative exponents and underflow cleanly (#656)", {
  vals <- c(
    "1e-307",
    "1e-308",
    "-1.234e-305",
    "1.2345678901234567e-300",
    "5.725571222524577e-300",
    "2.2250738585072014e-308",
    "1e-320",
    "5.00000000000000000e-324",
    "5e-324",
    "2.5e-324"
  )
  expected <- as.numeric(vals)
  underflow <- c("1e-324", "1e-350", "1e-351", "1e-400", "-1e-400")
  input <- paste(c("x", vals, underflow), collapse = "\n")

  for (altrep in c(FALSE, TRUE)) {
    res <- vroom(
      I(input),
      delim = ",",
      col_types = "d",
      altrep = altrep,
      show_col_types = FALSE
    )$x

    # Exercise element-wise ALTREP access before materializing
    expect_equal(res[[1L]] / expected[[1L]], 1, tolerance = 1e-14)
    expect_equal(
      res[[length(vals)]] / expected[[length(vals)]],
      1,
      tolerance = 1e-14
    )

    if (altrep) {
      force_materialization(res)
    }

    # Comparing ratios with tight tolerance checks full relative precision near zero
    expect_equal(
      res[seq_along(expected)] / expected,
      rep(1, length(expected)),
      tolerance = 1e-14
    )
    expect_identical(
      res[length(vals) + seq_along(underflow)],
      rep(0, length(underflow))
    )
    expect_identical(1 / res[[length(res)]], -Inf)
  }

  # Connection path
  tf <- withr::local_tempfile()
  writeLines(c("x", vals, underflow), tf)
  con <- file(tf, "rb")
  withr::defer(close(con))
  res_con <- vroom(
    con,
    delim = ",",
    col_types = "d",
    show_col_types = FALSE
  )$x
  expect_equal(
    res_con[seq_along(expected)] / expected,
    rep(1, length(expected)),
    tolerance = 1e-14
  )
  expect_identical(
    res_con[length(vals) + seq_along(underflow)],
    rep(0, length(underflow))
  )

  # Decimal comma locale
  res_comma <- vroom(
    I("x\n5,725571222524577e-300\n"),
    delim = ";",
    col_types = "d",
    locale = locale(decimal_mark = ","),
    altrep = FALSE,
    show_col_types = FALSE
  )$x
  expect_equal(res_comma / 5.725571222524577e-300, 1, tolerance = 1e-14)

  # Fixed-width files (eager and lazy)
  for (altrep in c(FALSE, TRUE)) {
    res_fwf <- vroom_fwf(
      I(paste(c(vals, "1e-400"), collapse = "\n")),
      col_positions = fwf_widths(26L, "x"),
      col_types = "d",
      altrep = altrep,
      show_col_types = FALSE
    )$x
    expect_equal(
      res_fwf[seq_along(expected)] / expected,
      rep(1, length(expected)),
      tolerance = 1e-14
    )
    expect_identical(res_fwf[[length(vals) + 1L]], 0)
  }
})

test_that("Large positive exponents parse accurately and overflow to Inf", {
  vals <- c(
    "1e308",
    "0.1e309",
    paste0("1", strrep("0", 308)),
    "1.7976931348623157e308",
    "-1.7976931348623157e308",
    "1e309",
    "2e308",
    "-2e308",
    "1e400",
    "-1e400",
    "0e400",
    "-0e400"
  )
  input <- paste(c("x", vals), collapse = "\n")

  for (altrep in c(FALSE, TRUE)) {
    res <- vroom(
      I(input),
      delim = ",",
      col_types = "d",
      altrep = altrep,
      show_col_types = FALSE
    )$x

    expect_equal(res[[1L]] / 1e308, 1, tolerance = 1e-14)
    expect_equal(res[[2L]] / 1e308, 1, tolerance = 1e-14)
    expect_equal(res[[3L]] / 1e308, 1, tolerance = 1e-14)
    expect_equal(res[[4L]] / .Machine$double.xmax, 1, tolerance = 1e-14)
    expect_equal(res[[5L]] / -.Machine$double.xmax, 1, tolerance = 1e-14)
    expect_identical(res[[6L]], Inf)
    expect_identical(res[[7L]], Inf)
    expect_identical(res[[8L]], -Inf)
    expect_identical(res[[9L]], Inf)
    expect_identical(res[[10L]], -Inf)
    expect_identical(res[[11L]], 0)
    expect_identical(res[[12L]], 0)
    expect_identical(1 / res[[12L]], -Inf)
  }
})

test_that("Leading zeros and long mantissas preserve precision", {
  vals <- c(
    "0.00000000000000000001",
    "0.0000000000000000015",
    "0.000000000000001234568",
    "0.00000000000000000000123456789012345",
    "00000000000000000001",
    "00000000000000000123",
    "000000000000000000123",
    "00000000000000000000123456789012345",
    paste0("1", strrep("0", 320), "e-320"),
    "1e+0000000000000000001",
    "1e-0000000000000000005"
  )
  expected <- as.numeric(vals)
  input <- paste(c("x", vals), collapse = "\n")

  for (altrep in c(FALSE, TRUE)) {
    res <- vroom(
      I(input),
      delim = ",",
      col_types = "d",
      altrep = altrep,
      show_col_types = FALSE
    )$x
    expect_equal(res / expected, rep(1, length(expected)), tolerance = 1e-14)
  }
})

test_that("Huge exponents saturate without 32-bit integer overflow", {
  vals <- c(
    "1e2147483648",
    "-1e2147483648",
    "1e-2147483648",
    "-1e-2147483648",
    "1e4294967296",
    "1e-4294967296",
    "0e2147483648",
    "1e9223372036854775808",
    "1e99999999999999999999",
    "1e-99999999999999999999"
  )
  input <- paste(c("x", vals), collapse = "\n")

  for (altrep in c(FALSE, TRUE)) {
    res <- vroom(
      I(input),
      delim = ",",
      col_types = "d",
      altrep = altrep,
      show_col_types = FALSE
    )$x
    expect_identical(res, c(Inf, -Inf, 0, 0, Inf, 0, 0, Inf, Inf, 0))
    expect_identical(1 / res[[4L]], -Inf)
  }
})

test_that("Bare signs, dangling exponents, and non-ASCII text are rejected as doubles", {
  bad <- c(
    "1e",
    "1e+",
    "1e-",
    "0e+",
    "1e+x",
    "1d",
    "1f",
    "1s",
    "1l",
    "+",
    "-",
    ".",
    "-.",
    "+.",
    ".e5",
    "\u20ac",
    "-\u20ac"
  )
  input <- paste(c("x", bad), collapse = "\n")

  for (altrep in c(FALSE, TRUE)) {
    if (altrep) {
      res <- vroom(
        I(input),
        delim = ",",
        col_types = "d",
        altrep = TRUE,
        show_col_types = FALSE
      )
      # Access elements before materializing to exercise vroom_dbl::real_Elt
      expect_warning(
        vals_elt <- vapply(seq_along(bad), \(i) res$x[[i]], double(1L)),
        class = "vroom_parse_issue"
      )
      expect_identical(vals_elt, rep(NA_real_, length(bad)))
      expect_identical(res$x, rep(NA_real_, length(bad)))
    } else {
      expect_warning(
        res <- vroom(
          I(input),
          delim = ",",
          col_types = "d",
          altrep = FALSE,
          show_col_types = FALSE
        ),
        class = "vroom_parse_issue"
      )
      expect_identical(res$x, rep(NA_real_, length(bad)))
    }
    expect_identical(nrow(problems(res)), length(bad))
  }

  # Adjacent fixed-width columns check non-NUL-terminated slice bounds
  expect_warning(
    res_fwf <- vroom_fwf(
      I("+1\n-2\n.3\n"),
      col_positions = fwf_widths(c(1L, 1L), c("a", "b")),
      col_types = "dd",
      altrep = FALSE,
      show_col_types = FALSE
    ),
    class = "vroom_parse_issue"
  )
  expect_identical(res_fwf$a, rep(NA_real_, 3L))
  expect_identical(res_fwf$b, c(1, 2, 3))
  expect_identical(nrow(problems(res_fwf)), 3L)

  # Per-element type guessing verifies each value is not guessed as double
  char_cases <- c(
    "1e+x",
    "1d",
    "1f",
    "1s",
    "1l",
    "+",
    "-",
    ".",
    "-.",
    "+.",
    ".e5",
    "\u20ac",
    "-\u20ac"
  )
  guessed_types <- vapply(
    char_cases,
    function(s) {
      df <- vroom(
        I(paste0("x\n", s, "\n")),
        delim = ",",
        col_types = "?",
        show_col_types = FALSE
      )
      typeof(df$x)
    },
    character(1L)
  )
  expect_identical(unname(guessed_types), rep("character", length(char_cases)))
})
