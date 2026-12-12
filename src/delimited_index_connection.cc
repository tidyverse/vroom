#include <cpp11/function.hpp>

#include "delimited_index_connection.h"

#include "connection.h"

#include <atomic>
#include <fstream>
#include <future> // std::async, std::future
#include <numeric>
#include <sstream>

#include "r_utils.h"

#ifdef VROOM_LOG
#include "spdlog/sinks/basic_file_sink.h" // support for basic file logging
#include "spdlog/spdlog.h"
#endif

#include "unicode_fopen.h"

using namespace vroom;

delimited_index_connection::delimited_index_connection(
    SEXP in,
    const char* delim,
    const char quote,
    const bool trim_ws,
    const bool escape_double,
    const bool escape_backslash,
    const bool has_header,
    const size_t skip,
    size_t n_max,
    const char* comment,
    const bool skip_empty_rows,
    const std::shared_ptr<vroom_errors> errors,
    const size_t chunk_size,
    const bool progress,
    const bool line_reader) {

  has_header_ = has_header;
  quote_ = quote;
  trim_ws_ = trim_ws;
  escape_double_ = escape_double;
  escape_backslash_ = escape_backslash;
  comment_ = comment;
  skip_ = skip;
  progress_ = progress;

  filename_ =
      cpp11::as_cpp<std::string>(cpp11::package("vroom")["vroom_tempfile"]());

  std::FILE* out = unicode_fopen(filename_.c_str(), "wb");

  auto con = R_GetConnection(in);

  bool should_open = !is_open(in);
  if (should_open) {
    cpp11::package("vroom")["open_safely"](in, "rb");
  }

  /* raw connections are always created as open, but we should close them */
  bool should_close = should_open || Rf_inherits(in, "rawConnection");

  std::array<std::vector<char>, 2> buf = {
      std::vector<char>(chunk_size), std::vector<char>(chunk_size)};
  // std::vector<char>(chunk_size)};

  // A buf index that alternates between 0,1
  auto i = 0;

  idx_ = std::vector<idx_t>(2);

  idx_[0].reserve(128);

  size_t sz = R_ReadConnection(con, buf[i].data(), chunk_size - 1);
  buf[i].resize(sz + 1);

  if (sz == 0) {
    std::fclose(out);
    if (should_close) {
      cpp11::package("base")["close"](in);
    }
    return;
  }

  bool has_quoted_newlines = quote != '\0';

  // Parse header
  const auto initial_line_ending =
      line_reader ? find_line_reader_newline(buf[i]) : NA;
  auto line_ending = initial_line_ending;
  size_t start = find_first_line(
      buf[i],
      skip_,
      comment_,
      skip_empty_rows,
      has_quoted_newlines,
      quote,
      &line_ending);

  // A CRLF in the first buffer may be followed by another LF in the connection.
  bool prefetched = initial_line_ending != NA && line_ending == NA;
  size_t prefetched_size = 0;
  if (prefetched) {
    auto& next = buf[1];
    prefetched_size = R_ReadConnection(con, next.data(), chunk_size - 1);
    if (memchr(next.data(), '\n', prefetched_size)) {
      line_ending = initial_line_ending;
      start = find_first_line(
          buf[i],
          skip_,
          comment_,
          skip_empty_rows,
          has_quoted_newlines,
          quote,
          &line_ending,
          /* later_lf */ true);
    }
  }

  if (delim == nullptr) {
    delim_ = std::string(1, guess_delim(buf[i], start, 20, sz, quote));
  } else {
    delim_ = delim;
  }

  delim_len_ = delim_.length();

  size_t first_nl;
  newline_type nl;
  std::tie(first_nl, nl) = find_next_newline(
      buf[i],
      start,
      comment,
      skip_empty_rows,
      has_quoted_newlines,
      quote,
      line_ending);

  bool single_line = first_nl == buf[i].size() - 1;

  if (sz > 1 && !has_expected_line_ending(nl, buf[i][first_nl])) {
    // This first newline must not have fit in the buffer, throw error
    // suggesting a larger buffer size.

    // Try reading again, if size is 0 we are at the end of the file, so should
    // just go on.
    size_t next_sz = prefetched
                         ? prefetched_size
                         : R_ReadConnection(con, buf[i].data(), chunk_size - 1);
    if (!(next_sz == 0)) {
      if (should_close) {
        cpp11::package("base")["close"](in);
      }
      std::stringstream ss;

      ss << "The size of the connection buffer (" << chunk_size
         << ") was not large enough\nto fit a complete line:\n  * Increase it "
            "by "
            "setting `Sys.setenv(\"VROOM_CONNECTION_SIZE\")`";

      cpp11::stop("%s", ss.str().c_str());
    }
  }

  std::unique_ptr<RProgress::RProgress> pb = nullptr;
  if (progress_) {
    pb = std::unique_ptr<RProgress::RProgress>(
        new RProgress::RProgress(get_pb_format("connection"), 1e12));
    pb->tick(start);
  }

  bool n_max_set = n_max != static_cast<size_t>(-1);

  n_max = n_max_set ? n_max + has_header_ : n_max;

  std::unique_ptr<multi_progress> empty_pb = nullptr;

  // Index the first row
  size_t num_delims = 0;
  csv_state state = RECORD_START;
  size_t lines_read = index_region(
      buf[i],
      idx_[0],
      delim_.c_str(),
      nl,
      quote,
      comment_,
      skip_empty_rows,
      state,
      start,
      first_nl + 1,
      0,
      n_max,
      num_delims,
      0,
      errors,
      empty_pb,
      1,
      -1);

  if (idx_[0].size() > 0) {
    columns_ = idx_[0].size() - 1;
  }

  SPDLOG_DEBUG(
      "first_line_columns: {0} first_nl_loc: {1} size: {2}",
      columns_,
      first_nl,
      sz);

  size_t total_read = 0;
  std::future<void> parse_fut;
  std::future<void> write_fut;
  // We don't actually want any progress bar, so just pass a dummy one.

  std::atomic<bool> write_error(false);

  while (sz > 0) {
    if (parse_fut.valid()) {
      parse_fut.wait();
    }
    n_max = n_max > lines_read ? n_max - lines_read : 0;

    if (n_max > 0) {
      parse_fut = std::async([&, i, sz, first_nl, total_read] {
        lines_read = index_region(
            buf[i],
            idx_[1],
            delim_.c_str(),
            nl,
            quote,
            comment_,
            skip_empty_rows,
            state,
            first_nl + 1,
            sz,
            total_read,
            n_max,
            num_delims,
            columns_,
            errors,
            empty_pb,
            1,
            -1);
      });
    }

    if (write_fut.valid()) {
      write_fut.wait();
      if (n_max == 0) {
        break;
      }
    }
    write_fut = std::async([&, i, sz] {
      size_t written = std::fwrite(buf[i].data(), sizeof(char), sz, out);
      if (written != sz) {
        write_error.store(true);
      }
    });

    if (progress_) {
      pb->tick(sz);
    }

    total_read += sz;

    i = (i + 1) % 2;
    sz = prefetched ? prefetched_size
                    : R_ReadConnection(con, buf[i].data(), chunk_size - 1);
    prefetched = false;
    if (sz > 0) {
      buf[i].resize(sz + 1);
      buf[i][sz] = '\0';
    }

    first_nl = -1;

    // SPDLOG_DEBUG("first_nl_loc: {0} size: {1}", first_nl, sz);
  }
  if (parse_fut.valid()) {
    parse_fut.wait();
  }
  if (write_fut.valid()) {
    write_fut.wait();
  }

  // If we finish indexing a connection and we're in QUOTED_FIELD, warn about
  // an unclosed quote
  if (state == QUOTED_FIELD) {
    errors->add_parse_error(total_read, num_delims, "closing quote", "end of file");
    // Finalize the current record so we don't lose all data
    if (columns_ > 0) {
      resolve_columns(total_read, num_delims, columns_, idx_[1], errors);
    }
    idx_[1].push_back(total_read);
  }

  if (should_close) {
    cpp11::package("base")["close"](in);
  }

  // Check for write errors before closing
  bool had_write_error = write_error.load() || std::ferror(out);
  std::fclose(out);

  if (had_write_error) {
    // We discovered we needed to check for this due to lack of disk space:
    // https://github.com/tidyverse/vroom/issues/544
    std::string temp_path = cpp11::as_cpp<std::string>(
        cpp11::package("base")["dirname"](filename_));

    // Clean up the incomplete temp file
    std::remove(filename_.c_str());

    std::stringstream ss;
    ss << "Failed to write temporary file when reading from connection.\n"
       << "This usually means there is not enough disk space.\n\n"
       << "Temporary directory: " << temp_path << "\n";

    // Show approximate size in human-readable format
    double gb = total_read / (1024.0 * 1024.0 * 1024.0);
    if (gb >= 1.0) {
      ss << "Bytes attempted to write: ~" << static_cast<int>(gb) << " GB\n\n";
    } else {
      double mb = total_read / (1024.0 * 1024.0);
      ss << "Bytes attempted to write: ~" << static_cast<int>(mb) << " MB\n\n";
    }

    ss << "To fix this:\n"
       << "  * Free up disk space in your temporary directory.\n"
       << "  * Or set VROOM_TEMP_PATH to a directory with more space:\n"
       << "    `Sys.setenv(\"VROOM_TEMP_PATH\" = \"/path/to/larger/disk\")`";

    cpp11::stop("%s", ss.str().c_str());
  }

  if (progress_) {
    pb->update(1);
  }

  std::error_code error;
  mmap_ = make_mmap_source(filename_.c_str(), error);
  if (error) {
    cpp11::stop("%s", error.message().c_str());
  }

  size_t file_size = mmap_.size();

  if (!has_expected_line_ending(nl, mmap_[file_size - 1])) {
    if (columns_ == 0 || single_line) {
      idx_[0].push_back(file_size);
      ++columns_;
    } else {
      idx_[1].push_back(file_size);
    }
  }

  size_t total_size = std::accumulate(
      idx_.begin(), idx_.end(), std::size_t{0}, [](size_t sum, const idx_t& v) {
        sum += v.size() > 0 ? v.size() : 0;
        return sum;
      });

  rows_ = columns_ > 0 ? total_size / (columns_ + 1) : 0;

  if (rows_ > 0 && has_header_) {
    --rows_;
  }

#ifdef VROOM_LOG
  auto log = spdlog::basic_logger_mt(
      "basic_logger", "logs/index_connection.idx", true);
  for (auto& i : idx_) {
    for (auto& v : i) {
      SPDLOG_LOGGER_DEBUG(log, "{}", v);
    }
    SPDLOG_LOGGER_DEBUG(log, "end of idx {0:x}", (size_t)&i);
  }
  spdlog::drop("basic_logger");
#endif

  SPDLOG_DEBUG("columns: {0} rows: {1}", columns_, rows_);
}
