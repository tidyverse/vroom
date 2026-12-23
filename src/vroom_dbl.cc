#include "vroom_dbl.h"
#include <cmath>
#include <cstdint>

static inline char ascii_tolower(char c) {
  return (c >= 'A' && c <= 'Z') ? static_cast<char>(c + ('a' - 'A')) : c;
}

/*
    An STL iterator-based string to floating point number conversion.
    This function was adapted from the C standard library of RetroBSD,
    which is based on Berkeley UNIX.
    This function and this function only is BSD license.

    https://retrobsd.googlecode.com/svn/stable/vroom_time.h|31 col 32| for
   (const autosrc str : info->column.slice(start, end)) {/libc/stdlib/strtod.c
   */
double bsd_strtod(const char* begin, const char* end, const char decimalMark) {
  if (begin == end) {
    return NA_REAL;
  }
  bool sign = false;
  const char* p = begin;

  /* Maximum significant decimal digits retained in uint64_t mantissa. */
  static const int maxSigDigits = 18;

  /* Largest k such that 10^k is finite in IEEE 754 binary64. */
  static const int maxFinitePow10 = 308;

  /* With at most 18 significant digits, any totalExp < -350 (<= -351) is below
   * 1e-333 and guaranteed to underflow to 0.0 (and |totalExp| - 308 <= 42 fits
   * in powersOf10). */
  static const int minNonZeroExp = -350;

  /* Saturation cap on parsed exponent digits to prevent int64_t overflow. */
  static const std::int64_t maxParsedExp = 1000000000LL;

  /* Table giving binary powers of 10.
   * Entry is 10^2^i.  Used to convert decimal
   * exponents into floating-point numbers. */
  static const double powersOf10[] = {
      1e1,
      1e2,
      1e4,
      1e8,
      1e16,
      1e32,
      1e64,
      1e128,
      1e256,
  };
#if 0
        static double powersOf2[] = {
                2, 4, 16, 256, 65536, 4.294967296e9, 1.8446744073709551616e19,
                //3.4028236692093846346e38, 1.1579208923731619542e77, 1.3407807929942597099e154,
        };
        static double powersOf8[] = {
                8, 64, 4096, 2.81474976710656e14, 7.9228162514264337593e28,
                //6.2771017353866807638e57, 3.9402006196394479212e115, 1.5525180923007089351e231,
        };
        static double powersOf16[] = {
                16, 256, 65536, 1.8446744073709551616e19,
                //3.4028236692093846346e38, 1.1579208923731619542e77, 1.3407807929942597099e154,
        };
#endif

  /*
   * check for a sign.
   */
  if (p != end && *p == '-') {
    sign = true;
    ++p;
  } else if (p != end && *p == '+') {
    ++p;
  }

  /* NaN */
  if (end - p == 3 && ascii_tolower(p[0]) == 'n' &&
      ascii_tolower(p[1]) == 'a' && ascii_tolower(p[2]) == 'n') {
    return NAN;
  }
  /* Inf */
  if (end - p == 3 && ascii_tolower(p[0]) == 'i' &&
      ascii_tolower(p[1]) == 'n' && ascii_tolower(p[2]) == 'f') {
    return sign ? -HUGE_VAL : HUGE_VAL;
  }

  /* If we don't have a digit or decimal point something is wrong, so return
   * an NA */
  if (p == end || !((*p >= '0' && *p <= '9') || *p == decimalMark)) {
    return NA_REAL;
  }

  /*
   * Accumulate up to maxSigDigits significant digits in uint64_t, skipping
   * leading zeros so they do not consume mantissa precision. Track the
   * decimal shift in int64_t: positive for dropped integer digits, negative
   * for fractional digits retained (or leading zeros after the decimal point).
   */
  std::uint64_t mantissa = 0;
  int sigDigits = 0;
  bool hasDigit = false;
  std::int64_t fracExp = 0;

  while (p != end && *p == '0') {
    hasDigit = true;
    ++p;
  }
  while (p != end && *p >= '0' && *p <= '9') {
    hasDigit = true;
    if (sigDigits < maxSigDigits) {
      mantissa = mantissa * 10 + static_cast<std::uint64_t>(*p - '0');
      ++sigDigits;
    } else {
      ++fracExp;
    }
    ++p;
  }
  if (p != end && *p == decimalMark) {
    ++p;
    if (sigDigits == 0) {
      while (p != end && *p == '0') {
        hasDigit = true;
        --fracExp;
        ++p;
      }
    }
    while (p != end && *p >= '0' && *p <= '9') {
      hasDigit = true;
      if (sigDigits < maxSigDigits) {
        mantissa = mantissa * 10 + static_cast<std::uint64_t>(*p - '0');
        ++sigDigits;
        --fracExp;
      }
      ++p;
    }
  }

  if (!hasDigit) {
    return NA_REAL;
  }

  /*
   * Skim off the exponent. Rewind to the exponent marker if no digits follow
   * so dangling markers such as "1e" or "1e+" are rejected as trailing input.
   */
  bool expSign = false;
  std::int64_t exp = 0;
  if (p != end &&
      (*p == 'E' || *p == 'e' || *p == 'S' || *p == 's' || *p == 'F' ||
       *p == 'f' || *p == 'D' || *p == 'd' || *p == 'L' || *p == 'l')) {
    const char* pExp = p;
    ++p;
    if (p != end && *p == '-') {
      expSign = true;
      ++p;
    } else if (p != end && *p == '+') {
      ++p;
    }
    if (p == end || !(*p >= '0' && *p <= '9')) {
      p = pExp;
      expSign = false;
    } else {
      while (p != end && (*p >= '0' && *p <= '9')) {
        if (exp < maxParsedExp) {
          exp = exp * 10 + (*p - '0');
        }
        ++p;
      }
    }
  }

  if (p != end) {
    return NA_REAL;
  }

  /*
   * Scale the mantissa by 10^totalExp using binary powers of 10.
   * For negative exponents beyond 1e308, divide by the smaller remainder first
   * (keeping the intermediate value normal) and then by 1e308.
   */
  double fraction = static_cast<double>(mantissa);
  if (mantissa != 0) {
    std::int64_t totalExp = expSign ? (fracExp - exp) : (fracExp + exp);
    if (totalExp > maxFinitePow10) {
      fraction = HUGE_VAL;
    } else if (totalExp < minNonZeroExp) {
      fraction = 0.0;
    } else if (totalExp != 0) {
      bool neg = totalExp < 0;
      int absExp = static_cast<int>(neg ? -totalExp : totalExp);
      bool splitDiv = false;
      if (neg && absExp > maxFinitePow10) {
        splitDiv = true;
        absExp -= maxFinitePow10;
      }
      double dblExp = 1.0;
      for (int i = 0; absExp; absExp >>= 1, ++i) {
        if (absExp & 1) {
          dblExp *= powersOf10[i];
        }
      }
      if (neg) {
        fraction /= dblExp;
        if (splitDiv) {
          fraction /= 1e308;
        }
      } else {
        fraction *= dblExp;
      }
    }
  }

  return sign ? -fraction : fraction;
}

cpp11::doubles read_dbl(vroom_vec_info* info) {

  R_xlen_t n = info->column->size();

  cpp11::writable::doubles out(n);
  const char decimalMark = info->locale->decimalMark_[0];

  try {
    parallel_for(
        n,
        [&](size_t start, size_t end, size_t) {
          R_xlen_t i = start;
          auto col = info->column->slice(start, end);
          for (auto b = col->begin(), e = col->end(); b != e; ++b) {
            out[i++] = parse_value<double>(
                b,
                col,
                [&](const char* begin, const char* end) -> double {
                  return bsd_strtod(begin, end, decimalMark);
                },
                info->errors,
                "a double",
                *info->na);
          }
        },
        info->num_threads);
  } catch (const std::runtime_error& e) {
    Rf_errorcall(R_NilValue, "%s", e.what());
  }

  info->errors->warn_for_errors();

  return out;
}

R_altrep_class_t vroom_dbl::class_t;

void init_vroom_dbl(DllInfo* dll) { vroom_dbl::Init(dll); }
