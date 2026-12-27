// SPDX-License-Identifier: MIT
#pragma once
#include <cmath>
#include <cstdlib>
#include <limits>
#include <locale.h>
#include <new>
#include <type_traits>
#if defined(__APPLE__)
#include <xlocale.h>
#endif

#include "made_once.h"

namespace quixote::detail {
// strtod and strtof in the "C" locale, so decimal punctuation does not follow the
// process locale.
class CNumericLocale {
 public:
  static const CNumericLocale& Get() {
    const auto& locale = MadeOnce([] { return CNumericLocale(); });
    if (!locale.locale_) throw std::bad_alloc();
    return locale;
  }
  // "nan" yields the canonical quiet NaN with its sign, as glibc does; the Windows
  // runtime returns a different payload.
  double ToDouble(const char* text, char** end) const { return Canonical(Parse<double>(text, end)); }
  float ToFloat(const char* text, char** end) const { return Canonical(Parse<float>(text, end)); }
  CNumericLocale(const CNumericLocale&) = delete;
  CNumericLocale& operator=(const CNumericLocale&) = delete;
  ~CNumericLocale() {
    if (!locale_) return;
#if defined(_WIN32)
    _free_locale(locale_);
#else
    freelocale(locale_);
#endif
  }

 private:
  template <typename Float>
  static Float Canonical(Float value) {
    return std::isnan(value) ? std::copysign(std::numeric_limits<Float>::quiet_NaN(), value) : value;
  }
  template <typename Float>
  Float Parse(const char* text, char** end) const {
#if defined(_WIN32)
    if constexpr (std::is_same_v<Float, float>) return _strtof_l(text, end, locale_);
    else return _strtod_l(text, end, locale_);
#else
    if constexpr (std::is_same_v<Float, float>) return strtof_l(text, end, locale_);
    else return strtod_l(text, end, locale_);
#endif
  }
#if defined(_WIN32)
  CNumericLocale() : locale_(_create_locale(LC_NUMERIC, "C")) {}
  _locale_t locale_;
#else
  CNumericLocale() : locale_(newlocale(LC_NUMERIC_MASK, "C", nullptr)) {}
  locale_t locale_;
#endif
};
}  // namespace quixote::detail
