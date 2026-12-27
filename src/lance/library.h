// SPDX-License-Identifier: MIT
// Loads libquixote_lance when it is needed first, and turns its errors into those of the engine.
#pragma once
#include <string>

#include "lance/quixote_lance.h"
#include "quixote/error.h"

namespace quixote::detail::lance {
struct Library {
#define QUIXOTE_LANCE_FUNCTIONS(X) \
  X(abi) X(lance_version) X(free_text) X(table_open) X(table_close) X(table_version) X(table_schema) X(table_starts) \
  X(table_cached_bytes) X(reader_open) X(reader_close) X(reader_range) X(reader_rows) X(reader_next)
#define QUIXOTE_LANCE_MEMBER(name) decltype(&qxl_##name) name = nullptr;
  QUIXOTE_LANCE_FUNCTIONS(QUIXOTE_LANCE_MEMBER)
#undef QUIXOTE_LANCE_MEMBER
};

// Throws NotImplemented if there is no library, or not one of this build. A later call looks for it again then.
const Library& Load();

// The text that a call may leave behind.
class ErrorText {
 public:
  ErrorText() = default;
  ErrorText(const ErrorText&) = delete;
  ErrorText& operator=(const ErrorText&) = delete;
  ~ErrorText();
  char** out() { return &text_; }
  // Throws unless the call returned QXL_OK. `operation` says what was tried, such as "read Lance table".
  void Check(int code, const std::string& operation, const std::string& path);

 private:
  char* text_ = nullptr;
};
}  // namespace quixote::detail::lance
