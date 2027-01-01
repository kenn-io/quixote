// SPDX-License-Identifier: MIT
// The values of a result as text. This reads the Arrow arrays itself, and not through a cast of the engine. So the test program for SQL
// files, which uses it too, sees a fault in such a cast.
#pragma once
#include <cstdint>
#include <string>
#include <string_view>

#include "quixote/interchange.h"

namespace quixote::command {
// How to write a text: as a whole value or the name of a field, or `nested` inside of a list, a struct or a map.
using TextStyle = std::string (*)(std::string_view text, bool nested);

// Rows count from the offset of the array.
bool IsNull(const ArrowSchema& schema, const ArrowArray& array, int64_t row);
std::string CellText(const ArrowSchema& schema, const ArrowArray& array, int64_t row, TextStyle text, bool nested = false);
void AppendJson(std::string& out, const ArrowSchema& schema, const ArrowArray& array, int64_t row);
void AppendJsonText(std::string& out, std::string_view text);

// Calls the function that releases an Arrow struct, whatever happens.
template <class Struct>
struct Owned : Struct {
  Owned() : Struct{} {}
  Owned(const Owned&) = delete;
  Owned& operator=(const Owned&) = delete;
  ~Owned() { if (this->release) this->release(this); }
};
}  // namespace quixote::command
