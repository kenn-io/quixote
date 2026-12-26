// SPDX-License-Identifier: MIT
// The lengths of texts, in characters and in bytes, in blocks. Texts of ASCII characters have as many characters as
// bytes, so the offsets of a column give both, once one look at the bytes of a block has found nothing else.
#include <algorithm>
#include <cstring>

#include "kernels_ext.h"
#include "lane_status.h"
#include "string_ops.h"
#include "utf8.h"

namespace quixote::detail {
namespace {
uint64_t LoadWord(const char* at) {
  uint64_t word;
  std::memcpy(&word, at, sizeof(word));
  return word;
}

// How many bytes at the beginning are surely ASCII characters. All of them if there is nothing else.
size_t AsciiBytes(const char* bytes, size_t size) {
  using Pair = uint64_t __attribute__((vector_size(16)));
  constexpr uint64_t kHighBits = 0x8080'8080'8080'8080;
  size_t i = 0;
  for (; i + 64 <= size; i += 64) {
    Pair at[4];
    std::memcpy(at, bytes + i, sizeof(at));
    const Pair any = at[0] | at[1] | at[2] | at[3];
    if ((any[0] | any[1]) & kHighBits) return i;
  }
  const auto rest = i;
  uint64_t any = 0;
  for (; i + 8 <= size; i += 8) any |= LoadWord(bytes + i);
  for (; i < size; ++i) any |= static_cast<unsigned char>(bytes[i]) & 0x80;
  return any & kHighBits ? rest : size;
}

// Up to eight bytes, with zeros behind them.
uint64_t LoadShort(const char* bytes, size_t size) {
  const auto part = [&]<class T>(size_t at, T value) {
    std::memcpy(&value, bytes + at, sizeof(value));
    return uint64_t{value} << (8 * at);
  };
  // The parts overlap where the size is not theirs, and have the same bits there.
  if (size == 8) return LoadWord(bytes);
  if (size >= 4) return part(0, uint32_t{}) | part(size - 4, uint32_t{});
  if (size >= 2) return part(0, uint16_t{}) | part(size - 2, uint16_t{});
  return size ? part(0, uint8_t{}) : 0;
}
// The bytes of the form 10xxxxxx, which begin no character.
uint64_t Continuations(uint64_t word) {
  constexpr uint64_t kOnes = 0x0101'0101'0101'0101;
  return ((word >> 7 & ~(word >> 6)) & kOnes) * kOnes >> 56;
}

class Lengths {
 public:
  Lengths(const BoundExpr& expr, const Vector& from, LaneStatus& status)
      : bytes_only_(expr.op == Op::ByteLength), from_(from), status_(status), long_text_(NativeUtf8Counter()) {}

  void Block(const LaneRows& rows, LaneBlock& to) const {
    if (from_.string_column) {
      const auto& column = *from_.string_column;
      return column.offset_width == 8 ? Column<int64_t>(column, rows, to) : Column<int32_t>(column, rows, to);
    }
    for (uint64_t i = 0; i < rows.count; ++i) to[i] = status_.Needs(rows[i]) ? Length(*ReadString(from_, rows[i])) : 0;
  }

 private:
  int64_t Length(std::string_view text) const {
    if (bytes_only_) return static_cast<int64_t>(text.size());
    if (text.size() > 32) return static_cast<int64_t>(long_text_(text));
    uint64_t others = 0;
    auto rest = text;
    for (; rest.size() > 8; rest.remove_prefix(8)) others += Continuations(LoadWord(rest.data()));
    return static_cast<int64_t>(text.size() - others - Continuations(LoadShort(rest.data(), rest.size())));
  }

  template <class Offset>
  void Column(const detail::Column& column, const LaneRows& rows, LaneBlock& to) const {
    const auto* offsets = column.offsets.data();
    const auto* bytes = reinterpret_cast<const char*>(column.values.data());
    const auto start = [&](uint64_t row) { return static_cast<int64_t>(LoadOffset<Offset>(offsets, from_.offset + row)); };
    // The offsets of a null are in order, too.
    uint64_t first = rows.begin, last = rows.begin + rows.count - 1;
    int64_t wanted = 0;  // The bytes of the texts that count. A null can have some in storage, too.
    if (rows.selected) {
      first = last = rows.selected[0];
      for (uint64_t i = 0; i < rows.count; ++i) {
        const uint64_t row = rows.selected[i];
        to[i] = start(row + 1) - start(row);
        if (status_.Needs(row)) wanted += to[i];
        first = std::min(first, row);
        last = std::max(last, row);
      }
    } else {
      for (uint64_t i = 0; i < rows.count; ++i) to[i] = start(first + i + 1) - start(first + i);
      wanted = start(last + 1) - start(first);
      status_.ForNulls(rows, [&](uint64_t i) { wanted -= to[i]; });
    }
    if (bytes_only_) return;
    // The other texts in between are worth a look only if they do not have more bytes than those, and if the texts are
    // short: long ones are counted one by one just as fast.
    constexpr int64_t kLong = 64;
    const auto from = start(first), span = start(last + 1) - from;
    const bool look = span == wanted || (span <= 2 * wanted && wanted <= kLong * static_cast<int64_t>(rows.count));
    const auto known = from + (look ? static_cast<int64_t>(AsciiBytes(bytes + from, static_cast<size_t>(span))) : 0);
    if (known == from + span) return;
    // Texts that end before the first other character have as many characters as bytes.
    for (uint64_t i = 0; i < rows.count; ++i)
      if (const auto at = start(rows[i]); at + to[i] > known && status_.Needs(rows[i])) to[i] = Length({bytes + at, static_cast<size_t>(to[i])});
  }

  const bool bytes_only_;
  const Vector& from_;
  const LaneStatus& status_;
  const Utf8Counter long_text_;
};
}  // namespace

bool EvaluateLengths(const BoundExpr& expr, const Vector& from, uint64_t count, Selection selection, KernelScratch::Slot& out,
                     Vector& result) {
  if (expr.op != Op::Length && expr.op != Op::ByteLength) return false;
  const Vector none;
  LaneStatus status(from, none, count, false, out, result);
  out.values.resize(count);
  result.kind = Vector::Integers;
  result.values = reinterpret_cast<const std::byte*>(out.values.data());
  const Lengths lengths(expr, from, status);
  LaneBlock values;
  const auto total = selection ? selection->size() : count;
  for (uint64_t at = 0; at < total; at += kLaneBlock) {
    const LaneRows rows{at, std::min(kLaneBlock, total - at), selection ? selection->data() + at : nullptr};
    status.Begin(rows);
    lengths.Block(rows, values);
    if (rows.selected) ForAll(rows.count, [&](uint64_t i) { out.values[rows.selected[i]] = values[i]; });
    else std::copy_n(values.data(), rows.count, out.values.data() + at);
  }
  return true;
}
}  // namespace quixote::detail
