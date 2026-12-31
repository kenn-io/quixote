// SPDX-License-Identifier: MIT
#include "cells.h"

#include <charconv>
#include <cmath>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <stdexcept>

#include "quixote/interchange.h"

namespace sqltest {
namespace {
using Int128 = __int128;

// Column `buffer` of values, at this place.
template <class T>
T At(const ArrowArray& array, int buffer, int64_t index) {
  T value;
  std::memcpy(&value, static_cast<const char*>(array.buffers[buffer]) + index * static_cast<int64_t>(sizeof(T)), sizeof(T));
  return value;
}

bool BitAt(const void* bits, int64_t index) { return static_cast<const uint8_t*>(bits)[index / 8] >> (index % 8) & 1; }

template <class... Arguments>
std::string Print(const char* format, Arguments... arguments) {
  char text[64];
  std::snprintf(text, sizeof(text), format, arguments...);
  return text;
}

// The fewest digits that read as this very number, always with a point or an exponent. This is how Python writes numbers.
template <class Float>
std::string FloatText(Float value) {
  if (std::isnan(value)) return "nan";
  if (std::isinf(value)) return value < 0 ? "-inf" : "inf";
  char text[64];
  const std::string shortest(text, std::to_chars(text, text + sizeof(text), value, std::chars_format::scientific).ptr);
  const auto e = shortest.find('e');
  const int exponent = std::atoi(shortest.c_str() + e + 1);
  if (exponent < -4 || exponent >= 16) return shortest;
  // Without an exponent, zeros fill the places behind these digits.
  const std::string sign = std::signbit(value) ? "-" : "";
  std::string digits;
  for (const char c : shortest.substr(0, e))
    if (c >= '0' && c <= '9') digits += c;
  if (exponent < 0) return sign + "0." + std::string(static_cast<std::size_t>(-exponent - 1), '0') + digits;
  const auto whole = static_cast<std::size_t>(exponent) + 1;
  if (digits.size() <= whole) return sign + digits + std::string(whole - digits.size(), '0') + ".0";
  return sign + digits.insert(whole, ".");
}

std::string DecimalText(Int128 value, int scale) {
  auto rest = value < 0 ? -static_cast<unsigned __int128>(value) : static_cast<unsigned __int128>(value);
  std::string digits;
  do digits.insert(digits.begin(), static_cast<char>('0' + static_cast<int>(rest % 10))), rest /= 10;
  while (rest);
  if (scale > 0) {
    if (static_cast<int>(digits.size()) <= scale) digits.insert(0, static_cast<std::size_t>(scale) + 1 - digits.size(), '0');
    digits.insert(digits.size() - static_cast<std::size_t>(scale), ".");
  }
  return value < 0 ? "-" + digits : digits;
}

// Days since 1970 in the Gregorian calendar, also before anybody used it.
std::string DateText(int64_t days) {
  const int64_t from_march = days + 719468, era = (from_march >= 0 ? from_march : from_march - 146096) / 146097;
  const int64_t day_of_era = from_march - era * 146097;
  const int64_t year_of_era = (day_of_era - day_of_era / 1460 + day_of_era / 36524 - day_of_era / 146096) / 365;
  const int64_t day_of_year = day_of_era - (365 * year_of_era + year_of_era / 4 - year_of_era / 100);
  const int64_t month_from_march = (5 * day_of_year + 2) / 153, day = day_of_year - (153 * month_from_march + 2) / 5 + 1;
  const int64_t month = month_from_march < 10 ? month_from_march + 3 : month_from_march - 9;
  const int64_t year = year_of_era + era * 400 + (month <= 2);
  return Print("%04lld-%02d-%02d", static_cast<long long>(year > 0 ? year : 1 - year), static_cast<int>(month), static_cast<int>(day)) +
         (year > 0 ? "" : " (BC)");
}

int DigitsOf(char unit) { return unit == 's' ? 0 : unit == 'm' ? 3 : unit == 'u' ? 6 : 9; }
int64_t TicksOf(char unit) {
  int64_t ticks = 1;
  for (int i = 0; i < DigitsOf(unit); ++i) ticks *= 10;
  return ticks;
}

// A time of day, without zeros at the end of its fraction.
std::string TimeText(int64_t value, char unit) {
  const int64_t ticks = TicksOf(unit), seconds = value / ticks, fraction = value % ticks;
  auto out = Print("%02d:%02d:%02d", static_cast<int>(seconds / 3600), static_cast<int>(seconds / 60 % 60), static_cast<int>(seconds % 60));
  if (!fraction) return out;
  out += Print(".%0*lld", DigitsOf(unit), static_cast<long long>(fraction));
  return out.substr(0, out.find_last_not_of('0') + 1);
}

std::string TimestampText(int64_t value, char unit, bool zoned) {
  const int64_t day = 86400 * TicksOf(unit), days = value / day - (value % day < 0);
  // The product of the first day does not fit, but its difference to the value does.
  const auto rest = static_cast<int64_t>(static_cast<uint64_t>(value) - static_cast<uint64_t>(days) * static_cast<uint64_t>(day));
  return DateText(days) + " " + TimeText(rest, unit) + (zoned ? "+00" : "");
}

// The days of a length of time and the time beside them, both with its sign.
std::string LengthText(int64_t value, char unit) {
  const int64_t day = 86400 * TicksOf(unit), days = value / day, rest = value % day;
  std::string out = days ? std::to_string(days) + (days == 1 || days == -1 ? " day" : " days") : "";
  if (days && rest) out += " ";
  if (rest || !days) out += (rest < 0 ? "-" : "") + TimeText(rest < 0 ? -rest : rest, unit);
  return out;
}

std::string CellText(const ArrowSchema& schema, const ArrowArray& array, int64_t row, bool nested);

std::string ListText(const ArrowSchema& schema, const ArrowArray& array, int64_t from, int64_t to) {
  std::string out = "[";
  for (int64_t i = from; i < to; ++i) out += (i > from ? ", " : "") + CellText(*schema.children[0], *array.children[0], i, true);
  return out + "]";
}

std::string BytesText(const ArrowArray& array, int64_t from, int64_t to, bool text, bool nested) {
  const std::string_view bytes(to > from ? static_cast<const char*>(array.buffers[2]) + from : "", static_cast<std::size_t>(to - from));
  if (text) return Quote(bytes, nested);
  std::string out = "0x";
  for (const unsigned char byte : bytes) out += Print("%02x", byte);
  return out;
}

// `row` is counted from the offset of the array.
std::string CellText(const ArrowSchema& schema, const ArrowArray& array, int64_t row, bool nested) {
  const std::string_view format = schema.format;
  const int64_t i = row + array.offset;
  if (format == "n" || (array.null_count && array.n_buffers && array.buffers[0] && !BitAt(array.buffers[0], i))) return "NULL";
  if (schema.dictionary) {
    const int64_t entry = format == "c" ? At<int8_t>(array, 1, i) : format == "C" ? At<uint8_t>(array, 1, i) : format == "s" ? At<int16_t>(array, 1, i)
                        : format == "S" ? At<uint16_t>(array, 1, i) : format == "l" || format == "L" ? At<int64_t>(array, 1, i) : At<int32_t>(array, 1, i);
    return CellText(*schema.dictionary, *array.dictionary, entry, nested);
  }
  switch (format[0]) {
    case 'b': return BitAt(array.buffers[1], i) ? "true" : "false";
    case 'c': return std::to_string(At<int8_t>(array, 1, i));
    case 'C': return std::to_string(At<uint8_t>(array, 1, i));
    case 's': return std::to_string(At<int16_t>(array, 1, i));
    case 'S': return std::to_string(At<uint16_t>(array, 1, i));
    case 'i': return std::to_string(At<int32_t>(array, 1, i));
    case 'I': return std::to_string(At<uint32_t>(array, 1, i));
    case 'l': return std::to_string(At<int64_t>(array, 1, i));
    case 'L': return std::to_string(At<uint64_t>(array, 1, i));
    case 'f': return FloatText(At<float>(array, 1, i));
    case 'g': return FloatText(At<double>(array, 1, i));
    case 'u': case 'z': return BytesText(array, At<int32_t>(array, 1, i), At<int32_t>(array, 1, i + 1), format[0] == 'u', nested);
    case 'U': case 'Z': return BytesText(array, At<int64_t>(array, 1, i), At<int64_t>(array, 1, i + 1), format[0] == 'U', nested);
    case 'd': return DecimalText(At<Int128>(array, 1, i), std::atoi(schema.format + format.find(',') + 1));
    case 't':
      if (format == "tdD") return DateText(At<int32_t>(array, 1, i));
      if (format == "tdm") {
        // Milliseconds, which do not have to be whole days.
        const auto value = At<int64_t>(array, 1, i);
        return DateText(value / 86'400'000 - (value % 86'400'000 < 0));
      }
      if (format == "tts" || format == "ttm") return TimeText(At<int32_t>(array, 1, i), format[2]);
      if (format == "ttu" || format == "ttn") return TimeText(At<int64_t>(array, 1, i), format[2]);
      if (format[1] == 'D') return LengthText(At<int64_t>(array, 1, i), format[2]);
      if (format[1] == 's') return TimestampText(At<int64_t>(array, 1, i), format[2], format.size() > 4);
      break;
    case '+': {
      if (format == "+l") return ListText(schema, array, At<int32_t>(array, 1, i), At<int32_t>(array, 1, i + 1));
      if (format == "+L") return ListText(schema, array, At<int64_t>(array, 1, i), At<int64_t>(array, 1, i + 1));
      std::string out = "{";
      if (format == "+s") {
        for (int64_t c = 0; c < schema.n_children; ++c)
          out += (c ? ", " : "") + Quote(schema.children[c]->name) + ": " + CellText(*schema.children[c], *array.children[c], i, true);
        return out + "}";
      }
      if (format != "+m") break;
      const auto &entries = *schema.children[0], &key = *entries.children[0], &item = *entries.children[1];
      const auto& pairs = *array.children[0];
      const int64_t from = At<int32_t>(array, 1, i), to = At<int32_t>(array, 1, i + 1);
      for (int64_t e = from; e < to; ++e)
        out += (e > from ? ", " : "") + CellText(key, *pairs.children[0], e + pairs.offset, true) + " = " + CellText(item, *pairs.children[1], e + pairs.offset, true);
      return out + "}";
    }
  }
  throw std::runtime_error("the runner cannot show a column of the Arrow type " + std::string(format));
}

// Calls the function that releases an Arrow struct, whatever happens.
template <class Struct>
struct Owned : Struct {
  Owned() : Struct{} {}
  Owned(const Owned&) = delete;
  Owned& operator=(const Owned&) = delete;
  ~Owned() { if (this->release) this->release(this); }
};
}  // namespace

std::vector<Row> TableRows(const quixote::Table& table) {
  std::vector<Row> rows(1);
  for (const auto& field : table.schema().fields) rows[0].push_back(Quote(field.name) + " " + Quote(field.type.ToString()));
  Owned<ArrowArrayStream> stream;
  quixote::ExportTable(table, &stream);
  Owned<ArrowSchema> schema;
  if (stream.get_schema(&stream, &schema)) throw std::runtime_error(stream.get_last_error(&stream));
  for (;;) {
    Owned<ArrowArray> batch;
    if (stream.get_next(&stream, &batch)) throw std::runtime_error(stream.get_last_error(&stream));
    if (!batch.release) return rows;
    for (int64_t i = 0; i < batch.length; ++i) {
      auto& row = rows.emplace_back();
      for (int64_t c = 0; c < batch.n_children; ++c) row.push_back(CellText(*schema.children[c], *batch.children[c], i + batch.offset, false));
    }
  }
}
}  // namespace sqltest
