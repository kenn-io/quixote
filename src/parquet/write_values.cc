// SPDX-License-Identifier: MIT
#include "write_values.h"
#include "write_delta.h"
#include "temporal.h"
#include <array>
#include <bit>

namespace quixote::detail::parquet_write {
namespace {
template <typename T>
T LoadInteger(std::string_view value) {
  T n;
  std::memcpy(&n, value.data(), sizeof(n));
  return n;
}
}
std::pair<Int128, Int128> PackIntegers(Type type, std::span<const std::string_view> values, Bytes& output) {
  auto pack = [&]<class T, bool Date = false, bool Seconds = false>() -> std::pair<Int128, Int128> {
    using Word = std::conditional_t<Date || sizeof(T) < 4, int32_t, T>;
    if (values.size() > INT32_MAX / sizeof(Word))
      throw EngineError(ErrorCode::ResourceLimit, "Parquet page exceeds format limit");
    output.resize(values.size() * sizeof(Word));
    Word low = std::numeric_limits<Word>::max(), high = std::numeric_limits<Word>::lowest();
    for (size_t i = 0; i < values.size(); ++i) {
      const T value = LoadInteger<T>(values[i]);
      Word word;
      if constexpr (Date) {
        if (value % 86400000) throw EngineError(ErrorCode::Invalid, "Parquet DATE requires midnight Date64 values");
        const auto day = value / 86400000;
        if (day < INT32_MIN || day > INT32_MAX) throw EngineError(ErrorCode::Invalid, "Parquet DATE overflow");
        word = static_cast<Word>(day);
      } else if constexpr (Seconds) {
        if (value > std::numeric_limits<T>::max() / 1000 || value < std::numeric_limits<T>::min() / 1000)
          throw EngineError(ErrorCode::Invalid, "Parquet has no seconds, and this " + type.ToString() + " value is too large in milliseconds");
        word = value * 1000;
      } else word = value;
      low = std::min(low, word);
      high = std::max(high, word);
      auto* dst = output.data() + i * sizeof(Word);
      std::memcpy(dst, &word, sizeof(Word));
      if constexpr (std::endian::native == std::endian::big) std::reverse(dst, dst + sizeof(Word));
    }
    return {low, high};
  };
  if (type.is_time()) {
    const auto range = type.unit() == TimeUnit::Second ? pack.template operator()<int32_t, false, true>()
                       : type.id() == TypeId::kTime32  ? pack.template operator()<int32_t>()
                                                       : pack.template operator()<int64_t>();
    const auto ticks = TicksPerSecond(type.unit() == TimeUnit::Second ? TimeUnit::Milli : type.unit());
    if (!values.empty() && (range.first < 0 || range.second >= 86'400 * Int128(ticks)))
      throw EngineError(ErrorCode::Invalid, "Parquet TIME requires values from 00:00:00 to before 24:00:00");
    return range;
  }
  switch (type.id()) {
    case TypeId::kDate64: return pack.template operator()<int64_t, true>();
    case TypeId::Timestamp:
      return type.unit() == TimeUnit::Second ? pack.template operator()<int64_t, false, true>() : pack.template operator()<int64_t>();
    case TypeId::Int8: return pack.template operator()<int8_t>();
    case TypeId::UInt8: return pack.template operator()<uint8_t>();
    case TypeId::Int16: return pack.template operator()<int16_t>();
    case TypeId::UInt16: return pack.template operator()<uint16_t>();
    case TypeId::Date32: case TypeId::Int32: return pack.template operator()<int32_t>();
    case TypeId::UInt32: return pack.template operator()<uint32_t>();
    case TypeId::UInt64: return pack.template operator()<uint64_t>();
    default: return pack.template operator()<int64_t>();
  }
}
namespace {
void AppendBytes(std::string_view value, Bytes& out) {
  if (value.size() + 4 > size_t(INT32_MAX) - out.size())
    throw EngineError(ErrorCode::ResourceLimit, "Parquet page exceeds format limit");
  const uint32_t size = value.size();
  for (unsigned shift = 0; shift < 32; shift += 8) out.push_back(std::byte(size >> shift));
  auto bytes = std::as_bytes(std::span(value));
  out.insert(out.end(), bytes.begin(), bytes.end());
}

// A dictionary can only grow while scanning the first page. Stop as soon
// as its payload plus the minimum packed run cannot beat the other encoding.
bool TryDictionary(Type type, std::span<const std::string_view> values, bool first_page,
                   std::shared_ptr<WriteDictionary>& dict, Bytes& dictionary_page, size_t limit, Bytes& ids,
                   std::span<const std::byte> plain = {}) {
  if (first_page) dict = std::allocate_shared<WriteDictionary>(ids.get_allocator());
  if (!dict) return false;
  const auto groups = (values.size() + 7) / 8;
  const auto header = groups * 2 + 1;
  const auto prefix = 1 + (std::bit_width(header) + 6) / 7;  // bit width and varint run length
  auto width = [&] { return std::bit_width(static_cast<uint32_t>(dict->size() - 1)); };
  if (first_page) {
    size_t bytes = 0;
    for (auto value : values) {
      if (dict->try_emplace(value, dict->size()).second) {
        bytes += type.integer_bits() ? std::max<size_t>(4, value.size())
                                     : value.size() + (type.has_byte_offsets() ? 4 : 0);
        if (bytes + prefix + groups * width() >= limit) {
          dict.reset();
          return false;
        }
      }
    }
    dictionary_page.reserve(bytes);
  }
  const auto bits = width();
  const auto size = prefix + groups * bits;
  if (size >= limit) return false;
  ids.clear();
  ids.reserve(size);
  ids.push_back(std::byte(bits));
  auto h = header;
  while (h >= 128) {
    ids.push_back(std::byte((h & 127) | 128));
    h >>= 7;
  }
  ids.push_back(std::byte(h));
  ids.resize(size);
  uint32_t next = 0;
  std::array<uint32_t, 256> batch;
  for (size_t offset = 0; offset < values.size(); offset += batch.size()) {
    const auto count = std::min(batch.size(), values.size() - offset);
    for (size_t i = 0; i < count; ++i) {
      const auto value = values[offset + i];
      const auto it = dict->find(value);
      if (it == dict->end()) return false;
      batch[i] = it->second;
      if (first_page && it->second == next) {
        if (type.has_byte_offsets()) AppendBytes(value, dictionary_page);
        else {
          const size_t lane = plain.size() / values.size();
          const auto word = plain.subspan((offset + i) * lane, lane);
          dictionary_page.insert(dictionary_page.end(), word.begin(), word.end());
        }
        ++next;
      }
    }
    PackIds(std::span(batch).first(count), bits, std::span(ids).subspan(prefix + offset / 8 * bits));
  }
  return true;
}
}  // namespace
ValueEncoding EncodePageValues(Type type, std::span<const std::string_view> values, bool first_page,
                               std::shared_ptr<WriteDictionary>& dictionary, Bytes& dictionary_page, Bytes& output,
                               int64_t& byte_array_data_bytes) {
  auto* resource = output.get_allocator().resource();
  ValueEncoding best = Plain;
  if (values.empty()) { output.clear(); return best; }
  if (!type.has_byte_offsets()) {
    Bytes delta(resource), ids(resource);
    if constexpr (std::endian::native == std::endian::little) {
      if ((type == Type::Int32 || type == Type::Date64() || type.id() == TypeId::kTime32) && TryEncodeDelta(output, 32, delta))
        best = Delta;
    }
    const auto limit = best == Delta ? delta.size() : output.size();
    if (TryDictionary(type, values, first_page, dictionary, dictionary_page, limit, ids, output)) {
      output.swap(ids);
      return Dictionary;
    }
    if (best == Delta) output.swap(delta);
  } else {
    Bytes trial(resource);
    std::pmr::vector<int32_t> lengths(resource), prefixes(resource);
    std::string_view previous;
    size_t plain_size = 0, prefix_size = 0;
    lengths.reserve(values.size());
    prefixes.reserve(values.size());
    for (auto v : values) {
      if (v.size() + 4 > size_t(INT32_MAX) - plain_size)
        throw EngineError(ErrorCode::ResourceLimit, "Parquet page exceeds format limit");
      plain_size += 4 + v.size();
      lengths.push_back(v.size());
      const auto prefix = std::mismatch(v.begin(), v.end(), previous.begin(), previous.end()).first - v.begin();
      prefixes.push_back(prefix);
      prefix_size += prefix;
      previous = v;
    }
    const auto data_size = plain_size - 4 * values.size();
    byte_array_data_bytes += data_size;
    EncodeDelta(std::as_bytes(std::span(lengths)), 32, output);
    size_t best_size = plain_size;
    if (output.size() + data_size < best_size) {
      best = DeltaLength;
      best_size = output.size() + data_size;
    }
    for (size_t i = 0; i < lengths.size(); ++i) lengths[i] -= prefixes[i];
    EncodeDelta(std::as_bytes(std::span(prefixes)), 32, trial);
    Bytes suffix_lengths(resource);
    EncodeDelta(std::as_bytes(std::span(lengths)), 32, suffix_lengths);
    const auto suffix_size = trial.size() + suffix_lengths.size() + (data_size - prefix_size);
    if (suffix_size < best_size) {
      best = DeltaBytes;
      best_size = suffix_size;
    }
    Bytes ids(resource);
    if (TryDictionary(type, values, first_page, dictionary, dictionary_page, best_size, ids)) {
      output.swap(ids);
      return Dictionary;
    }
    // The length streams determine the winner before we copy any string data.
    output.reserve(best_size);
    if (best == Plain) {
      output.clear();
      for (auto value : values) AppendBytes(value, output);
    } else {
      if (best == DeltaBytes) {
        output.assign(trial.begin(), trial.end());
        output.insert(output.end(), suffix_lengths.begin(), suffix_lengths.end());
      }
      const size_t header = output.size();
      output.resize(best_size);
      auto* dst = output.data() + header;
      for (size_t i = 0; i < values.size(); ++i) {
        const auto value = values[i].substr(best == DeltaBytes ? prefixes[i] : 0);
        if (value.empty()) continue;
        std::memcpy(dst, value.data(), value.size());
        dst += value.size();
      }
    }
  }
  return best;
}
}  // namespace quixote::detail::parquet_write
