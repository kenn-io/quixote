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
// Values of a fixed width come as the words of a PLAIN page.
bool TryDictionary(std::span<const std::string_view> values, bool first_page,
                   std::shared_ptr<WriteDictionary>& dict, Bytes& dictionary_page, size_t limit, Bytes& ids,
                   std::span<const std::byte> plain = {}) {
  constexpr auto kBatch = WriteDictionary::kBatch;
  auto* resource = ids.get_allocator().resource();
  if (first_page) dict = std::allocate_shared<WriteDictionary>(ids.get_allocator(), resource);
  if (!dict) return false;
  const bool texts = plain.empty();
  const size_t lane = texts ? 0 : plain.size() / values.size();
  const auto groups = (values.size() + 7) / 8;
  const auto header = groups * 2 + 1;
  const auto prefix = 1 + (std::bit_width(header) + 6) / 7;  // bit width and varint run length
  const auto width = [&] { return std::bit_width(static_cast<uint32_t>(dict->size() - 1)); };
  if (!first_page && prefix + groups * width() >= limit) return false;

  std::pmr::vector<uint32_t> numbers(values.size(), resource);
  std::array<int64_t, kBatch> words;
  size_t bytes = 0;
  // Many dictionaries lose with their first few values, so the first batches are small.
  for (size_t begin = 0, count, step = 16; begin < values.size(); begin += count, step = std::min(4 * step, kBatch)) {
    count = std::min(step, values.size() - begin);
    const auto known = dict->size();
    if (texts) {
      if (!dict->Number(values.subspan(begin, count), first_page, numbers.data() + begin)) return false;
    } else {
      const auto* at = plain.data() + begin * lane;
      for (size_t i = 0; i < count; ++i) {
        if (lane == 4) {
          uint32_t word;
          std::memcpy(&word, at + i * 4, 4);
          words[i] = word;
        } else std::memcpy(&words[i], at + i * 8, 8);
      }
      if (!dict->Number(std::span(words).first(count), first_page, numbers.data() + begin)) return false;
    }
    if (!first_page) continue;
    if (texts) for (const auto value : dict->texts().subspan(known)) bytes += value.size() + 4;
    else bytes += (dict->size() - known) * lane;
    if (bytes + prefix + groups * width() >= limit) {
      dict.reset();
      return false;
    }
  }
  if (first_page) {
    dictionary_page.reserve(bytes);
    for (const auto value : dict->texts()) AppendBytes(value, dictionary_page);
    for (const auto word : dict->words()) {
      std::array<std::byte, 8> stored;
      if (lane == 4) {
        const auto half = static_cast<uint32_t>(word);
        std::memcpy(stored.data(), &half, 4);
      } else std::memcpy(stored.data(), &word, 8);
      dictionary_page.insert(dictionary_page.end(), stored.begin(), stored.begin() + lane);
    }
  }

  const auto bits = width();
  ids.clear();
  ids.reserve(prefix + groups * bits);
  ids.push_back(std::byte(bits));
  auto h = header;
  while (h >= 128) {
    ids.push_back(std::byte((h & 127) | 128));
    h >>= 7;
  }
  ids.push_back(std::byte(h));
  ids.resize(prefix + groups * bits);
  for (size_t begin = 0; begin < numbers.size(); begin += kBatch)
    PackIds(std::span(numbers).subspan(begin, std::min(kBatch, numbers.size() - begin)), bits,
            std::span(ids).subspan(prefix + begin / 8 * bits));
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
    if (TryDictionary(values, first_page, dictionary, dictionary_page, limit, ids, output)) {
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
    if (TryDictionary(values, first_page, dictionary, dictionary_page, best_size, ids)) {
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
