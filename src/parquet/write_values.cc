// SPDX-License-Identifier: MIT
#include "write_values.h"
#include "write_delta.h"
#include "write_runs.h"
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
  auto pack = [&]<class T, bool Date = false>() -> std::pair<Int128, Int128> {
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
      } else word = value;
      low = std::min(low, word);
      high = std::max(high, word);
      auto* dst = output.data() + i * sizeof(Word);
      std::memcpy(dst, &word, sizeof(Word));
      if constexpr (std::endian::native == std::endian::big) std::reverse(dst, dst + sizeof(Word));
    }
    return {low, high};
  };
  switch (type.id()) {
    case TypeId::kDate64: return pack.template operator()<int64_t, true>();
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

}  // namespace

bool NumberValues(std::span<const std::string_view> values, std::span<const std::byte> plain, bool add,
                  WriteDictionary& dictionary, std::span<uint32_t> numbers) {
  constexpr auto kBatch = WriteDictionary::kBatch;
  const size_t lane = plain.empty() ? 0 : plain.size() / values.size();
  std::array<int64_t, kBatch> words;
  for (size_t begin = 0; begin < values.size(); begin += kBatch) {
    const auto count = std::min(kBatch, values.size() - begin);
    if (!lane) {
      if (!dictionary.Number(values.subspan(begin, count), add, numbers.data() + begin)) return false;
      continue;
    }
    const auto* at = plain.data() + begin * lane;
    for (size_t i = 0; i < count; ++i) {
      if (lane == 4) {
        uint32_t word;
        std::memcpy(&word, at + i * 4, 4);
        words[i] = word;
      } else std::memcpy(&words[i], at + i * 8, 8);
    }
    if (!dictionary.Number(std::span(words).first(count), add, numbers.data() + begin)) return false;
  }
  return true;
}

void AppendEntries(const WriteDictionary& dictionary, size_t lane, Bytes& out) {
  for (const auto value : dictionary.texts()) AppendBytes(value, out);
  for (const auto word : dictionary.words()) {
    std::array<std::byte, 8> stored;
    if (lane == 4) {
      const auto half = static_cast<uint32_t>(word);
      std::memcpy(stored.data(), &half, 4);
    } else std::memcpy(stored.data(), &word, 8);
    out.insert(out.end(), stored.begin(), stored.begin() + lane);
  }
}

namespace {
unsigned NumberWidth(size_t entries) { return std::bit_width(static_cast<uint32_t>(entries - 1)); }
}  // namespace

size_t MostNumbersSize(size_t count, size_t entries) {
  const auto groups = (count + 7) / 8, header = groups * 2 + 1;
  return 1 + (std::bit_width(header) + 6) / 7 + groups * NumberWidth(entries);
}

void EncodeNumbers(std::span<const uint32_t> numbers, size_t entries, Bytes& out) {
  constexpr auto kBatch = WriteDictionary::kBatch;
  const auto width = NumberWidth(entries);
  out.clear();
  out.reserve(MostNumbersSize(numbers.size(), entries));
  out.push_back(std::byte(width));
  AppendRuns(out, numbers, width, [&](std::span<const uint32_t> values, std::span<std::byte> to) {
    for (size_t begin = 0; begin < values.size(); begin += kBatch)
      PackIds(values.subspan(begin, std::min(kBatch, values.size() - begin)), width, to.subspan(begin / 8 * width));
  });
}

namespace {
// The dictionary of a nested column can only grow while scanning the first page. Stop as soon
// as its payload plus the minimum packed run cannot beat the other encoding.
// Values of a fixed width come as the words of a PLAIN page.
bool TryDictionary(std::span<const std::string_view> values, bool first_page,
                   std::shared_ptr<WriteDictionary>& dict, Bytes& dictionary_page, size_t limit, Bytes& ids,
                   std::span<const std::byte> plain = {}) {
  constexpr auto kBatch = WriteDictionary::kBatch;
  auto* resource = ids.get_allocator().resource();
  if (first_page) dict = std::allocate_shared<WriteDictionary>(ids.get_allocator(), resource);
  if (!dict) return false;
  const size_t lane = plain.empty() ? 0 : plain.size() / values.size();
  if (!first_page && MostNumbersSize(values.size(), dict->size()) >= limit) return false;
  std::pmr::vector<uint32_t> numbers(values.size(), resource);
  // Many dictionaries lose with their first few values, so the first batches are small.
  for (size_t begin = 0, count, step = 16; begin < values.size(); begin += count, step = std::min(4 * step, kBatch)) {
    count = std::min(step, values.size() - begin);
    if (!NumberValues(values.subspan(begin, count), plain.subspan(begin * lane, count * lane), first_page, *dict,
                      std::span(numbers).subspan(begin, count)))
      return false;
    if (first_page && dict->bytes(lane) + MostNumbersSize(values.size(), dict->size()) >= limit) {
      dict.reset();
      return false;
    }
  }
  if (first_page) AppendEntries(*dict, lane, dictionary_page);
  EncodeNumbers(numbers, dict->size(), ids);
  return true;
}
}  // namespace
ValueEncoding EncodePageValues(Type type, std::span<const std::string_view> values, bool first_page,
                               std::shared_ptr<WriteDictionary>& dictionary, Bytes& dictionary_page, Bytes& output,
                               int64_t& byte_array_data_bytes, bool try_dictionary) {
  auto* resource = output.get_allocator().resource();
  ValueEncoding best = Plain;
  if (values.empty()) { output.clear(); return best; }
  if (!type.has_byte_offsets()) {
    Bytes delta(resource), ids(resource);
    if constexpr (std::endian::native == std::endian::little) {
      if ((type == Type::Int32 || type == Type::Date64()) && TryEncodeDelta(output, 32, delta))
        best = Delta;
    }
    const auto limit = best == Delta ? delta.size() : output.size();
    if (try_dictionary && TryDictionary(values, first_page, dictionary, dictionary_page, limit, ids, output)) {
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
    if (try_dictionary && TryDictionary(values, first_page, dictionary, dictionary_page, best_size, ids)) {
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
