// SPDX-License-Identifier: MIT
#include "arrow_schema.h"
#include "Message_generated.h"
#include "quixote/error.h"
#include <algorithm>
#include <array>
#include <cstring>

namespace quixote::detail {
namespace {
namespace ipc = org::apache::arrow::flatbuf;
namespace fb = flatbuffers;
constexpr std::string_view alphabet = "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";

[[noreturn]] void Invalid() { throw EngineError(ErrorCode::Invalid, "invalid Parquet ARROW:schema metadata"); }

std::string Base64(std::span<const uint8_t> in) {
  std::string out;
  out.reserve(4 * ((in.size() + 2) / 3));
  for (size_t i = 0; i < in.size(); i += 3) {
    uint32_t v = uint32_t(in[i]) << 16;
    if (i + 1 < in.size()) v |= uint32_t(in[i + 1]) << 8;
    if (i + 2 < in.size()) v |= in[i + 2];
    out.push_back(alphabet[v >> 18]);
    out.push_back(alphabet[(v >> 12) & 63]);
    out.push_back(i + 1 < in.size() ? alphabet[(v >> 6) & 63] : '=');
    out.push_back(i + 2 < in.size() ? alphabet[v & 63] : '=');
  }
  return out;
}

std::vector<uint8_t> Unbase64(std::string_view in) {
  if (in.empty() || in.size() % 4) Invalid();
  static constexpr auto digits = [] {
    std::array<uint8_t, 256> d{};
    d.fill(255);
    for (size_t i = 0; i < alphabet.size(); ++i) d[uint8_t(alphabet[i])] = i;
    return d;
  }();
  std::vector<uint8_t> out;
  out.reserve(in.size() / 4 * 3);
  for (size_t i = 0; i < in.size(); i += 4) {
    const auto n = i + 4 == in.size() ? 4 - (in[i+3] == '=') - (in[i+2] == '=') : 4;
    uint32_t v = 0;
    for (int j = 0; j < 4; ++j) {
      v <<= 6;
      if (j < n) {
        auto d = digits[uint8_t(in[i+j])];
        if (d == 255) Invalid();
        v |= d;
      } else if (in[i+j] != '=') Invalid();
    }
    out.push_back(v >> 16);
    if (n > 2) out.push_back(v >> 8);
    if (n > 3) out.push_back(v);
  }
  return out;
}

std::pair<ipc::Type, fb::Offset<void>> ArrowType(fb::FlatBufferBuilder& b, Type t) {
  if (t.id() == TypeId::kMap) return {ipc::Type_Map, ipc::CreateMap(b, t.keys_sorted()).Union()};
  if (t.id() == TypeId::kStruct) return {ipc::Type_Struct_, ipc::CreateStruct_(b).Union()};
  if (t.id() == TypeId::kList) return {ipc::Type_List, ipc::CreateList(b).Union()};
  if (t.id() == TypeId::kLargeList) return {ipc::Type_LargeList, ipc::CreateLargeList(b).Union()};
  if (t.integer_bits()) return {ipc::Type_Int, ipc::CreateInt(b, t.integer_bits(), !t.is_unsigned_integer()).Union()};
  if (t.is_floating()) return {ipc::Type_FloatingPoint, ipc::CreateFloatingPoint(
      b, t == Type::Float32 ? ipc::Precision_SINGLE : ipc::Precision_DOUBLE).Union()};
  if (t.is_date()) return {ipc::Type_Date, ipc::CreateDate(b, t == Type::Date32 ? ipc::DateUnit_DAY : ipc::DateUnit_MILLISECOND).Union()};
  if (t == Type::Boolean) return {ipc::Type_Bool, ipc::CreateBool(b).Union()};
  if (t == Type::LargeUtf8()) return {ipc::Type_LargeUtf8, ipc::CreateLargeUtf8(b).Union()};
  if (t == Type::LargeBinary()) return {ipc::Type_LargeBinary, ipc::CreateLargeBinary(b).Union()};
  if (t == Type::Utf8) return {ipc::Type_Utf8, ipc::CreateUtf8(b).Union()};
  if (t == Type::Binary()) return {ipc::Type_Binary, ipc::CreateBinary(b).Union()};
  if (t.id() == TypeId::Timestamp || t.is_time()) {
    // The unit in the file, which has no seconds.
    const auto unit = t.unit() == TimeUnit::Micro ? ipc::TimeUnit_MICROSECOND
                      : t.unit() == TimeUnit::Nano ? ipc::TimeUnit_NANOSECOND : ipc::TimeUnit_MILLISECOND;
    if (t.is_time()) return {ipc::Type_Time, ipc::CreateTime(b, unit, t.id() == TypeId::kTime32 ? 32 : 64).Union()};
    return {ipc::Type_Timestamp, ipc::CreateTimestamp(b, unit, t.timezone().empty() ? 0 : b.CreateString("UTC")).Union()};
  }
  if (t.is_duration()) {
    constexpr std::array units{ipc::TimeUnit_MICROSECOND, ipc::TimeUnit_MILLISECOND, ipc::TimeUnit_SECOND, ipc::TimeUnit_NANOSECOND};
    return {ipc::Type_Duration, ipc::CreateDuration(b, units[static_cast<size_t>(t.unit())]).Union()};
  }
  if (t.id() == TypeId::Decimal128) return {ipc::Type_Decimal, ipc::CreateDecimal(b, t.precision(), t.scale()).Union()};
  throw EngineError(ErrorCode::Type, "unsupported Arrow IPC field");
}
}

std::string EncodeArrowSchema(const Schema& schema) {
  fb::FlatBufferBuilder b;
  auto encode = [&](auto& self, std::span<const Field> input) -> fb::Offset<fb::Vector<fb::Offset<ipc::Field>>> {
    std::vector<fb::Offset<ipc::Field>> fields;
    for (const auto& f : input) {
      auto children = self(self, f.type.fields());
      const auto [kind, value] = ArrowType(b, f.type);
      fields.push_back(ipc::CreateField(b, b.CreateString(f.name), f.nullable, kind, value, 0, children));
    }
    return b.CreateVector(fields);
  };
  const auto fields = encode(encode, schema.fields);
  const auto arrow = ipc::CreateSchema(b, ipc::Endianness_Little, fields);
  b.Finish(ipc::CreateMessage(b, ipc::MetadataVersion_V5, ipc::MessageHeader_Schema, arrow.Union()));
  const auto size = (size_t(b.GetSize()) + 7) & ~size_t{7};
  if (size > INT32_MAX) throw EngineError(ErrorCode::ResourceLimit, "Arrow IPC schema exceeds format limit");
  std::vector<uint8_t> frame(8 + size);
  std::fill_n(frame.begin(), 4, 255);
  for (size_t i = 0; i < 4; ++i) frame[4+i] = size >> (8*i);
  std::memcpy(frame.data() + 8, b.GetBufferPointer(), b.GetSize());
  return Base64(frame);
}

std::vector<ArrowFieldHint> ReadArrowHints(std::string_view encoded, size_t max_name_bytes) {
  const auto frame = Unbase64(encoded);
  if (frame.size() < 8) Invalid();
  auto word = [&](size_t i) { return fb::ReadScalar<uint32_t>(frame.data() + i); };
  const size_t prefix = word(0) == UINT32_MAX ? 8 : 4;
  const auto size = word(prefix - 4);
  if (size != frame.size() - prefix || size >= FLATBUFFERS_MAX_BUFFER_SIZE) Invalid();
  const auto* data = frame.data() + prefix;
  fb::Verifier verifier(data, size);
  if (!ipc::VerifyMessageBuffer(verifier)) Invalid();
  const auto* arrow = ipc::GetMessage(data)->header_as_Schema();
  if (!arrow || !arrow->fields()) Invalid();
  // The verifier bounds the depth and the number of tables. But several fields can refer to one table or one
  // name in the buffer, and each hint has a copy of its name. So a few kilobytes can stand for gigabytes.
  size_t name_bytes = 0;
  auto read = [&](auto& self, const ipc::Field& f) -> ArrowFieldHint {
    name_bytes += f.name() ? f.name()->size() : 0;
    if (name_bytes > max_name_bytes) Invalid();
    ArrowFieldHint hint{f.name() ? f.name()->str() : ""};
    switch (f.type_type()) {
      case ipc::Type_LargeUtf8: hint.kind = TypeId::kLargeUtf8; break;
      case ipc::Type_LargeBinary: hint.kind = TypeId::kLargeBinary; break;
      case ipc::Type_LargeList: hint.kind = TypeId::kLargeList; break;
      case ipc::Type_Map:
        if (!f.type_as_Map()) Invalid();
        hint.kind = TypeId::kMap;
        hint.sorted = f.type_as_Map()->keysSorted();
        break;
      case ipc::Type_Duration: {
        if (!f.type_as_Duration()) Invalid();
        const auto unit = f.type_as_Duration()->unit();
        hint.kind = TypeId::kDuration;
        hint.unit = unit == ipc::TimeUnit_SECOND ? TimeUnit::Second : unit == ipc::TimeUnit_MILLISECOND ? TimeUnit::Milli :
                    unit == ipc::TimeUnit_NANOSECOND ? TimeUnit::Nano : TimeUnit::Micro;
        break;
      }
      default: break;
    }
    if (f.children()) for (auto* child : *f.children()) hint.children.push_back(self(self, *child));
    return hint;
  };
  std::vector<ArrowFieldHint> fields;
  for (const auto* f : *arrow->fields()) fields.push_back(read(read, *f));
  return fields;
}
}
