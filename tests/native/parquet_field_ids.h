// SPDX-License-Identifier: MIT
#pragma once
// Changes the footer of a Parquet file, for example to put field IDs there, which our writer cannot do yet.
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <map>
#include <memory>
#include <string>

#include "check.h"
#include "parquet_files.h"
#include "vendor/parquet/parquet_types.h"
#include "vendor/thrift/protocol/TCompactProtocol.h"
#include "vendor/thrift/transport/TBufferTransports.h"

namespace quixote::test {
// The same file with what `edit` makes of its footer.
template <class Edit>
std::shared_ptr<const Bytes> WithFooter(const Bytes& file, const Edit& edit) {
  namespace format = quixote::detail::parquet_format;
  using Transport = quixote_thrift::thrift::transport::TMemoryBuffer;
  using Protocol = quixote_thrift::thrift::protocol::TCompactProtocolT<Transport>;
  uint32_t length;
  std::memcpy(&length, file.data() + file.size() - 8, 4);
  const size_t start = file.size() - 8 - length;
  auto* bytes = reinterpret_cast<uint8_t*>(const_cast<std::byte*>(file.data())) + start;
  format::FileMetaData footer;
  Protocol in(std::make_shared<Transport>(bytes, length, Transport::OBSERVE));
  footer.read(&in);
  edit(footer);
  const auto encoded = std::make_shared<Transport>();
  Protocol out(encoded);
  footer.write(&out);
  const auto text = encoded->getBufferAsString();
  auto result = std::make_shared<Bytes>(file.begin(), file.begin() + static_cast<std::ptrdiff_t>(start));
  const auto add = [&](const void* data, size_t size) {
    const auto* from = static_cast<const std::byte*>(data);
    result->insert(result->end(), from, from + size);
  };
  const auto size = static_cast<uint32_t>(text.size());
  add(text.data(), text.size());
  add(&size, 4);
  add("PAR1", 4);
  return result;
}

using Ids = std::map<std::string, int32_t>;  // By the path of a field, such as "st.x" or "l.list.element".

// The same file with these field IDs and no others.
inline std::shared_ptr<const Bytes> WithIds(const Bytes& file, const Ids& ids) {
  return WithFooter(file, [&](quixote::detail::parquet_format::FileMetaData& footer) {
    size_t used = 0;
    const auto visit = [&](auto& self, size_t& at, const std::string& parent) -> void {
      auto& field = footer.schema[at++];
      const auto path = at == 1 ? std::string() : parent.empty() ? field.name : parent + "." + field.name;
      field.__isset.field_id = false;
      if (const auto id = ids.find(path); id != ids.end()) {
        field.__set_field_id(id->second);
        ++used;
      }
      const int children = field.__isset.num_children ? field.num_children : 0;
      for (int i = 0; i < children; ++i) self(self, at, path);
    };
    size_t at = 0;
    visit(visit, at, "");
    CHECK(used == ids.size());
  });
}
}  // namespace quixote::test
