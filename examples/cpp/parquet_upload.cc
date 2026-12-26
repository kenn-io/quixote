// SPDX-License-Identifier: MIT
#include <quixote/file.h>
#include <quixote/parquet.h>
#include <quixote/sql.h>
#include <cstddef>
#include <iostream>
#include <memory>
#include <span>
#include <string>
#include <vector>

using namespace quixote;

// Stands for an object store that takes a file in parts and shows it when all of them are there.
struct Store {
  std::vector<std::string> parts;
  bool visible = false;
};

class Upload : public OutputFile {
 public:
  explicit Upload(Store& store) : store_(store) {}
  void Write(std::span<const std::byte> bytes, const CancelToken& cancel) override {
    // The bytes are valid only during this call, and come in pieces of any size.
    part_.append(reinterpret_cast<const char*>(bytes.data()), bytes.size());
    if (part_.size() >= 8 << 20 && !cancel.cancelled()) Send();
  }
  void Finish(const CancelToken&) override {
    Send();
    store_.visible = true;
  }
  void Abandon() noexcept override { store_.parts.clear(); }

 private:
  void Send() { store_.parts.push_back(std::move(part_)); part_.clear(); }
  Store& store_;
  std::string part_;
};

int main() {
  Session session(Runtime::Make());
  const auto orders = session.Sql("SELECT * FROM (VALUES (1, 20.5), (2, 7.25), (3, NULL)) AS orders(id, price)");
  Store store;
  const auto file = WriteParquet(orders, std::make_shared<Upload>(store), {.field_ids = {{1}, {2}}});

  std::cout << "rows=" << file.rows << " parts=" << store.parts.size() << " visible=" << store.visible << "\n";
  // This is what a catalog keeps, to find the columns and to skip files that cannot have a wanted row.
  for (const auto& column : file.columns) {
    std::cout << column.path.front() << ": id=" << *column.field_id << " nulls=" << column.nulls;
    if (column.min && column.max) std::cout << " from " << column.min->ToString() << " to " << column.max->ToString();
    std::cout << "\n";
  }
}
