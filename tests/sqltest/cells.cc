// SPDX-License-Identifier: MIT
#include "cells.h"

#include <stdexcept>

#include "command/cells.h"
#include "quixote/interchange.h"

namespace sqltest {
using quixote::command::Owned;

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
      for (int64_t c = 0; c < batch.n_children; ++c)
        row.push_back(quixote::command::CellText(*schema.children[c], *batch.children[c], i + batch.offset, Quote));
    }
  }
}
}  // namespace sqltest
