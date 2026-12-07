// SPDX-License-Identifier: MIT
#include "vortex/file_sink.h"

#include "interchange/internal.h"

namespace quixote::detail::vortex {
namespace {
std::string Quoted(const std::string& path) { return "'" + path + "'"; }
}  // namespace

FileSink::FileSink(const SessionHandle& session, const std::string& path, const Schema& schema)
    : session_(session.get()), path_(path) {
  ArrowSchema arrow{};
  interop::WriteSchema(schema, &arrow);
  ErrorSlot error;
  // Consumes the Arrow schema.
  DtypeHandle dtype(vx_dtype_from_arrow_schema(session_, &arrow, error.out()));
  error.Check("convert schema for Vortex file " + Quoted(path_), ErrorCode::Type);
  sink_ = vx_array_sink_open_file(session_, View(path_), dtype.get(), error.out());
  error.Check("create Vortex file " + Quoted(path_), ErrorCode::IO);
  if (!sink_) throw EngineError(ErrorCode::IO, "create Vortex file " + Quoted(path_));
}

FileSink::~FileSink() { Abort(); }

void FileSink::Push(const Batch& batch) {
  if (!sink_) throw EngineError(ErrorCode::Internal, "Vortex sink is closed");
  ArrowSchema schema{};
  ArrowArray array{};
  interop::WriteSchema(batch.schema(), &schema);
  try {
    interop::WriteArray(batch, &array);
  } catch (...) {
    interop::Release(&schema);
    throw;
  }
  ErrorSlot error;
  // Consumes both Arrow structs. A record batch has no top-level validity.
  ArrayHandle converted(vx_array_from_arrow(session_, &array, &schema, false, error.out()));
  error.Check("convert batch for Vortex file " + Quoted(path_), ErrorCode::Type);
  vx_array_sink_push(sink_, converted.get(), error.out());
  error.Check("write Vortex file " + Quoted(path_), ErrorCode::IO);
}

void FileSink::Close() {
  if (!sink_) throw EngineError(ErrorCode::Internal, "Vortex sink is closed");
  ErrorSlot error;
  vx_array_sink_close(std::exchange(sink_, nullptr), error.out());
  error.Check("finish Vortex file " + Quoted(path_), ErrorCode::IO);
}

void FileSink::Abort() noexcept {
  if (sink_) vx_array_sink_abort(std::exchange(sink_, nullptr));
}
}  // namespace quixote::detail::vortex
