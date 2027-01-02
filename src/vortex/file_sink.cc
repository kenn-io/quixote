// SPDX-License-Identifier: MIT
#include "vortex/file_sink.h"

#include "file_error.h"
#include "interchange/internal.h"

namespace quixote::detail::vortex {
namespace {
std::string Quoted(const std::string& path) { return "'" + path + "'"; }

// Counts the array in `count` until it is released.
void CountUntilReleased(ArrowArray& array, std::shared_ptr<std::atomic<size_t>> count) {
  struct Counted {
    ArrowArray array;
    std::shared_ptr<std::atomic<size_t>> count;
  };
  auto* counted = new Counted{array, std::move(count)};
  ++*counted->count;
  array.private_data = counted;
  array.release = [](ArrowArray* released) {
    const std::unique_ptr<Counted> inner(static_cast<Counted*>(released->private_data));
    interop::Release(&inner->array);
    --*inner->count;
    released->release = nullptr;
  };
}

// Vortex has no threads of its own. It runs its tasks while somebody waits for the result of a call, also those that drop
// what an aborted file holds. A file that cannot be created is such a call. It takes no other work, and leaves nothing.
void RunVortexTasks(const vx_session* session) {
  const DtypeHandle dtype(vx_dtype_new_null());
  ErrorSlot opened, closed;
  if (auto* sink = vx_array_sink_open_file(session, View(std::string_view("")), dtype.get(), opened.out()))
    vx_array_sink_close(sink, closed.out());
}
}  // namespace

FileSink::FileSink(const SessionHandle& session, const std::string& path, const Schema& schema, const std::string& target)
    : session_(session.get()), target_(target.empty() ? path : target) {
  ArrowSchema arrow{};
  interop::WriteSchema(schema, &arrow);
  ErrorSlot error;
  // Consumes the Arrow schema.
  DtypeHandle dtype(vx_dtype_from_arrow_schema(session_, &arrow, error.out()));
  error.Check("convert schema for Vortex file " + Quoted(target_), ErrorCode::Type);
  sink_ = vx_array_sink_open_file(session_, View(path), dtype.get(), error.out());
  error.CheckFile("create Vortex file", target_);
  if (!sink_) throw FileError(std::errc::io_error, "create Vortex file", target_);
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
  try {
    CountUntilReleased(array, unreleased_);
  } catch (...) {
    interop::Release(&schema);
    interop::Release(&array);
    throw;
  }
  ErrorSlot error;
  // Consumes both Arrow structs. A record batch has no top-level validity.
  ArrayHandle converted(vx_array_from_arrow(session_, &array, &schema, false, error.out()));
  error.Check("convert batch for Vortex file " + Quoted(target_), ErrorCode::Type);
  vx_array_sink_push(sink_, converted.get(), error.out());
  error.CheckFile("write Vortex file", target_);
}

void FileSink::Close() {
  if (!sink_) throw EngineError(ErrorCode::Internal, "Vortex sink is closed");
  ErrorSlot error;
  vx_array_sink_close(std::exchange(sink_, nullptr), error.out());
  error.CheckFile("finish Vortex file", target_);
}

void FileSink::Abort() noexcept {
  if (!sink_) return;
  vx_array_sink_abort(std::exchange(sink_, nullptr));
  // Once is enough, unless another thread runs one of these tasks at this moment. Then that thread frees the batch.
  for (int i = 0; i < 3 && *unreleased_; ++i) RunVortexTasks(session_);
}
}  // namespace quixote::detail::vortex
