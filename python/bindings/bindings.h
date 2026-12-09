// SPDX-License-Identifier: MIT
#pragma once
#include <nanobind/nanobind.h>
#include <memory>
#include <optional>
#include "quixote/interchange.h"
#include "query.h"

namespace quixote::python {
namespace nb = nanobind;
// Destructors and foreign C consumers may arrive with or without the GIL.
class WithoutGil {
 public:
  WithoutGil() : state_(PyGILState_Check() ? PyEval_SaveThread() : nullptr) {}
  ~WithoutGil() { if (state_) PyEval_RestoreThread(state_); }
 private:
  PyThreadState* state_;
};
struct PyRuntime {
  std::shared_ptr<Runtime> value;
  ~PyRuntime() { WithoutGil unlock; value.reset(); }
};
struct PySession {
  std::shared_ptr<Session> value;
  std::shared_ptr<Runtime> runtime;
  ~PySession() { WithoutGil unlock; value.reset(); runtime.reset(); }
};
struct PyQuery {
  std::optional<Query> value;
  std::shared_ptr<Session> session;
  PyQuery(Query query, std::shared_ptr<Session> owner)
      : value(std::move(query)), session(std::move(owner)) {}
  ~PyQuery() { WithoutGil unlock; value.reset(); session.reset(); }
};
struct PyStream {
  std::optional<ResultStream> value;
  std::shared_ptr<Session> session;
  std::shared_ptr<detail::ProfileCompletion> completion;
  bool busy = false;
  PyStream(ResultStream stream, std::shared_ptr<Session> owner)
      : value(std::move(stream)), session(std::move(owner)), completion(detail::QueryAccess::Completion(*value)) {}
  ~PyStream() { WithoutGil unlock; value.reset(); session.reset(); }
};
struct PyGroupedQuery {
  PyGroupedQuery(Query value, std::shared_ptr<Session> owner, std::vector<Expr> keys)
      : query(std::move(value), std::move(owner)), keys(std::move(keys)) {}
  PyQuery query;
  std::vector<Expr> keys;
};
struct Busy {
  explicit Busy(PyStream& stream) : stream(stream) {
    if (stream.busy) throw nb::value_error("stream is already in use");
    if (!stream.value) throw nb::value_error("stream is closed or exported");
    stream.busy = true;
  }
  ~Busy() { stream.busy = false; }
  PyStream& stream;
};
bool IsPolarsLazyFrame(nb::handle input);
std::unique_ptr<PyQuery> FromArrow(PySession& session, nb::handle input);
std::unique_ptr<PyQuery> FromPolars(PySession& session, nb::handle input);
// A Python producer's exception on its way through the engine, which may keep the
// error and rethrow it on later calls. Copies share one holder, so restoring the Python
// exception once releases its traceback even where std::rethrow_exception throws a
// copy (MSVC). A copy that kept the traceback would keep the producer's frames alive.
class PythonProducerError : public std::exception {
 public:
  explicit PythonProducerError(std::exception_ptr error)
      : holder_(std::make_shared<std::exception_ptr>(std::move(error))) {}
  const char* what() const noexcept override { return "Python Arrow producer failed"; }
  // Sets the Python error indicator. Requires the GIL.
  void Restore() const;

 private:
  std::shared_ptr<std::exception_ptr> holder_;
};

void BindTypes(nb::module_& module);
nb::object ExportBatch(const Batch&, nb::handle requested_schema);
nb::object ExportResult(const Table&, nb::handle requested_schema);
nb::object ExportCursor(PyStream&, nb::handle requested_schema);
}  // namespace quixote::python
