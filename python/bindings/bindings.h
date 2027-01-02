// SPDX-License-Identifier: MIT
#pragma once
#include <nanobind/nanobind.h>
#include <memory>
#include <optional>
#include <vector>
#include "gil.h"
#include "quixote/interchange.h"
#include "query.h"

namespace quixote::detail {
struct RegisteredScan;
}

namespace quixote::python {
namespace nb = nanobind;
struct PyRuntime {
  std::shared_ptr<Runtime> value;
  ~PyRuntime() { Drop(value); }
};
struct PySession {
  std::shared_ptr<Session> value;
  std::shared_ptr<Runtime> runtime;
  ~PySession() { Drop(value, runtime); }
};
struct PyQuery {
  std::optional<Query> value;
  std::shared_ptr<Session> session;
  PyQuery(Query query, std::shared_ptr<Session> owner)
      : value(std::move(query)), session(std::move(owner)) {}
  ~PyQuery() { Drop(value, session); }
};
struct PyStream {
  std::optional<ResultStream> value;
  std::shared_ptr<Session> session;
  std::shared_ptr<detail::ProfileCompletion> completion;
  bool busy = false;
  PyStream(ResultStream stream, std::shared_ptr<Session> owner)
      : value(std::move(stream)), session(std::move(owner)), completion(detail::QueryAccess::Completion(*value)) {}
  ~PyStream() { Drop(value, session); }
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
// A column that cannot be read is an error. For SQL it is not, because SQL has names for the columns: the query knows of it
// (QueryAccess::UnreadOf).
std::unique_ptr<PyQuery> FromArrow(PySession& session, nb::handle input);
std::unique_ptr<PyQuery> FromArrowForSql(PySession& session, nb::handle input);
// The same for a table that is read once as a whole and then kept.
struct PreparedArrowRegistration {
  std::shared_ptr<const detail::RegisteredScan> scan;
  std::shared_ptr<const std::vector<detail::UnreadColumn>> unread;
  std::unique_ptr<PyQuery> query;
};
PreparedArrowRegistration PrepareArrowToRegister(PySession& session, std::string_view name, nanobind::handle input,
                                                 const std::vector<std::string>& primary_key);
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

// Rows as tuples of the values that PyArrow's to_pylist() gives, without PyArrow. A value that Python cannot hold is an error.
class RowReader {
 public:
  // Loads the modules that the types need, such as datetime.
  explicit RowReader(const Schema& schema);
  ~RowReader();
  RowReader(const RowReader&) = delete;
  RowReader& operator=(const RowReader&) = delete;
  nb::object Read(const Batch& batch, uint64_t row);

 private:
  class Values;
  std::vector<Values> columns_;
  bool nested_ = false;
  uint64_t made_ = 0;
};
nb::list Rows(const Table& table);

void BindTypes(nb::module_& module);
nb::object ExportBatch(const Batch&, nb::handle requested_schema);
nb::object ExportResult(const Table&, nb::handle requested_schema);
nb::object ExportCursor(PyStream&, nb::handle requested_schema);
}  // namespace quixote::python
