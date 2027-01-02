// SPDX-License-Identifier: MIT
#pragma once
#include <arrow-adbc/adbc.h>

#include <atomic>
#include <cstdint>
#include <functional>
#include <map>
#include <memory>
#include <mutex>
#include <new>
#include <optional>
#include <string>
#include <string_view>
#include <vector>

#include "quixote/error.h"
#include "quixote/query.h"
#include "quixote/runtime.h"
#include "quixote/sql.h"

namespace quixote::adbc {

// Error raised inside the driver with an exact ADBC status.
struct DriverError {
  AdbcStatusCode code;
  std::string message;
};
[[noreturn]] void Fail(AdbcStatusCode code, std::string message);

AdbcStatusCode StatusFromEngine(ErrorCode code) noexcept;
// Writes message and status into a caller-owned AdbcError. Accepts null.
void SetError(AdbcError* error, AdbcStatusCode code, std::string_view message) noexcept;
// Runs fn, converting every exception into an ADBC status and error message. A
// template, so nothing that can throw (such as building a std::function) happens
// outside the try block.
template <class F>
AdbcStatusCode Guard(AdbcError* error, F&& fn) noexcept {
  try {
    fn();
    return ADBC_STATUS_OK;
  } catch (const DriverError& e) {
    SetError(error, e.code, e.message);
    return e.code;
  } catch (const EngineError& e) {
    const auto code = StatusFromEngine(e.code());
    SetError(error, code, e.what());
    return code;
  } catch (const std::bad_alloc&) {
    SetError(error, ADBC_STATUS_INTERNAL, "out of memory");
    return ADBC_STATUS_INTERNAL;
  } catch (const std::exception& e) {
    SetError(error, ADBC_STATUS_INTERNAL, e.what());
    return ADBC_STATUS_INTERNAL;
  } catch (...) {
    SetError(error, ADBC_STATUS_INTERNAL, "unknown native exception");
    return ADBC_STATUS_INTERNAL;
  }
}

// Single-batch stream that owns an exported schema and array (metadata results).
void ExportSingleBatch(ArrowSchema* schema, ArrowArray* array, ArrowArrayStream* out);

// Metadata result builders (metadata.cc). Each writes a complete stream to out.
void GetInfo(const uint32_t* info_codes, size_t length, ArrowArrayStream* out);
void GetTableTypes(ArrowArrayStream* out);
// The result of a statement without rows: a non-null Int64 "Count" column with
// one row holding the affected row count when known, else no rows.
void ExportCount(std::optional<int64_t> count, ArrowArrayStream* out);
struct ObjectFilter {
  int depth = ADBC_OBJECT_DEPTH_ALL;
  std::optional<std::string> catalog, db_schema, table_name, column_name;
  std::optional<std::vector<std::string>> table_types;
};
void GetObjects(const Session& session, const ObjectFilter& filter, ArrowArrayStream* out,
                const std::function<bool()>& cancelled = {});
// SQL LIKE-style pattern match used by GetObjects filters (% and _ wildcards).
bool MatchPattern(std::string_view pattern, std::string_view value);

}  // namespace quixote::adbc
