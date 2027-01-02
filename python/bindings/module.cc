// SPDX-License-Identifier: MIT
#include "bindings.h"
#include "python_names.h"
#include "batch.h"
#include "command/command.h"
#include "command/print.h"
#include "expression.h"
#include "file_error.h"
#include "path_text.h"
#include "profile.h"
#include "quixote/error.h"
#include "quixote/sql.h"
#include "sql/ast.h"
#include "sql/catalog.h"
#include "sql/types.h"
#ifdef QUIXOTE_WITH_PARQUET
#include "quixote/parquet.h"
#include "parquet/file.h"
#include "parquet/write.h"
#endif
#ifdef QUIXOTE_WITH_TBB
#include "quixote/tbb.h"
#endif
#ifdef QUIXOTE_WITH_VORTEX
#include "quixote/vortex.h"
#include "vortex/scan_plan.h"
#include "vortex/write.h"
#endif
#include <chrono>
#include <cmath>
#include <filesystem>
#include <charconv>
#include <cstdlib>
#include <limits>
#include <string>
#include <string_view>
#include <thread>
#include <unordered_map>
#include <unordered_set>
#include <utility>
#if defined(QUIXOTE_OPTIONAL_PYTHON) && !defined(_WIN32)
#include <dlfcn.h>
#endif
#include <nanobind/stl/string.h>
#include <nanobind/stl/string_view.h>
#include <nanobind/stl/optional.h>
#include <nanobind/stl/vector.h>
#include <nanobind/stl/map.h>
#include <nanobind/stl/pair.h>
#include <nanobind/stl/unique_ptr.h>
#include <nanobind/make_iterator.h>

namespace quixote::python {
namespace {
using namespace nb::literals;
std::string FilePath(nb::handle input) {
  auto path = nb::steal(PyOS_FSPath(input.ptr()));
  if (!path.is_valid()) throw nb::python_error();
  if (!PyUnicode_Check(path.ptr()))
    throw nb::type_error("path must be str or os.PathLike[str]");
  auto encoded = nb::steal(PyUnicode_EncodeFSDefault(path.ptr()));
  if (!encoded.is_valid()) throw nb::python_error();
  std::string result(PyBytes_AS_STRING(encoded.ptr()), PyBytes_GET_SIZE(encoded.ptr()));
  if (result.find('\0') != std::string::npos)
    throw nb::value_error("path contains a null character");
  return result;
}

// The text of a str. One with half of a surrogate pair, such as os.fsdecode() gives for a file name that is not UTF-8, is a UnicodeEncodeError.
std::string Text(nb::handle text) {
  Py_ssize_t size = 0;
  const auto* data = PyUnicode_AsUTF8AndSize(text.ptr(), &size);
  if (!data) throw nb::python_error();
  return {data, static_cast<size_t>(size)};
}

std::vector<std::string> ColumnNames(nb::handle value) {
  if (value.is_none()) return {};
  if (nb::isinstance<nb::str>(value)) return {Text(value)};
  std::vector<std::string> keys;
  if (!nb::try_cast(value, keys)) throw nb::type_error("keys must be names or sequences of names");
  return keys;
}

uint64_t Bytes(nb::handle input, const char* name = "memory_limit", bool allow_zero = false) {
  uint64_t value = 0;
  if (PyLong_Check(input.ptr()) && !PyBool_Check(input.ptr())) {
    value = PyLong_AsUnsignedLongLong(input.ptr());
    if (PyErr_Occurred()) throw nb::python_error();
  } else if (PyUnicode_Check(input.ptr())) {
    auto text = Text(input);
    auto [end, error] = std::from_chars(text.data(), text.data() + text.size(), value);
    if (error != std::errc{}) throw nb::value_error((std::string(name) + " requires an integer and KiB, MiB or GiB").c_str());
    std::string_view suffix(end, text.data() + text.size());
    if (suffix.starts_with(' ')) suffix.remove_prefix(1);
    uint64_t scale = 0;
    if (suffix == "KiB") scale = 1024;
    else if (suffix == "MiB") scale = 1024 * 1024;
    else if (suffix == "GiB") scale = 1024 * 1024 * 1024;
    else throw nb::value_error((std::string(name) + " units must be KiB, MiB or GiB").c_str());
    if (value > std::numeric_limits<uint64_t>::max() / scale) {
      PyErr_Format(PyExc_OverflowError, "%s exceeds uint64", name); throw nb::python_error();
    }
    value *= scale;
  } else throw nb::type_error((std::string(name) + " must be an integer byte count or a KiB, MiB or GiB string").c_str());
  if (!value && !allow_zero) throw nb::value_error("memory_limit must be positive");
  return value;
}
std::size_t Threads(nb::handle input) {
  if (!PyLong_Check(input.ptr()) || PyBool_Check(input.ptr())) throw nb::type_error("thread count must be an integer");
  const auto value = PyLong_AsSize_t(input.ptr());
  if (PyErr_Occurred()) throw nb::python_error();
  if (!value) throw nb::value_error("thread count must be positive");
  return value;
}
uint64_t LimitCount(nb::handle input) {
  if (!PyLong_Check(input.ptr()) || PyBool_Check(input.ptr()))
    throw nb::type_error("limit rows and offset must be nonnegative integers");
  auto value = PyLong_AsUnsignedLongLong(input.ptr());
  if (PyErr_Occurred()) throw nb::python_error();
  return value;
}
std::unique_ptr<PyQuery> Limit(const PyQuery& self, nb::handle rows, nb::handle offset) {
  return std::make_unique<PyQuery>(self.value->Limit(LimitCount(rows), LimitCount(offset)), self.session);
}
uint32_t WriterRows(nb::handle input) {
  if (!PyLong_Check(input.ptr()) || PyBool_Check(input.ptr()))
    throw nb::type_error("writer row counts must be integers");
  const auto value = PyLong_AsUnsignedLongLong(input.ptr());
  if (PyErr_Occurred()) throw nb::python_error();
  if (value > std::numeric_limits<uint32_t>::max()) {
    PyErr_SetString(PyExc_OverflowError, "writer row count exceeds uint32");
    throw nb::python_error();
  }
  return static_cast<uint32_t>(value);
}
TimestampValue TimestampLiteral(nb::handle value) {
  nb::object zone = value.attr("tzinfo");
  const bool utc = !zone.is_none();
  if (utc && (nb::cast<std::string>(nb::str(zone)) != "UTC" ||
              nb::cast<double>(value.attr("utcoffset")().attr("total_seconds")()) != 0))
    throw nb::type_error("timestamp literals require a naive or UTC datetime");
  const auto days = nb::cast<int64_t>(value.attr("toordinal")()) - 719163;
  const auto seconds = days * 86400 + nb::cast<int>(value.attr("hour")) * 3600 +
                       nb::cast<int>(value.attr("minute")) * 60 + nb::cast<int>(value.attr("second"));
  return {seconds * 1000000 + nb::cast<int>(value.attr("microsecond")), utc};
}
std::string_view BytesView(nb::handle value) {
  return {PyBytes_AS_STRING(value.ptr()), static_cast<size_t>(PyBytes_GET_SIZE(value.ptr()))};
}
Expr Literal(nb::handle input) {
  if (PyBytes_Check(input.ptr())) return LitBinary(BytesView(input));
  if (PyFloat_Check(input.ptr())) return Lit(PyFloat_AsDouble(input.ptr()));
  if (PyUnicode_Check(input.ptr())) return LitUtf8(Text(input));
  if (PyBool_Check(input.ptr())) return Lit(input.ptr() == Py_True);
  if (PyLong_Check(input.ptr())) {
    auto value = PyLong_AsLongLong(input.ptr());
    if (PyErr_Occurred()) throw nb::python_error();
    return Lit(static_cast<int64_t>(value));
  }
  auto datetime = nb::module_::import_("datetime");
  auto date = datetime.attr("date");
  if (nb::isinstance(input, datetime.attr("datetime"))) return LitTimestamp(TimestampLiteral(input));
  if (nb::isinstance(input, datetime.attr("time"))) {
    if (!input.attr("tzinfo").is_none()) throw nb::type_error("time literals require a naive time");
    const auto seconds = nb::cast<int64_t>(input.attr("hour")) * 3600 + nb::cast<int64_t>(input.attr("minute")) * 60 +
                         nb::cast<int64_t>(input.attr("second"));
    return LitTicks(seconds * 1000000 + nb::cast<int64_t>(input.attr("microsecond")), Type::Time(TimeUnit::Micro));
  }
  if (nb::isinstance(input, datetime.attr("timedelta"))) {
    const auto part = [&](const char* name) { return nb::cast<int64_t>(input.attr(name)); };
    const auto micros = (static_cast<__int128>(part("days")) * 86400 + part("seconds")) * 1000000 + part("microseconds");
    const auto nanos = nb::cast<int64_t>(nb::getattr(input, "nanoseconds", nb::int_(0)));  // One of pandas has them, too.
    const auto ticks = nanos ? micros * 1000 + nanos : micros;
    if (ticks < INT64_MIN || ticks > INT64_MAX)
      throw EngineError(ErrorCode::Invalid, nanos ? "a timedelta literal with nanoseconds is longer than 292 years" : "a timedelta literal is longer than 292,000 years");
    return LitTicks(static_cast<int64_t>(ticks), Type::Duration(nanos ? TimeUnit::Nano : TimeUnit::Micro));
  }
  if (nb::isinstance(input, date)) {
    // Python ordinals start at 0001-01-01; Date32 starts at 1970-01-01.
    const auto days = nb::cast<int64_t>(date.attr("toordinal")(input)) - 719163;
    return Lit(std::chrono::sys_days{std::chrono::days{days}});
  }
  auto decimal = nb::module_::import_("decimal").attr("Decimal");
  if (nb::isinstance(input, decimal)) {
    if (!nb::cast<bool>(decimal.attr("is_finite")(input)))
      throw EngineError(ErrorCode::Invalid, "decimal literal must be finite");
    auto parts = decimal.attr("as_tuple")(input);
    auto digits = nb::cast<nb::tuple>(parts.attr("digits"));
    auto exponent = parts.attr("exponent");
    int overflow = 0;
    const auto scale = PyLong_AsLongLongAndOverflow(exponent.ptr(), &overflow);
    if (PyErr_Occurred()) throw nb::python_error();
    if (overflow > 0 || scale > 38) {
      if (nb::cast<bool>(decimal.attr("is_zero")(input))) return LitDecimal("0");
    }
    if (overflow || scale < -38 || scale > 38 || nb::len(digits) > 38)
      throw EngineError(ErrorCode::Invalid, "decimal literal exceeds supported precision or scale");
    return LitDecimal(nb::cast<std::string>(decimal.attr("__format__")(input, "f")));
  }
  throw nb::type_error("literal must be int, float, str, bytes, bool, date, datetime, time, timedelta or Decimal");
}
// A value that has to be of one type. Without this, nanobind raises a RuntimeError with the text "std::bad_cast".
template <typename T>
T As(nb::handle value, const char* message) {
  T result;
  if (!nb::try_cast(value, result)) throw nb::type_error(message);
  return result;
}
// Named expressions, such as aggregates or window functions, each an argument of its own.
std::vector<Expr> Functions(nb::args values, const char* message) {
  std::vector<Expr> functions;
  functions.reserve(values.size());
  for (nb::handle value : values) {
    if (!nb::isinstance<Expr>(value)) throw nb::type_error(message);
    functions.push_back(nb::cast<Expr>(value));
  }
  return functions;
}
Expr Expression(nb::handle input) {
  return nb::isinstance<Expr>(input) ? nb::cast<Expr>(input) : Literal(input);
}
// A string names a column here, as it does in group_by and select.
Expr Named(nb::handle input) {
  return PyUnicode_Check(input.ptr()) ? Col(Text(input)) : Expression(input);
}
// Output columns: names and expressions, and then those that a keyword names.
std::vector<Expr> Outputs(nb::args values, nb::kwargs named, Expr (*expression)(nb::handle)) {
  std::vector<Expr> outputs;
  outputs.reserve(values.size() + named.size());
  for (nb::handle value : values) outputs.push_back(expression(value));
  for (auto [name, value] : named) outputs.push_back(Named(value).Alias(Text(name)));
  return outputs;
}
std::unique_ptr<PyQuery> WithColumns(const PyQuery& self, nb::args values, nb::kwargs named) {
  auto added = Outputs(values, named, Named);
  detail::CheckRepeats(added);
  for (const auto& expression : added)
    if (detail::ContainsReduction(detail::ExprAccess::Get(expression)))
      throw nb::value_error("with_columns() keeps all rows, and an aggregate has one value for many: pass it to window() for a value in each row, or to select()");
  const auto& fields = self.value->schema().fields;
  std::vector<Expr> columns;
  columns.reserve(fields.size() + added.size());
  std::unordered_map<std::string_view, size_t> places;
  for (const auto& field : fields) {
    places.emplace(field.name, columns.size());
    columns.push_back(Col(field.name));
  }
  // This gives the names of the new columns, and an error if two have the same.
  const auto outputs = self.value->Select(added);
  for (size_t i = 0; i < added.size(); ++i) {
    const auto old = places.find(outputs.schema().fields[i].name);
    if (old == places.end()) columns.push_back(std::move(added[i]));
    else columns[old->second] = std::move(added[i]);
  }
  return std::make_unique<PyQuery>(self.value->Select(std::move(columns)), self.session);
}
std::unique_ptr<PyQuery> DropColumns(const PyQuery& self, nb::args names) {
  const auto& fields = self.value->schema().fields;
  std::unordered_set<std::string> dropped;
  for (nb::handle value : names) {
    auto name = As<std::string>(value, "drop() takes each column name as an argument of its own");
    if (std::ranges::find(fields, name, &Field::name) == fields.end()) detail::ThrowUnknown("unknown field: ", fields, name);
    dropped.insert(std::move(name));
  }
  std::vector<Expr> kept;
  for (const auto& field : fields)
    if (!dropped.contains(field.name)) kept.push_back(Col(field.name));
  if (kept.empty()) throw nb::value_error("drop() must leave at least one column");
  return std::make_unique<PyQuery>(self.value->Select(std::move(kept)), self.session);
}
// An end of a slice.
Expr Position(nb::handle input) {
  if (!nb::isinstance<Expr>(input) && (!PyLong_Check(input.ptr()) || PyBool_Check(input.ptr())))
    throw nb::type_error("a position must be an integer or an expression");
  return Expression(input);
}
std::optional<Expr> OptionalExpression(nb::handle input) {
  if (input.is_none()) return std::nullopt;
  return Expression(input);
}
std::vector<SortKey> SortKeys(nb::handle order_by) {
  std::vector<SortKey> keys;
  auto add_key = [&](nb::handle key) {
    if (nb::isinstance<nb::str>(key)) keys.push_back({Text(key)});
    else if (nb::isinstance<SortKey>(key)) keys.push_back(nb::cast<SortKey>(key));
    else throw nb::type_error("order keys must be names or SortKey objects");
  };
  if (nb::isinstance<nb::str>(order_by) || nb::isinstance<SortKey>(order_by)) add_key(order_by);
  else if (!order_by.is_none()) for (auto key : nb::iter(order_by)) add_key(key);
  return keys;
}
constexpr const char* kInterval = "an interval is a (count, unit) pair such as (1, 'month')";
// The count and unit of a timedelta or a pair such as (1, "month"). Nothing for any other value.
std::optional<std::pair<int64_t, std::string>> Interval(nb::handle value) {
  if (PyTuple_Check(value.ptr()) && nb::len(value) == 2)
    return std::pair{As<int64_t>(value[0], kInterval), As<std::string>(value[1], kInterval)};
  if (!nb::isinstance(value, nb::module_::import_("datetime").attr("timedelta"))) return {};
  const auto part = [&](const char* name) { return nb::cast<int64_t>(value.attr(name)); };
  const auto micros = (static_cast<__int128>(part("days")) * 86400 + part("seconds")) * 1000000 + part("microseconds");
  const auto nanos = nb::cast<int64_t>(nb::getattr(value, "nanoseconds", nb::int_(0)));  // A Timedelta of pandas has them, too.
  const auto count = nanos ? micros * 1000 + nanos : micros;
  if (count < INT64_MIN || count > INT64_MAX)
    throw EngineError(ErrorCode::Invalid, nanos ? "a timedelta with nanoseconds is longer than 292 years" : "a timedelta is longer than 292,000 years");
  return std::pair{static_cast<int64_t>(count), std::string(nanos ? "nanosecond" : "microsecond")};
}
FrameBound FrameEdge(nb::handle offset) {
  if (offset.is_none()) return {};
  if (auto interval = Interval(offset)) return {interval->first, std::move(interval->second)};
  if (PyTuple_Check(offset.ptr())) throw nb::type_error(kInterval);
  return Literal(offset);
}
// An end of a window join: such a distance, or an expression that is a time of the row itself.
FrameBound RangeEnd(nb::handle end) {
  if (nb::isinstance<Expr>(end)) return nb::cast<Expr>(end);
  return FrameEdge(end);
}
// The time columns and the keys of a join that matches rows by time.
struct SeriesColumnNames {
  std::string left_time, right_time;
  std::vector<std::string> left_keys, right_keys;
};
SeriesColumnNames SeriesNames(nb::handle on, nb::handle by, nb::handle left_on, nb::handle right_on, nb::handle left_by,
                              nb::handle right_by, bool needs_left = true) {
  const auto pair = [](nb::handle both, nb::handle left, nb::handle right, const char* message) {
    if (both.is_none()) return std::pair{ColumnNames(left), ColumnNames(right)};
    if (!left.is_none() || !right.is_none()) throw nb::value_error(message);
    return std::pair{ColumnNames(both), ColumnNames(both)};
  };
  auto times = pair(on, left_on, right_on, "use on or left_on and right_on");
  if (!needs_left && times.first.empty()) times.first.emplace_back();
  if (times.first.size() != 1 || times.second.size() != 1)
    throw nb::value_error("the join needs one time column on each side: use on or left_on and right_on");
  auto keys = pair(by, left_by, right_by, "use by or left_by and right_by");
  return {std::move(times.first.front()), std::move(times.second.front()), std::move(keys.first), std::move(keys.second)};
}
WindowFrame::Exclude FrameExclusion(nb::handle exclude) {
  if (exclude.is_none()) return WindowFrame::Exclude::None;
  constexpr const char* choices = "exclude must be 'current_row', 'group', 'ties', 'following', 'preceding' or None";
  const auto name = As<std::string>(exclude, choices);
  if (name == "current_row") return WindowFrame::Exclude::CurrentRow;
  if (name == "group") return WindowFrame::Exclude::Group;
  if (name == "ties") return WindowFrame::Exclude::Ties;
  if (name == "following") return WindowFrame::Exclude::Following;
  if (name == "preceding") return WindowFrame::Exclude::Preceding;
  throw nb::value_error(choices);
}
ExecutionOptions Options(nb::handle memory, nb::handle contexts, bool profile) {
  ExecutionOptions options;
  options.profile = profile;
  if (!memory.is_none()) options.memory_limit = Bytes(memory);
  if (!contexts.is_none()) options.max_contexts = Threads(contexts);
  return options;
}
// Also between two waits: whether this thread may go on.
void CheckSignals() {
  if (PyErr_CheckSignals() != 0) throw nb::python_error();
  CheckMayRun();
}
bool IsPathLike(nb::handle input) {
  return PyUnicode_Check(input.ptr()) || PyBytes_Check(input.ptr()) || PyByteArray_Check(input.ptr()) ||
         PyObject_HasAttrString(input.type().ptr(), "__fspath__");
}
bool IsPathList(nb::handle input) {
  if (!PyList_Check(input.ptr()) && !PyTuple_Check(input.ptr())) return false;
  if (nb::len(input) == 0) return false;
  for (auto item : input) {
    if (!IsPathLike(item)) return false;
  }
  return true;
}
std::vector<std::string> FilePaths(nb::handle input) {
  if (IsPathLike(input)) return {FilePath(input)};
  std::vector<std::string> paths;
  for (auto item : input) paths.push_back(FilePath(item));
  return paths;
}
// A path list names Vortex input when every entry is a .vortex file or a
// directory holding .vortex files and no .parquet files; otherwise Parquet.
bool VortexPaths(const std::vector<std::string>& paths) {
#ifdef QUIXOTE_WITH_VORTEX
  for (const auto& text : paths) {
    const auto path = detail::PathFromText(text);
    std::error_code ec;
    if (std::filesystem::is_directory(path, ec)) {
      bool vortex = false;
      for (const auto& entry : std::filesystem::directory_iterator(path, ec)) {
        std::error_code entry_ec;
        const auto entry_st = std::filesystem::status(entry.path(), entry_ec);
        if (entry_ec || !std::filesystem::is_regular_file(entry_st)) continue;
        if (entry.path().extension() == ".parquet") return false;
        vortex |= entry.path().extension() == ".vortex";
      }
      if (!vortex) return false;
    } else if (path.extension() != ".vortex") {
      return false;
    }
  }
  return !paths.empty();
#else
  (void)paths;
  return false;
#endif
}
#ifdef QUIXOTE_WITH_VORTEX
// Directories become their sorted .vortex files, as read_vortex does.
std::vector<std::string> VortexFiles(const std::vector<std::string>& paths) {
  std::vector<std::string> files;
  for (const auto& path : paths) {
    auto expanded = detail::CatalogAccess::ExpandFilePath(path, "vortex");
    files.insert(files.end(), expanded.begin(), expanded.end());
  }
  return files;
}
#endif
[[noreturn, maybe_unused]] void NoVortex() {
  throw EngineError(ErrorCode::NotImplemented, "Quixote was built without Vortex support");
}
template <class Operation, class Finish>
auto Wait(Operation& operation, Finish finish) {
  try {
    CheckSignals();
    for (;;) {
      bool ready;
      { WithoutGil unlock; ready = operation.WaitFor(std::chrono::milliseconds(50)); }
      CheckSignals();
      if (ready) break;
    }
    auto value = [&] { WithoutGil unlock; return finish(); }();
    CheckSignals();
    return value;
  } catch (...) {
    // Keep the original Python exception (including SIGINT) through the drain.
    auto first = std::current_exception();
    if (!first) StopThread();
    if (CanFinish()) { WithoutGil unlock; try { operation.Close(); } catch (...) {} }
    std::rethrow_exception(first);
  }
}
// Starts an operation, waits for it and returns its result.
template <class Start> auto Run(Start start) {
  CheckSignals();
  struct Operation {
    ~Operation() { Drop(value); }
    std::optional<decltype(start())> value;
  } operation;
  {
    Starting starting;
    WithoutGil unlock;
    operation.value.emplace(start());
  }
  return Wait(*operation.value, [&] { return operation.value->Finish(); });
}
Rounding RoundingOf(const std::string& name) {
  if (name == "nearest") return Rounding::Nearest;
  if (name == "truncate") return Rounding::Truncate;
  throw nb::value_error("rounding must be \"nearest\" or \"truncate\"");
}
Table Materialize(const Query& query) {
  return Run([&] { return detail::QueryAccess::StartCollect(query); });
}
Query SqlSource(PySession& session, nb::handle source) {
  if (nb::isinstance<PyQuery>(source)) {
    auto& query = nb::cast<PyQuery&>(source);
    if (query.session != session.value) throw nb::value_error("query belongs to a different session");
    return *query.value;
  }
  if (IsPathLike(source) || IsPathList(source)) {
#ifdef QUIXOTE_WITH_VORTEX
    if (auto paths = FilePaths(source); VortexPaths(paths)) {
      WithoutGil unlock;
      return ScanVortex(*session.value, VortexFiles(paths));
    }
#endif
#ifdef QUIXOTE_WITH_PARQUET
    auto paths = FilePaths(source);
    WithoutGil unlock;
    if (paths.size() == 1) return ScanParquet(*session.value, paths[0]);
    return ScanParquet(*session.value, paths);
#else
    throw EngineError(ErrorCode::NotImplemented, "Quixote was built without Parquet support");
#endif
  }
  return *FromArrowForSql(session, source)->value;
}
std::map<std::string, Query> SqlTables(PySession& session, nb::handle tables) {
  std::map<std::string, Query> out;
  if (tables.is_none()) return out;
  if (!PyDict_Check(tables.ptr()) && !nb::isinstance(tables, nb::module_::import_("collections.abc").attr("Mapping")))
    throw nb::type_error("tables must be a mapping of names to sources, such as a dict");
  // A list, so that a mapping that changes meanwhile does no harm.
  const auto items = nb::steal<nb::list>(PyMapping_Items(tables.ptr()));
  if (!items.is_valid()) throw nb::python_error();
  for (nb::handle item : items) {
    auto [key, value] = nb::cast<std::pair<nb::object, nb::object>>(item);
    if (!PyUnicode_Check(key.ptr()))
      throw nb::type_error(("tables must map names to sources, and a name is a str, not " + nb::cast<std::string>(key.type().attr("__name__"))).c_str());
    out.insert_or_assign(Text(key), SqlSource(session, value));
  }
  return out;
}
// None is a NULL without a type.
std::optional<Value> Param(nb::handle value) {
  if (value.is_none()) return {};
  if (PyLong_Check(value.ptr()) && !PyBool_Check(value.ptr())) {
    int overflow = 0;
    (void)PyLong_AsLongLongAndOverflow(value.ptr(), &overflow);
    if (overflow > 0) {  // It can still be a UBIGINT.
      const auto number = PyLong_AsUnsignedLongLong(value.ptr());
      if (PyErr_Occurred()) throw nb::python_error();
      return Value::UInt64(static_cast<uint64_t>(number));
    }
  }
  const auto literal = Expression(value);
  const auto op = detail::ExprAccess::Get(literal).op;
  if (op != detail::Op::Literal && op != detail::Op::TypedNull)
    throw nb::type_error("a parameter must be a value or a literal such as qe.lit_int8(1), not another expression");
  return sql::ValueOf(literal);
}
// The values for the parameters of a program in Sancho, which have names.
std::map<std::string, Value> NamedParams(nb::handle values) {
  std::map<std::string, Value> params;
  if (values.is_none()) return params;
  if (!PyDict_Check(values.ptr()) && !nb::isinstance(values, nb::module_::import_("collections.abc").attr("Mapping")))
    throw nb::type_error("params must be a mapping of names to values, such as params={\"least\": 10}");
  const auto items = nb::steal<nb::list>(PyMapping_Items(values.ptr()));
  if (!items.is_valid()) throw nb::python_error();
  for (nb::handle item : items) {
    auto [key, value] = nb::cast<std::pair<nb::object, nb::object>>(item);
    if (!PyUnicode_Check(key.ptr())) throw nb::type_error("params must map names to values, and a name is a str");
    // A moment in any time zone.
    const auto datetime = nb::module_::import_("datetime");
    if (nb::isinstance(value, datetime.attr("datetime")) && !value.attr("tzinfo").is_none()) value = value.attr("astimezone")(datetime.attr("timezone").attr("utc"));
    params.insert_or_assign(Text(key), Param(value).value_or(Value::Null(Type::Boolean)));
  }
  return params;
}
// The texts of the files that a program uses, by their names. Quixote opens none, so a path is no text.
std::map<std::string, std::string> Files(nb::handle values) {
  std::map<std::string, std::string> files;
  if (values.is_none()) return files;
  constexpr auto kForm = "files must be a mapping of names to texts, such as files={\"library/bars.sancho\": text}";
  if (!PyDict_Check(values.ptr()) && !nb::isinstance(values, nb::module_::import_("collections.abc").attr("Mapping"))) throw nb::type_error(kForm);
  const auto items = nb::steal<nb::list>(PyMapping_Items(values.ptr()));
  if (!items.is_valid()) throw nb::python_error();
  for (nb::handle item : items) {
    auto [name, text] = nb::cast<std::pair<nb::object, nb::object>>(item);
    if (!PyUnicode_Check(name.ptr()) || !PyUnicode_Check(text.ptr())) throw nb::type_error(kForm);
    files.insert_or_assign(Text(name), Text(text));
  }
  return files;
}
// The values for the parameters of a statement.
sql::ParamValues Params(nb::handle values) {
  sql::ParamValues params;
  if (values.is_none()) return params;
  if (!PySequence_Check(values.ptr()) || PyUnicode_Check(values.ptr()) || PyBytes_Check(values.ptr()))
    throw nb::type_error("params must be a list or tuple with a value for each parameter, such as params=(10,)");
  for (nb::handle value : nb::iter(values)) params.push_back(Param(value));
  return params;
}
struct CallerScope {
  nb::object locals;
  nb::object globals;
  bool valid() const { return locals.is_valid() || globals.is_valid(); }
};
bool IsQuixoteSqlWrapper(nb::handle frame) {
  nb::object globals = nb::getattr(frame, "f_globals", nb::none());
  if (!globals.is_valid() || !PyDict_Check(globals.ptr())) return false;
  PyObject* mod_name = PyDict_GetItemString(globals.ptr(), "__name__");
  if (!mod_name || !PyUnicode_Check(mod_name) || PyUnicode_CompareWithASCIIString(mod_name, "quixote") != 0) {
    return false;
  }
  nb::object code = nb::getattr(frame, "f_code", nb::none());
  if (!code.is_valid()) return false;
  nb::object co_name = nb::getattr(code, "co_name", nb::none());
  if (!co_name.is_valid() || !PyUnicode_Check(co_name.ptr())) return false;
  return PyUnicode_CompareWithASCIIString(co_name.ptr(), "sql") == 0 ||
         PyUnicode_CompareWithASCIIString(co_name.ptr(), "execute") == 0;
}
CallerScope CaptureCallerScope() {
  CallerScope scope;
  PyFrameObject* frame = PyEval_GetFrame();
  if (!frame) return scope;
  nb::object target = nb::borrow(reinterpret_cast<PyObject*>(frame));
  if (IsQuixoteSqlWrapper(target)) {
    target = nb::getattr(target, "f_back", nb::none());
  }
  if (target.is_valid() && !target.is_none()) {
    scope.locals = nb::getattr(target, "f_locals");
    scope.globals = nb::getattr(target, "f_globals");
  }
  return scope;
}
bool LookupMapping(nb::handle mapping, nb::handle key, nb::object& out) {
  if (!mapping.is_valid() || mapping.is_none()) return false;
  PyObject* item = PyObject_GetItem(mapping.ptr(), key.ptr());
  if (item) {
    out = nb::steal(item);
    return true;
  }
  if (PyErr_ExceptionMatches(PyExc_KeyError)) {
    PyErr_Clear();
    return false;
  }
  throw nb::python_error();
}
std::optional<Query> ResolveCallerTable(PySession& session, const CallerScope& scope, std::string_view name) {
  nb::str key(name.data(), name.size());
  nb::object obj;
  bool found = LookupMapping(scope.locals, key, obj);
  if (!found && scope.globals.ptr() != scope.locals.ptr()) {
    found = LookupMapping(scope.globals, key, obj);
  }
  if (!found || !obj.is_valid() || obj.is_none() || PyType_Check(obj.ptr())) return std::nullopt;
  if (nb::isinstance<PyQuery>(obj)) {
    return *nb::cast<PyQuery*>(obj)->value;
  }
  if (nb::isinstance<Table>(obj)) {
    return session.value->FromTable(nb::cast<Table>(obj));
  }
  if (nb::isinstance<Batch>(obj)) {
    auto batch = nb::cast<Batch>(obj);
    return session.value->FromTable(Table::FromBatches(batch.schema(), {batch}));
  }
  if (nb::hasattr(obj, "__arrow_c_array__") || nb::hasattr(obj, "__arrow_c_stream__")) {
    return *FromArrowForSql(session, obj)->value;
  }
  if (IsPolarsLazyFrame(obj)) {
    throw nb::type_error(
        "polars.LazyFrame does not implement the Arrow PyCapsule interface; call .collect() to materialize a DataFrame first");
  }
  return std::nullopt;
}
// The table is there with its key or, after an error, not at all: the name keeps what it had.
void RegisterSource(PySession& session, std::string name, nb::handle source, const std::vector<std::string>& primary_key) {
  using Catalog = detail::CatalogAccess;
  if (nb::isinstance<PyQuery>(source)) {
    auto query = SqlSource(session, source);
    WithoutGil unlock;
    Catalog::RegisterWithKey(*session.value, std::move(name), std::move(query), primary_key);
    return;
  }
  if (nb::isinstance<Table>(source)) {
    auto table = nb::cast<Table>(source);
    WithoutGil unlock;
    Catalog::RegisterWithKey(*session.value, std::move(name), std::move(table), primary_key);
    return;
  }
  if (nb::isinstance<Batch>(source)) {
    auto batch = nb::cast<Batch>(source);
    WithoutGil unlock;
    Catalog::RegisterWithKey(*session.value, std::move(name), Table::FromBatches(batch.schema(), {batch}), primary_key);
    return;
  }
  if (IsPathLike(source) || IsPathList(source)) {
#ifdef QUIXOTE_WITH_VORTEX
    if (auto paths = FilePaths(source); VortexPaths(paths)) {
      WithoutGil unlock;
      detail::vortex::RegisterVortexWithKey(*session.value, std::move(name), paths, primary_key);
      return;
    }
#endif
#ifdef QUIXOTE_WITH_PARQUET
    auto paths = FilePaths(source);
    WithoutGil unlock;
    detail::parquet_scan::RegisterParquetWithKey(*session.value, std::move(name), paths, primary_key);
    return;
#else
    throw EngineError(ErrorCode::NotImplemented, "Quixote was built without Parquet support");
#endif
  }
  // Arrow producers may be one-shot streams; materialize so the name can be queried repeatedly.
  // The key is checked before the only read of a stream. A caller with a wrong key can then still use it.
  const auto check_key = [&](const Schema& schema) {
    if (!primary_key.empty()) (void)detail::ResolvePrimaryKey(name, schema, primary_key);
  };
  if (nb::isinstance<PyStream>(source)) {  // It is closed once it is imported.
    auto& stream = nb::cast<PyStream&>(source);
    Busy busy(stream);
    check_key(stream.value->schema());
  }
  auto prepared = PrepareArrowToRegister(session, name, source, primary_key);
  if (prepared.scan) {
    auto schema = prepared.scan->schema;
    WithoutGil unlock;
    Catalog::RegisterWithKey(*session.value, std::move(name), Table::FromBatches(std::move(schema), {}),
                             primary_key, std::move(prepared.unread), std::move(prepared.scan));
    return;
  }
  check_key(prepared.query->value->schema());
  auto table = Materialize(*prepared.query->value);
  auto unread = detail::QueryAccess::UnreadOf(*prepared.query->value);
  prepared.query.reset();
  WithoutGil unlock;
  Catalog::RegisterWithKey(*session.value, std::move(name), std::move(table), primary_key, std::move(unread));
}
// The runtimes that Python has made, for the end of the program. Only used with the GIL.
std::vector<std::weak_ptr<Runtime>>& Runtimes() {
  static auto* const runtimes = new std::vector<std::weak_ptr<Runtime>>;
  return *runtimes;
}
void Remember(const std::shared_ptr<Runtime>& runtime) {
  auto& all = Runtimes();
  std::erase_if(all, [](const auto& each) { return each.expired(); });
  all.push_back(runtime);
}
bool FinishQueries() {
  BeginExit();
  std::vector<std::shared_ptr<Runtime>> open;
  for (const auto& each : Runtimes()) if (auto runtime = each.lock()) open.push_back(std::move(runtime));
  WithoutGil unlock;
  // Most sources return soon, and then everything can be released in order.
  const auto patience = std::chrono::steady_clock::now() + std::chrono::seconds(1);
  for (;;) {
    // Counted first: whoever has finished starting by then is among the queries that are cancelled.
    const auto starting = ThreadsStarting();
    std::size_t tasks = 0;
    for (auto& runtime : open) tasks += detail::RuntimeAccess::CancelQueries(*runtime, std::chrono::milliseconds(10));
    if (!tasks && !starting) break;
    // Every task that is left is inside a Python source, and nothing can interrupt it.
    if (std::chrono::steady_clock::now() >= patience && tasks <= ThreadsInside()) { GiveUp(); break; }
    if (!tasks) std::this_thread::sleep_for(std::chrono::milliseconds(1));
  }
  // Another thread may have dropped the last other reference meanwhile.
  for (auto& runtime : open) Drop(runtime);
  return CanFinish();
}
template <class T> void CloseNow(T& runtime_or_session) {
  if (!CanFinish()) return;
  WithoutGil unlock;
  runtime_or_session.Close();
}
void Close(PyStream& stream) {
  if (stream.busy) throw nb::value_error("stream is already in use");
  if (!stream.value) return;
  if (!CanFinish()) return Drop(stream.value, stream.session);
  Busy busy(stream);
  WithoutGil unlock;
  stream.value->Close(); stream.value.reset(); stream.session.reset();
}
// Goes through the rows of a stream and keeps only the batch that it is at. An error or Ctrl+C closes the stream.
class StreamRows {
 public:
  explicit StreamRows(nb::object stream) : owner_(std::move(stream)), stream_(nb::cast<PyStream&>(owner_)) { Busy open(stream_); }
  ~StreamRows() { Drop(batch_); }
  nb::object Next() {
    nb::object row;
    try {
      Busy busy(stream_);
      if (FindRow()) row = reader_->Read(*batch_, row_++);
    } catch (...) {
      auto first = std::current_exception();
      if (!first) StopThread();
      if (!stream_.busy) try { Close(stream_); } catch (...) {}
      std::rethrow_exception(first);
    }
    if (!row.is_valid()) throw nb::stop_iteration();
    return row;
  }

 private:
  bool FindRow() {
    while (!batch_ || row_ == batch_->num_rows()) {
      Drop(batch_);
      row_ = 0;
      batch_ = Wait(*stream_.value, [&] { return stream_.value->Next(); });
      if (!batch_) return false;
      detail::RequireCanonicalBatch(*batch_);
    }
    if (!reader_) reader_.emplace(batch_->schema());
    return true;
  }
  nb::object owner_;
  PyStream& stream_;
  std::optional<RowReader> reader_;
  std::optional<Batch> batch_;
  uint64_t row_ = 0;
};
nb::module_ ImportOptional(const char* module_name, const char* method_name) {
  try {
    return nb::module_::import_(module_name);
  } catch (nb::python_error& err) {
    if (err.matches(PyExc_ModuleNotFoundError)) {
      const std::string msg = std::string(method_name) + "() requires the optional '" + module_name + "' package";
      PyErr_SetString(PyExc_ImportError, msg.c_str());
      throw nb::python_error();
    }
    throw;
  }
}
std::string FormatSchemaSummary(const Schema& schema) {
  std::string out = "[";
  constexpr std::size_t kMaxFields = 8;
  const std::size_t shown = std::min(schema.fields.size(), kMaxFields);
  for (std::size_t i = 0; i < shown; ++i) {
    if (i) out += ", ";
    out += schema.fields[i].name + ": " + schema.fields[i].type.ToString();
  }
  if (schema.fields.size() > kMaxFields) {
    out += ", ... (" + std::to_string(schema.fields.size()) + " total)";
  }
  return out + "]";
}
template<class T> nb::dict ProfileMetrics(const T& record) {
  nb::dict out;
  if (!out.is_valid()) throw nb::python_error();
  detail::VisitProfileMetrics(record, [&](const auto& key, uint64_t value) { out[key] = value; });
  return out;
}
nb::list ProfileOperators(const QueryProfile& profile) {
  nb::list_builder rows(profile.operators.size());
  for (const auto& op : profile.operators) {
    auto row = ProfileMetrics(op);
    row["id"] = op.id;
    row["parent_id"] = op.parent_id;
    row["name"] = op.name;
    row["detail"] = op.detail;
    rows.put(std::move(row));
  }
  return rows.commit();
}
nb::list ProfileSpans(const QueryProfile& profile) {
  nb::list_builder rows(profile.spans.size());
  for (const auto& span : profile.spans) {
    auto row = ProfileMetrics(span);
    row["name"] = span.name;
    rows.put(std::move(row));
  }
  return rows.commit();
}
// Keep translator payloads in interpreter-owned state, so deleting a module
// reference cannot invalidate a translator registered with nanobind.
// Sets the OSError that Python's own `open` raises. The number picks the class, such as FileNotFoundError.
void Raise(const detail::FileError& e) {
  const auto text = nb::steal(PyUnicode_DecodeLocale(e.text().c_str(), "surrogateescape"));
  const auto path = nb::steal(PyUnicode_DecodeFSDefaultAndSize(e.path().data(), std::ssize(e.path())));
  if (!text.is_valid() || !path.is_valid()) return;
  const int number = e.error().value();
  nb::object error;
#if defined(_WIN32)
  // Python finds the number that belongs to an error of Windows.
  if (e.error().category() == std::system_category())
    error = nb::steal(PyObject_CallFunction(PyExc_OSError, "iOOi", 0, text.ptr(), path.ptr(), number));
  else
#endif
  error = nb::steal(PyObject_CallFunction(PyExc_OSError, "iOO", number, text.ptr(), path.ptr()));
  if (error.is_valid()) PyErr_SetObject(reinterpret_cast<PyObject*>(Py_TYPE(error.ptr())), error.ptr());
}

void RegisterErrors(nb::module_& module) {
  nb::object resource = nb::steal(PyErr_NewException("quixote.ResourceLimitError", PyExc_MemoryError, nullptr));
  if (!resource.is_valid()) throw nb::python_error();
  nb::object cancelled = nb::steal(PyErr_NewException("quixote.CancelledError", PyExc_RuntimeError, nullptr));
  if (!cancelled.is_valid()) throw nb::python_error();
  resource.attr("__doc__") = "Query or admission memory budget exhausted; a MemoryError subclass.";
  cancelled.attr("__doc__") = "Query cancelled; accepted work is drained before the error is returned.";
  module.attr("ResourceLimitError") = resource;
  module.attr("CancelledError") = cancelled;
  auto types = nb::make_tuple(resource, cancelled);
  auto* state = PyInterpreterState_GetDict(PyInterpreterState_Get());
  if (!state || PyDict_SetItemString(state, "quixote.exception_types", types.ptr()) < 0) throw nb::python_error();
  nb::register_exception_translator([](const std::exception_ptr& error, void* payload) {
    if (!error) StopThread();
    try { std::rethrow_exception(error); }
    catch (const PythonProducerError& e) { e.Restore(); }
    catch (const detail::FileError& e) { Raise(e); }
    catch (const EngineError& e) {
      auto* types = static_cast<PyObject*>(payload);
      PyObject* type = PyExc_RuntimeError;
      switch (e.code()) {
        case ErrorCode::Invalid: type = PyExc_ValueError; break;
        case ErrorCode::Type: type = PyExc_TypeError; break;
        case ErrorCode::ResourceLimit: type = PyTuple_GET_ITEM(types, 0); break;
        // The program ends, and this is a daemon thread. SystemExit ends it without a message, as
        // Python would do soon. If it stopped while it writes one, Python would abort, because it
        // could not flush stderr.
        case ErrorCode::Cancelled: type = LeftBehind() ? PyExc_SystemExit : PyTuple_GET_ITEM(types, 1); break;
        case ErrorCode::IO: type = PyExc_OSError; break;
        case ErrorCode::NotImplemented: type = PyExc_NotImplementedError; break;
        case ErrorCode::Internal: break;
      }
      PyErr_SetString(type, e.what());
    }
  }, types.ptr());
}
}  // namespace

void Bind(nb::module_& module) {
  PrepareWithGil();
  // For quixote/__init__.py.
  module.def("_finish_queries", &FinishQueries,
             "Cancel running queries and wait for them, except for Python sources that do not return. Returns whether all have finished.");
  module.def("_after_fork_in_child", &AfterForkInChild);
  module.def("_run_command", [](const std::vector<nb::bytes>& arguments) {
    std::vector<const char*> texts;
    for (const auto& argument : arguments) texts.push_back(argument.c_str());
    WithoutGil unlock;
    return command::Main(static_cast<int>(texts.size()), texts.data());
  }, "arguments"_a, "Runs the program quixote with these arguments and returns its exit code. See quixote._command.");
  RegisterErrors(module);
  BindTypes(module);
  nb::class_<PyRuntime>(module, "Runtime", "Shared CPU/I/O workers and admission budget. Close explicitly or use a with block.\n\nDefaults use all available process CPUs (affinity and cgroup aware), min(cpu_threads, 8)\nI/O threads, and 80% of physical/cgroup memory. In a small container, 96 MiB or half\nof it stay free. Thread counts are positive integers. memory_limit accepts integer bytes\nor a KiB/MiB/GiB string. Caller-held output can exceed this admission limit.\nkept_memory_limit is the most memory to keep between queries, and zero keeps none. It\ndefaults to a quarter of memory_limit and at most 8 GiB. Only Linux with 4 KiB pages keeps\nmemory so far.")
    .def("__init__", [](PyRuntime* self, nb::handle cpu, nb::handle io, nb::handle memory,
                        const std::string& executor, nb::handle directory, nb::handle max_spill, nb::handle kept) {
      auto options = RuntimeOptions::HostDefaults();
      if (!cpu.is_none()) {
        options.cpu_threads = Threads(cpu);
        if (io.is_none()) options.io_threads = RuntimeOptions::DefaultIoThreads(options.cpu_threads);
      }
      if (!io.is_none()) options.io_threads = Threads(io);
      if (!memory.is_none()) options.memory_limit = Bytes(memory);
      if (!directory.is_none()) options.spill_directory = detail::PathFromText(FilePath(directory));
      options.max_spill_bytes = Bytes(max_spill, "max_spill_bytes", true);
      if (!kept.is_none()) options.kept_memory_limit = Bytes(kept, "kept_memory_limit", true);
      std::shared_ptr<Runtime> runtime;
      {
        WithoutGil unlock;
        if (executor == "thread_pool") runtime = Runtime::Make(options);
        else if (executor == "tbb") {
#ifdef QUIXOTE_WITH_TBB
          runtime = MakeTbbRuntime(options);
#else
          throw EngineError(ErrorCode::NotImplemented, "Quixote was built without the TBB executor");
#endif
        } else throw EngineError(ErrorCode::Invalid, "unknown CPU executor: " + executor);
      }
      Remember(runtime);
      new (self) PyRuntime{std::move(runtime)};
    }, nb::kw_only(), "cpu_threads"_a = nb::none(), "io_threads"_a = nb::none(), "memory_limit"_a = nb::none(),
       "cpu_executor"_a = "thread_pool", "spill_directory"_a = nb::none(), "max_spill_bytes"_a = 0,
       "kept_memory_limit"_a = nb::none())
    .def_prop_ro("cpu_threads", [](const PyRuntime& self) { return self.value->cpu_threads(); },
                 "Configured CPU worker thread count.")
    .def_prop_ro("io_threads", [](const PyRuntime& self) { return self.value->io_threads(); },
                 "Configured I/O worker thread count.")
    .def_prop_ro("memory_limit", [](const PyRuntime& self) { return self.value->memory_limit(); },
                 "Configured admission memory limit in bytes.")
    .def_prop_ro("kept_memory_limit", [](const PyRuntime& self) { return self.value->kept_memory_limit(); },
                 "The most memory in bytes that the runtime keeps between queries, or zero.")
    .def("close", [](PyRuntime& self) { CloseNow(*self.value); })
    .def("stats", [](const PyRuntime& self) {
      auto stats = self.value->stats(); nb::dict out;
      out["active_reserved_bytes"] = stats.active_reserved_bytes;
      out["working_live_bytes"] = stats.working_live_bytes;
      out["held_bytes"] = stats.held_bytes;
      out["kept_bytes"] = stats.kept_bytes;
      out["peak_working_bytes"] = stats.peak_working_bytes;
      out["peak_reserved_bytes"] = stats.peak_reserved_bytes;
      out["peak_held_bytes"] = stats.peak_held_bytes;
      out["imported_logical_bytes"] = stats.imported_logical_bytes;
      out["metadata_logical_bytes"] = stats.metadata_logical_bytes;
      out["spilled_bytes"] = stats.spilled_bytes;
      out["peak_spilled_bytes"] = stats.peak_spilled_bytes;
      out["total_spilled_bytes"] = stats.total_spilled_bytes;
      return out;
    }, "Current byte counts and lifetime peaks for reserved, working and caller-held memory,\nand the freed memory that the runtime keeps for its next queries.")
    .def("__repr__", [](const PyRuntime& self) {
      return "Runtime(cpu_threads=" + std::to_string(self.value->cpu_threads()) +
             ", io_threads=" + std::to_string(self.value->io_threads()) +
             ", memory_limit=" + std::to_string(self.value->memory_limit()) + ")";
    })
    .def("__enter__", [](PyRuntime& self) -> PyRuntime& { return self; }, nb::rv_policy::reference_internal)
    .def("__exit__", [](PyRuntime& self, nb::handle, nb::handle, nb::handle) { CloseNow(*self.value); }, nb::arg().none(), nb::arg().none(), nb::arg().none());
  nb::class_<PySession>(module, "Session", "Build queries and manage a SQL catalog on a Runtime.\n\nOmit runtime to attach to the shared default Runtime. query_memory_limit defaults to\n1/4 of runtime.memory_limit, and a query that is alone can get up to half. Close cancels and drains this session's work without closing\nthe runtime; retained results stay usable.")
    .def("__init__", [](PySession* self, nb::handle runtime, nb::handle memory) {
      nb::object default_rt;
      nb::object env_query_limit = nb::none();
      PyRuntime* rt = nullptr;
      if (runtime.is_none()) {
        auto mod = nb::module_::import_("quixote");
        default_rt = mod.attr("default_runtime")();
        rt = nb::cast<PyRuntime*>(default_rt);
        if (memory.is_none()) {
          env_query_limit = mod.attr("_default_query_memory_limit")();
        }
      } else if (nb::isinstance<PyRuntime>(runtime)) {
        rt = nb::cast<PyRuntime*>(runtime);
      } else {
        throw nb::type_error("runtime must be a Runtime or None");
      }
      const auto limit = !memory.is_none()
          ? Bytes(memory, "query_memory_limit")
          : (!env_query_limit.is_none()
                 ? Bytes(env_query_limit, "query_memory_limit")
                 : RuntimeOptions::DefaultQueryMemoryLimit(rt->value->memory_limit()));
      auto runtime_ref = rt->value;
      auto session = std::shared_ptr<Session>(new Session(runtime_ref, limit), [](Session* session) {
        WithoutGil unlock; delete session;
      });
      if (memory.is_none() && env_query_limit.is_none()) detail::RuntimeAccess::LetQueriesGrow(*session);
#ifdef QUIXOTE_WITH_PARQUET
      EnableParquetSql(*session);
#endif
#ifdef QUIXOTE_WITH_VORTEX
      EnableVortexSql(*session);
#endif
      new (self) PySession{std::move(session), std::move(runtime_ref)};
    }, "runtime"_a = nb::none(), nb::kw_only(), "query_memory_limit"_a = nb::none())
    .def_prop_ro("runtime", [](const PySession& self) { return PyRuntime{self.runtime}; },
                 "The Runtime backing this session.")
    .def_prop_ro("query_memory_limit", [](const PySession& self) { return self.value->query_memory_limit(); },
                 "Default per-query working memory limit in bytes.")
    .def("__repr__", [](const PySession& self) {
      return "Session(query_memory_limit=" + std::to_string(self.value->query_memory_limit()) + ")";
    })
    .def("from_arrow", FromArrow, "input"_a,
         "Import an Arrow PyCapsule array/stream producer without requiring PyArrow.\nA table or an array can execute repeatedly, a stream or a reader once.\nQuixote Result/Batch inputs reuse their immutable owners.")
    .def("from_polars", FromPolars, "df"_a,
         "Import a Polars DataFrame or Series via the Arrow PyCapsule interface without requiring Polars.")
    .def("scan_parquet", [](PySession& self, nb::handle path,
                           std::optional<std::vector<std::string>> columns, bool binary_as_string, bool union_by_name, bool hive_partitioning) -> std::unique_ptr<PyQuery> {
#ifdef QUIXOTE_WITH_PARQUET
      std::vector<std::string> paths;
      if (PyUnicode_Check(path.ptr()) || PyBytes_Check(path.ptr()) || PyByteArray_Check(path.ptr()) ||
          PyObject_HasAttrString(path.type().ptr(), "__fspath__")) {
        paths.push_back(FilePath(path));
      } else {
        for (auto item : path) paths.push_back(FilePath(item));
      }
      WithoutGil unlock;
      return std::make_unique<PyQuery>(
          detail::parquet_scan::ScanParquetPaths(*self.value, paths, std::move(columns), {.binary_as_string = binary_as_string, .union_by_name = union_by_name, .hive_partitioning = hive_partitioning}), self.value);
#else
      throw EngineError(ErrorCode::NotImplemented, "Quixote was built without Parquet support");
#endif
    }, "path"_a, nb::kw_only(), "columns"_a = nb::none(), "binary_as_string"_a = false, "union_by_name"_a = false, "hive_partitioning"_a = false,
       "Scan a local path, directory, glob pattern, or iterable of them in order. columns limits input fields.\n"
       "With binary_as_string, bytes are text where a file does not say what they are.\n"
       "With union_by_name, a column is NULL where a file does not have it, and has a common type.\n"
       "With hive_partitioning, each folder such as year=2024 in the paths gives a column.\n"
       "Metadata is read during planning; data reads and decode run on execution.")
    .def("scan_vortex", [](PySession& self, nb::handle path,
                          std::optional<std::vector<std::string>> columns) -> std::unique_ptr<PyQuery> {
#ifdef QUIXOTE_WITH_VORTEX
      std::vector<std::string> paths;
      if (PyUnicode_Check(path.ptr()) || PyBytes_Check(path.ptr()) || PyByteArray_Check(path.ptr()) ||
          PyObject_HasAttrString(path.type().ptr(), "__fspath__")) {
        paths.push_back(FilePath(path));
      } else {
        for (auto item : path) paths.push_back(FilePath(item));
      }
      WithoutGil unlock;
      return std::make_unique<PyQuery>(ScanVortex(*self.value, paths, std::move(columns)), self.value);
#else
      (void)self; (void)path; (void)columns;
      NoVortex();
#endif
    }, "path"_a, nb::kw_only(), "columns"_a = nb::none(),
       "Scan a local path, directory, glob pattern, or iterable of them in order. columns limits input fields.\nMetadata is read during planning; data reads run on execution.")
    .def("register", [](PySession& self, std::string name, nb::handle source, nb::handle primary_key) {
      const auto key = ColumnNames(primary_key);
      if (!primary_key.is_none() && key.empty()) throw nb::value_error("a primary key needs at least one column");
      RegisterSource(self, std::move(name), source, key);
    }, "name"_a, "source"_a, nb::kw_only(), "primary_key"_a = nb::none(),
         "Register a SQL table name. source is a Query, Result, Batch, Arrow PyCapsule producer,\n"
         "or a Parquet or Vortex file, directory, glob pattern, or list of them. Arrow streams are materialized once.\n"
         "Registering an existing name replaces it.\n"
         "primary_key names columns whose values are unique and never null. It is a promise, not a check:\n"
         "the SQL planner relies on it, and a table that breaks it can give wrong results. Writing to the\n"
         "table drops it. If anything is wrong, also with the key, this raises and the name keeps what it had.")
    .def("unregister", [](PySession& self, std::string_view name) {
      WithoutGil unlock; return self.value->Unregister(name);
    }, "name"_a, "Remove a registered table or view. Returns False when the name is unknown.")
    .def("tables", [](const PySession& self) {
      auto entries = [&] { WithoutGil unlock; return self.value->ListTables(); }();
      nb::list names;
      for (const auto& entry : entries) names.append(nb::str(entry.name.c_str(), entry.name.size()));
      return names;
    }, "Names of registered tables and views.")
    .def("sql", [](PySession& self, nb::str text, nb::handle values, nb::handle tables, bool python_tables) {
      const auto statement = Text(text);
      if (python_tables && !tables.is_none()) {
        throw nb::value_error("python_tables=True cannot be combined with explicit tables=");
      }
      auto extra = SqlTables(self, tables);
      const auto params = Params(values);
      CallerScope scope;
      sql::TableResolver resolver;
      if (python_tables) {
        scope = CaptureCallerScope();
        if (scope.valid()) {
          resolver = [&self, &scope](std::string_view name) -> std::optional<Query> {
            WithGil lock;
            if (!lock) throw EngineError(ErrorCode::Cancelled, "Python is shutting down");
            return ResolveCallerTable(self, scope, name);
          };
        }
      }
      WithoutGil unlock;
      return std::make_unique<PyQuery>(sql::PlanText(*self.value, statement, extra, resolver, params), self.value);
    }, "statement"_a, nb::kw_only(), "params"_a = nb::none(), "tables"_a = nb::none(), "python_tables"_a = false,
       "Plan one read-only SQL statement as a lazy Query. Planning can read metadata, such as the\n"
       "footers of Parquet files, so a missing file raises here. Rows are read when the Query runs.\n"
       "params has a value for each ? of the statement, or for $1, $2 and so on.\n"
       "tables maps extra names to sources for this statement only. Pass python_tables=True\n"
       "(when tables is omitted) to resolve missing unqualified names from the caller's Python scope.\n"
       "Use execute() for DDL.")
    .def("sancho", [](PySession& self, std::string_view program, nb::handle values, nb::handle tables, nb::handle files) {
      const auto extra = SqlTables(self, tables);
      const auto params = NamedParams(values);
      const auto texts = Files(files);
      WithoutGil unlock;
      return std::make_unique<PyQuery>(self.value->Sancho(program, params, extra, texts), self.value);
    }, "program"_a, nb::kw_only(), "params"_a = nb::none(), "tables"_a = nb::none(), "files"_a = nb::none(),
       "EXPERIMENTAL: this and the language can still change. Plan a program in Sancho, a language for\n"
       "time series and tables, as a lazy Query for its last table. Its inputs are the tables that\n"
       "sql() finds by the same names. params has a value for each parameter of the program by its name,\n"
       "and tables maps extra names to sources for this program only. files has the texts of the files that\n"
       "the program uses, by the names that it gives them. They are only names: Quixote opens no file.")
    .def("check_sancho", [](PySession& self, std::string_view program, nb::handle values, nb::handle tables, nb::handle files) {
      const auto extra = SqlTables(self, tables);
      const auto params = NamedParams(values);
      const auto texts = Files(files);
      std::vector<SanchoMistake> mistakes;
      {
        WithoutGil unlock;
        mistakes = self.value->CheckSancho(program, params, extra, texts);
      }
      nb::list out;
      for (const auto& mistake : mistakes) {
        nb::dict one;
        const auto file = [](const std::optional<std::string>& name) -> nb::object { return name ? nb::object(nb::cast(*name)) : nb::none(); };
        one["file"] = file(mistake.file);
        one["kind"] = mistake.kind == ErrorCode::NotImplemented ? "not_supported" : mistake.kind == ErrorCode::Type ? "type" : "invalid";
        one["line"] = mistake.line;
        one["column"] = mistake.column;
        one["end_line"] = mistake.end_line;
        one["end_column"] = mistake.end_column;
        one["message"] = mistake.message;
        one["hint"] = mistake.hint;
        nb::list uses;
        for (const auto& use : mistake.uses) {
          nb::dict at;
          at["function"] = use.function;
          at["file"] = file(use.file);
          at["line"] = use.line;
          at["column"] = use.column;
          at["end_line"] = use.end_line;
          at["end_column"] = use.end_column;
          uses.append(at);
        }
        one["uses"] = uses;
        out.append(one);
      }
      return out;
    }, "program"_a, nb::kw_only(), "params"_a = nb::none(), "tables"_a = nb::none(), "files"_a = nb::none(),
       "EXPERIMENTAL: the mistakes for which sancho() would refuse a program, for an editor or an agent.\n"
       "The list is empty if it would not, and for now has only the first mistake. The words that are\n"
       "wrong stand from line and column to before end_line and end_column. All count from 1, and\n"
       "columns count characters. hint is what to write instead, or empty. If the words stand in a function\n"
       "of the program, uses has where that is used, from the inside to a table. file is the name of the file\n"
       "that has the words, and None for the program itself. kind is one of three:\n"
       "invalid, type for a column or a parameter whose data do not fit the type in the program, and\n"
       "not_supported for what the language has and Quixote has not yet.")
    .def("execute", [](PySession& self, nb::str text, nb::handle values, nb::handle tables, nb::handle memory,
                       nb::handle contexts, bool profile, bool python_tables) -> nb::object {
      CheckSignals();
      const auto statement = Text(text);
      if (python_tables && !tables.is_none()) {
        throw nb::value_error("python_tables=True cannot be combined with explicit tables=");
      }
      auto extra = SqlTables(self, tables);
      const auto params = Params(values);
      const auto options = Options(memory, contexts, profile);
      CallerScope scope;
      sql::TableResolver resolver;
      if (python_tables) {
        scope = CaptureCallerScope();
        if (scope.valid()) {
          resolver = [&self, &scope](std::string_view name) -> std::optional<Query> {
            WithGil lock;
            if (!lock) throw EngineError(ErrorCode::Cancelled, "Python is shutting down");
            return ResolveCallerTable(self, scope, name);
          };
        }
      }
      auto result = [&] {
        Starting starting;
        WithoutGil unlock;
        return sql::ExecuteScript(*self.value, statement, extra, options, resolver, params);
      }();
      if (!result.table) return nb::none();
      return nb::cast(std::move(*result.table));
    }, "statement"_a, nb::kw_only(), "params"_a = nb::none(), "tables"_a = nb::none(), "memory_limit"_a = nb::none(),
       "max_contexts"_a = nb::none(), "profile"_a = false, "python_tables"_a = false,
       "Run one or more semicolon-separated SQL statements, including CREATE/DROP VIEW,\n"
       "CREATE TABLE AS, DROP TABLE and COPY. Each statement commits on its own.\n"
       "params has a value for each ? of a single statement, or for $1, $2 and so on.\n"
       "Pass python_tables=True (when tables is omitted) to resolve missing unqualified names\n"
       "from the caller's Python scope (except inside CREATE VIEW).\n"
       "Returns the last statement's Result, or None if that statement is not a query. A query that\n"
       "finds nothing returns a Result without rows.")
    .def("cancel", [](PySession& self) { WithoutGil unlock; self.value->Cancel(); })
    .def("close", [](PySession& self) { CloseNow(*self.value); })
    .def("__enter__", [](PySession& self) -> PySession& { return self; }, nb::rv_policy::reference_internal)
    .def("__exit__", [](PySession& self, nb::handle, nb::handle, nb::handle) { CloseNow(*self.value); }, nb::arg().none(), nb::arg().none(), nb::arg().none());
  nb::class_<Expr>(module, "Expr", "Lazy native expression. Use &, | and ~ for booleans, with parentheses around comparisons.\n\nExpressions have no Python truth value. Types and field names bind when added\nto a query. Integers and floating-point numbers of different types are widened to a common one,\nexcept that UInt64 and a signed integer can only be compared. Other operands must have the same\ntype: use cast().")
    .def("__add__", [](const Expr& self, nb::handle other) { return self.Add(Expression(other)); }, nb::is_operator())
    .def("__radd__", [](const Expr& self, nb::handle other) { return Expression(other).Add(self); }, nb::is_operator())
    .def("__sub__", [](const Expr& self, nb::handle other) { return self.Subtract(Expression(other)); }, nb::is_operator())
    .def("__rsub__", [](const Expr& self, nb::handle other) { return Expression(other).Subtract(self); }, nb::is_operator())
    .def("__truediv__", [](const Expr& self, nb::handle other) { return self.Divide(Expression(other)); }, nb::is_operator())
    .def("__rtruediv__", [](const Expr& self, nb::handle other) { return Expression(other).Divide(self); }, nb::is_operator())
    .def("int_divide", [](const Expr& self, nb::handle other) { return self.IntDivide(Expression(other)); }, "other"_a)
    .def("modulo", [](const Expr& self, nb::handle other) { return self.Modulo(Expression(other)); }, "other"_a)
    .def("__mod__", [](const Expr& self, nb::handle other) { return self.Modulo(Expression(other)); }, nb::is_operator())
    .def("__rmod__", [](const Expr& self, nb::handle other) { return Expression(other).Modulo(self); }, nb::is_operator())
    .def("__neg__", &Expr::Negate, nb::is_operator())
    .def("cast", [](const Expr& self, Type type, const std::string& rounding) { return self.Cast(std::move(type), RoundingOf(rounding)); },
         "type"_a, nb::kw_only(), "rounding"_a = "nearest",
         "Convert to another type. A number with more digits than the type keeps is rounded as in a SQL CAST:\n"
         "2.7 becomes 3 as an int64, unlike in NumPy, pandas and Polars, which drop the digits. A half goes to the\n"
         "even integer from a floating-point number, and away from zero otherwise.\n"
         "rounding=\"truncate\" drops the digits, so that 2.7 becomes 2.")
    .def("try_cast", [](const Expr& self, Type type, const std::string& rounding) { return self.TryCast(std::move(type), RoundingOf(rounding)); },
         "type"_a, nb::kw_only(), "rounding"_a = "nearest", "The same as cast(), but gives null in place of an error.")
    .def("abs", &Expr::Abs)
    .def("floor", &Expr::Floor)
    .def("ceil", &Expr::Ceil)
    .def("round", [](const Expr& self, nb::handle digits) {
      if (!PyLong_Check(digits.ptr()) || PyBool_Check(digits.ptr()))
        throw nb::type_error("round digits must be a signed 32-bit integer");
      const auto value = PyLong_AsLongLong(digits.ptr());
      if (PyErr_Occurred()) throw nb::python_error();
      if (value < INT32_MIN || value > INT32_MAX) {
        PyErr_SetString(PyExc_OverflowError, "round digits exceeds int32");
        throw nb::python_error();
      }
      return self.Round(static_cast<int32_t>(value));
    }, "digits"_a = 0)
    .def("trunc", [](const Expr& self, nb::handle digits) {
      if (!PyLong_Check(digits.ptr()) || PyBool_Check(digits.ptr()))
        throw nb::type_error("trunc digits must be a signed 32-bit integer");
      const auto value = PyLong_AsLongLong(digits.ptr());
      if (PyErr_Occurred()) throw nb::python_error();
      if (value < INT32_MIN || value > INT32_MAX) {
        PyErr_SetString(PyExc_OverflowError, "trunc digits exceeds int32");
        throw nb::python_error();
      }
      return self.Trunc(static_cast<int32_t>(value));
    }, "digits"_a = 0)
    .def("sqrt", &Expr::Sqrt)
    .def("power", [](const Expr& self, nb::handle exponent) { return self.Power(Expression(exponent)); }, "exponent"_a)
    .def("ln", &Expr::Ln)
    .def("log10", &Expr::Log10)
    .def("log2", &Expr::Log2)
    .def("exp", &Expr::Exp)
    .def("sign", &Expr::Sign)
    .def("sin", &Expr::Sin)
    .def("cos", &Expr::Cos)
    .def("tan", &Expr::Tan)
    .def("cot", &Expr::Cot)
    .def("asin", &Expr::Asin)
    .def("acos", &Expr::Acos)
    .def("atan", &Expr::Atan)
    .def("sinh", &Expr::Sinh)
    .def("cosh", &Expr::Cosh)
    .def("tanh", &Expr::Tanh)
    .def("asinh", &Expr::Asinh)
    .def("acosh", &Expr::Acosh)
    .def("atanh", &Expr::Atanh)
    .def("cbrt", &Expr::Cbrt)
    .def("degrees", &Expr::Degrees)
    .def("radians", &Expr::Radians)
    .def("atan2", [](const Expr& self, nb::handle x) { return self.Atan2(Expression(x)); }, "x"_a)
    .def("is_nan", &Expr::IsNan)
    .def("is_infinite", &Expr::IsInfinite)
    .def("is_finite", &Expr::IsFinite)
    .def("bitwise_not", &Expr::BitwiseNot)
    .def("gcd", [](const Expr& self, nb::handle other) { return self.Gcd(Expression(other)); }, "other"_a)
    .def("lcm", [](const Expr& self, nb::handle other) { return self.Lcm(Expression(other)); }, "other"_a)
    .def("bitwise_and", [](const Expr& self, nb::handle other) { return self.BitwiseAnd(Expression(other)); }, "other"_a)
    .def("bitwise_or", [](const Expr& self, nb::handle other) { return self.BitwiseOr(Expression(other)); }, "other"_a)
    .def("bitwise_xor", [](const Expr& self, nb::handle other) { return self.BitwiseXor(Expression(other)); }, "other"_a)
    .def("shift_left", [](const Expr& self, nb::handle count) { return self.ShiftLeft(Expression(count)); }, "count"_a)
    .def("shift_right", [](const Expr& self, nb::handle count) { return self.ShiftRight(Expression(count)); }, "count"_a)
    .def("hour", &Expr::Hour)
    .def("minute", &Expr::Minute)
    .def("second", &Expr::Second)
    .def("date_trunc", &Expr::DateTrunc, "unit"_a)
    .def("time_bucket", [](const Expr& e, nb::handle width) {
      auto interval = Interval(width);
      if (!interval) throw nb::type_error("the width of a time bucket must be a timedelta or a (count, unit) pair");
      if (interval->second == "nanosecond") {
        if (interval->first % 1000) throw nb::value_error("the width of a time bucket must be whole microseconds");
        interval = {interval->first / 1000, "microsecond"};
      }
      return e.TimeBucket(interval->first, std::move(interval->second));
    }, "width"_a, "The start of the bucket that a date or timestamp lies in. width is a timedelta or a pair such as (3, 'month').")
    .def("day_of_week", &Expr::DayOfWeek)
    .def("iso_day_of_week", &Expr::IsoDayOfWeek)
    .def("day_of_year", &Expr::DayOfYear)
    .def("week", &Expr::Week)
    .def("quarter", &Expr::Quarter)
    .def("epoch", &Expr::Epoch)
    .def("year", &Expr::Year)
    .def("month", &Expr::Month)
    .def("day", &Expr::Day)
    .def("date_add_days", [](const Expr& self, nb::handle days) { return self.DateAddDays(Expression(days)); }, "days"_a)
    .def("date_diff_days", [](const Expr& self, nb::handle start) { return self.DateDiffDays(Expression(start)); }, "start"_a)
    .def("date_add_interval", [](const Expr& self, std::string unit, nb::handle count) {
      return self.DateAddInterval(std::move(unit), Expression(count));
    }, "unit"_a, "count"_a)
    .def("date_diff", [](const Expr& self, std::string unit, nb::handle start) {
      return self.DateDiff(std::move(unit), Expression(start));
    }, "unit"_a, "start"_a)
    .def("strftime", &Expr::Strftime, "format"_a)
    .def("strptime", &Expr::Strptime, "format"_a)
    .def("try_strptime", &Expr::TryStrptime, "format"_a)
    .def("struct_field", &Expr::StructField, "name"_a)
    .def("map_keys", &Expr::MapKeys)
    .def("map_values", &Expr::MapValues)
    .def("map_get", [](const Expr& self, nb::handle key) {
      return key.is_none() ? self.MapGet(std::nullopt) : self.MapGet(Expression(key));
    }, nb::arg("key").none())
    .def("list_length", &Expr::ListLength)
    .def("__getitem__", [](const Expr& self, nb::handle at) {
      if (PySlice_Check(at.ptr())) {
        if (!at.attr("step").is_none()) throw nb::value_error("the slice of an expression cannot have a step");
        const nb::object begin = at.attr("start"), end = at.attr("stop");
        return self.SliceRange(begin.is_none() ? Lit(int64_t{0}) : Position(begin), end.is_none() ? std::nullopt : std::optional(Position(end)));
      }
      if (!PyLong_Check(at.ptr()) || PyBool_Check(at.ptr()))
        throw nb::type_error("write e[0] for an element of a list, and e[0:2] for a part of a list or text. "
                             "struct_field() has the fields of a struct and map_get() the items of a map");
      const auto index = PyLong_AsLongLong(at.ptr());
      if (PyErr_Occurred()) throw nb::python_error();
      return self.ListElement(index);
    }, nb::arg("at").none(), "e[0] is the first element of a list, and e[-1] the last one. e[0:2] has the first two elements of a list, or\n"
               "characters of a text. The ends of a slice can be expressions.")
    // Only for names that are not there. Two of them counted in other ways than Python, so nobody may guess what to write.
    .def("__getattr__", [](const Expr&, const std::string& name) -> nb::object {
      std::string message = "'quixote.Expr' object has no attribute '" + name + "'";
      if (name == "slice") message += ". Write e[1:3] for e.slice(2, 3), and e[1:-1] for e.slice(2, -2): positions count as in Python, from zero and without the end";
      if (name == "list_element") message += ". Write e[0] for e.list_element(0)";
      throw nb::attribute_error(message.c_str());
    })
    .def("list_contains", [](const Expr& self, nb::handle v) {
      return v.is_none() ? self.ListContains(std::nullopt) : self.ListContains(Expression(v));
    }, nb::arg("value").none())
    .def("length", &Expr::Length)
    .def("byte_length", &Expr::ByteLength)
    .def("lower", &Expr::Lower)
    .def("upper", &Expr::Upper)
    .def("trim", [](const Expr& self, nb::handle chars) { return self.Trim(OptionalExpression(chars)); },
         "characters"_a = nb::none())
    .def("ltrim", [](const Expr& self, nb::handle chars) { return self.LTrim(OptionalExpression(chars)); },
         "characters"_a = nb::none())
    .def("rtrim", [](const Expr& self, nb::handle chars) { return self.RTrim(OptionalExpression(chars)); },
         "characters"_a = nb::none())
    .def("concat", [](const Expr& self, nb::handle other) { return self.Concat(Expression(other)); }, "other"_a)
    .def("starts_with", &Expr::StartsWith, "prefix"_a)
    .def("ends_with", &Expr::EndsWith, "suffix"_a)
    .def("contains", &Expr::Contains, "needle"_a)
    .def("like", [](const Expr& self, nb::handle pattern, std::string escape) {
      return self.Like(Expression(pattern), std::move(escape));
    }, "pattern"_a, "escape"_a = "")
    .def("ilike", [](const Expr& self, nb::handle pattern, std::string escape) {
      return self.ILike(Expression(pattern), std::move(escape));
    }, "pattern"_a, "escape"_a = "")
    .def("substr", nb::overload_cast<int64_t, int64_t>(&Expr::Substr, nb::const_), "start_1based"_a, "length"_a)
    .def("substr", [](const Expr& self, nb::handle start, nb::handle length) {
      return self.Substr(Expression(start), OptionalExpression(length));
    }, "start_1based"_a, "length"_a = nb::none())
    .def("between", [](const Expr& self, nb::handle low, nb::handle high) {
      return detail::ExprAccess::Between(self, Expression(low), Expression(high));
    }, "low"_a, "high"_a, "Whether the value is at least low and at most high. Both ends are included, as in SQL.")
    .def("is_in", [](const Expr& self, nb::sequence items) {
      std::vector<InValue> values;
      values.reserve(nb::len(items));
      for (auto item : items) {
        if (item.is_none()) values.emplace_back(std::monostate{});
        else if (PyBytes_Check(item.ptr())) values.emplace_back(BinaryValue{std::string(BytesView(item))});
        else if (PyUnicode_Check(item.ptr())) values.emplace_back(Text(item));
        else if (PyLong_Check(item.ptr()) && !PyBool_Check(item.ptr())) {
          int overflow = 0;
          auto n = PyLong_AsLongLongAndOverflow(item.ptr(), &overflow);
          if (overflow) {
            auto u = PyLong_AsUnsignedLongLong(item.ptr());
            if (PyErr_Occurred()) throw nb::python_error();
            values.emplace_back(static_cast<uint64_t>(u));
          } else values.emplace_back(static_cast<int64_t>(n));
        } else if (nb::isinstance(item, nb::module_::import_("datetime").attr("datetime")))
          values.emplace_back(TimestampLiteral(item));
        else if (nb::isinstance(item, nb::module_::import_("datetime").attr("date"))) {
          const auto date = nb::module_::import_("datetime").attr("date");
          values.emplace_back(DateValue{(nb::cast<int64_t>(date.attr("toordinal")(item)) - 719163) * 86400000});
        } else throw nb::type_error("is_in expects integers, strings, bytes, dates, datetimes or None");
      }
      return self.IsIn(std::move(values));
    }, "values"_a)
    .def("replace", &Expr::Replace, "old"_a, "new"_a)
    .def("regexp_like", &Expr::RegexpLike, "pattern"_a)
    .def("regexp_extract", [](const Expr& self, std::string pattern, nb::int_ group) {
      if (PyBool_Check(group.ptr())) throw nb::type_error("group must be an integer");
      auto index = PyLong_AsLongLong(group.ptr());
      if (PyErr_Occurred()) throw nb::python_error();
      return self.RegexpExtract(std::move(pattern), index);
    }, "pattern"_a, "group"_a.noconvert() = 0)
    .def("regexp_replace", &Expr::RegexpReplace, "pattern"_a, "replacement"_a,
         nb::kw_only(), "replace_all"_a.noconvert() = false)
    .def("split_part", &Expr::SplitPart, "delimiter"_a, "part_number"_a)
    .def("left", [](const Expr& self, nb::handle count) { return self.Left(Expression(count)); }, "count"_a)
    .def("right", [](const Expr& self, nb::handle count) { return self.Right(Expression(count)); }, "count"_a)
    .def("lpad", [](const Expr& self, nb::handle length, nb::handle pad) {
      return self.LPad(Expression(length), Expression(pad));
    }, "length"_a, "pad"_a = " ")
    .def("rpad", [](const Expr& self, nb::handle length, nb::handle pad) {
      return self.RPad(Expression(length), Expression(pad));
    }, "length"_a, "pad"_a = " ")
    .def("repeat", [](const Expr& self, nb::handle count) { return self.Repeat(Expression(count)); }, "count"_a)
    .def("reverse", &Expr::Reverse)
    .def("strpos", [](const Expr& self, nb::handle needle) { return self.Strpos(Expression(needle)); }, "needle"_a)
    .def("initcap", &Expr::InitCap)
    .def("ascii", &Expr::Ascii)
    .def("chr", &Expr::Chr)
    .def("hex", &Expr::Hex)
    .def("md5", &Expr::Md5)
    .def("translate", [](const Expr& self, nb::handle from, nb::handle to) {
      return self.Translate(Expression(from), Expression(to));
    }, "from_chars"_a, "to_chars"_a)
    .def("stddev_samp", &Expr::StddevSamp)
    .def("stddev_pop", &Expr::StddevPop)
    .def("var_samp", &Expr::VarSamp)
    .def("var_pop", &Expr::VarPop)
    .def("any_value", &Expr::AnyValue, "One of the values of a group. It is only null if all are.")
    .def("median", &Expr::Median,
         "The middle value. Between two middle values it is halfway, or the lower one for strings and booleans.")
    .def("quantile_cont", &Expr::QuantileCont, "fraction"_a,
         "The value at a fraction from 0 to 1 of the sorted values, interpolated between two of them.")
    .def("quantile_disc", &Expr::QuantileDisc, "fraction"_a,
         "The first value with at least this fraction of the values at or before it.")
    .def("string_agg", [](const Expr& e, std::string separator, nb::handle order_by) {
      return e.StringAgg(std::move(separator), SortKeys(order_by));
    }, "separator"_a = ",", nb::kw_only(), "order_by"_a = nb::none(),
         "Join the non-null strings of a group. Without order_by they can come in any order.")
    .def("first", [](const Expr& e, nb::handle order_by) {
      if (order_by.is_none()) throw nb::type_error("first() needs an order: write first(order_by=\"time\"), or any_value() for any one of the values");
      return e.First(SortKeys(order_by));
    }, nb::kw_only(), "order_by"_a = nb::none(), nb::sig("def first(self, *, order_by: object) -> Expr"),
         "The value in the first row of a group in an order, which can be null.")
    .def("last", [](const Expr& e, nb::handle order_by) {
      if (order_by.is_none()) throw nb::type_error("last() needs an order: write last(order_by=\"time\"), or any_value() for any one of the values");
      return e.Last(SortKeys(order_by));
    }, nb::kw_only(), "order_by"_a = nb::none(), nb::sig("def last(self, *, order_by: object) -> Expr"),
         "The value in the last row of a group in an order, which can be null.")
    .def("arg_min", [](const Expr& e, nb::handle by) { return e.ArgMin(Named(by)); }, "by"_a,
         "The value in the row where by is least. Rows where either is null do not count.")
    .def("arg_max", [](const Expr& e, nb::handle by) { return e.ArgMax(Named(by)); }, "by"_a,
         "The value in the row where by is greatest. Rows where either is null do not count.")
    .def("corr", [](const Expr& e, nb::handle x) { return e.Corr(Named(x)); }, "x"_a,
         "The correlation with x over the rows where both are present.")
    .def("covar_pop", [](const Expr& e, nb::handle x) { return e.CovarPop(Named(x)); }, "x"_a)
    .def("covar_samp", [](const Expr& e, nb::handle x) { return e.CovarSamp(Named(x)); }, "x"_a)
    .def("regr_slope", [](const Expr& e, nb::handle x) { return e.RegrSlope(Named(x)); }, "x"_a,
         "The slope of the least-squares line through the pairs of x and this value.")
    .def("list_agg", [](const Expr& e, nb::handle order_by) { return e.ListAgg(SortKeys(order_by)); },
         nb::kw_only(), "order_by"_a = nb::none(),
         "Collect all values of a group into a list, nulls included. Without order_by they can come in any order.")
    .def("bit_and", &Expr::BitAnd, "Combine the non-null integers of a group with a bitwise AND.")
    .def("bit_or", &Expr::BitOr, "Combine the non-null integers of a group with a bitwise OR.")
    .def("bit_xor", &Expr::BitXor, "Combine the non-null integers of a group with a bitwise XOR.")
    .def("stddev", &Expr::StddevSamp)
    .def("variance", &Expr::VarSamp)
    .def("avg", &Expr::Avg)
    .def("min", &Expr::Min)
    .def("max", &Expr::Max)
    .def("__mul__", [](const Expr& self, nb::handle other) { return self.Multiply(Expression(other)); }, nb::is_operator())
    .def("__rmul__", [](const Expr& self, nb::handle other) { return Expression(other).Multiply(self); }, nb::is_operator())
    .def("__lt__", [](const Expr& self, nb::handle other) { return self.Less(Expression(other)); }, nb::is_operator())
    .def("__gt__", [](const Expr& self, nb::handle other) { return Expression(other).Less(self); }, nb::is_operator())
    .def("__le__", [](const Expr& self, nb::handle other) { return self.LessEqual(Expression(other)); }, nb::is_operator())
    .def("__ge__", [](const Expr& self, nb::handle other) { return Expression(other).LessEqual(self); }, nb::is_operator())
    .def("__eq__", [](const Expr& self, nb::handle other) { return self.Equal(Expression(other)); }, nb::is_operator())
    .def("__ne__", [](const Expr& self, nb::handle other) { return self.NotEqual(Expression(other)); }, nb::is_operator())
    .def("__and__", [](const Expr& self, nb::handle other) { return self.And(Expression(other)); }, nb::is_operator())
    .def("__rand__", [](const Expr& self, nb::handle other) { return Expression(other).And(self); }, nb::is_operator())
    .def("__or__", [](const Expr& self, nb::handle other) { return self.Or(Expression(other)); }, nb::is_operator())
    .def("__ror__", [](const Expr& self, nb::handle other) { return Expression(other).Or(self); }, nb::is_operator())
    .def("__invert__", &Expr::Not, nb::is_operator())
    .def("is_null", &Expr::IsNull, "Test for null; returns a non-null boolean expression. Argument failures propagate.")
    .def("is_not_null", &Expr::IsNotNull, "Test for a non-null value; returns a non-null boolean expression.")
    .def("__bool__", [](const Expr&) -> bool { throw nb::type_error("expressions have no truth value; pass them to filter or select"); })
    .def("sum", &Expr::Sum, "Sum numeric values, ignoring nulls. Empty/all-null input returns null.")
    .def("count_distinct", &Expr::CountDistinct, "Count different non-null values in each group.")
    .def("count", &Expr::Count, "Count non-null values, including false booleans. Empty input returns zero.")
    .def("first_value", &Expr::FirstValue, nb::kw_only(), "ignore_nulls"_a = false,
         "Read the first row of the window frame.")
    .def("last_value", &Expr::LastValue, nb::kw_only(), "ignore_nulls"_a = false,
         "Read the last row of the window frame.")
    .def("nth_value", &Expr::NthValue, "n"_a, nb::kw_only(), "ignore_nulls"_a = false,
         "Read the nth row of the window frame, counted from one. A shorter frame returns null.")
    .def("time_mean", &Expr::TimeMean,
         "The mean over time in a window join whose range has an end: each value counts for as long as it holds, which is until\n"
         "the next row of its series. It begins with the row that was valid at the start, also without valid_at_start. The time of\n"
         "a null does not count. If no time counts at all, the result is the value that holds at the end.")
    .def("ewm_mean", [](const Expr& e, nb::handle span, nb::handle half_life, nb::handle alpha, bool adjust) {
      if ((!span.is_none()) + (!half_life.is_none()) + (!alpha.is_none()) != 1)
        throw nb::value_error("give one of span, half_life and alpha");
      if (!alpha.is_none()) return e.EwmMean(As<double>(alpha, "alpha must be a number"), adjust);
      if (!span.is_none()) {
        const auto rows = As<double>(span, "span must be a number of rows");
        if (!(rows >= 1)) throw nb::value_error("span must be at least 1");
        return e.EwmMean(2 / (rows + 1), adjust);
      }
      if (PyLong_Check(half_life.ptr()) || PyFloat_Check(half_life.ptr())) {
        const auto rows = nb::cast<double>(half_life);
        if (!(rows > 0)) throw nb::value_error("half_life must be positive");
        return e.EwmMean(-std::expm1(-std::log(2.) / rows), adjust);
      }
      if (!adjust) throw nb::value_error("a half_life in time works only with adjust=True");
      auto interval = Interval(half_life);
      if (!interval) throw nb::type_error("half_life must be a number of rows, a timedelta or a (count, unit) pair");
      return e.EwmMeanByTime(interval->first, std::move(interval->second));
    }, nb::kw_only(), "span"_a = nb::none(), "half_life"_a = nb::none(), "alpha"_a = nb::none(), "adjust"_a = true,
       "Average the rows of the partition up to this one with weights that fall with their age, for use in\n"
       "window(). Give the age in rows as a span, half-life or alpha, or as a half-life in time.")
    .def("lag", [](const Expr& e, int64_t offset, nb::handle value, bool ignore_nulls) {
      return e.Lag(offset, value.is_none() ? std::nullopt : std::optional(Literal(value)), ignore_nulls);
    }, "offset"_a = 1, "default"_a = nb::none(), nb::kw_only(), "ignore_nulls"_a = false)
    .def("lead", [](const Expr& e, int64_t offset, nb::handle value, bool ignore_nulls) {
      return e.Lead(offset, value.is_none() ? std::nullopt : std::optional(Literal(value)), ignore_nulls);
    }, "offset"_a = 1, "default"_a = nb::none(), nb::kw_only(), "ignore_nulls"_a = false)
    .def("alias", &Expr::Alias, "name"_a, "Name this output expression.");
  module.def("coalesce", [](nb::args args) {
    std::vector<Expr> expressions;
    expressions.reserve(args.size());
    for (auto arg : args) expressions.push_back(Expression(arg));
    return Coalesce(std::move(expressions));
  }, "Return the first non-null value from two or more arguments of identical type.");
  module.def("greatest", [](nb::args args) {
    std::vector<Expr> expressions;
    expressions.reserve(args.size());
    for (auto arg : args) expressions.push_back(Expression(arg));
    return Greatest(std::move(expressions));
  }, "Return the largest non-null value from two or more compatible arguments.");
  module.def("least", [](nb::args args) {
    std::vector<Expr> expressions;
    expressions.reserve(args.size());
    for (auto arg : args) expressions.push_back(Expression(arg));
    return Least(std::move(expressions));
  }, "Return the smallest non-null value from two or more compatible arguments.");
  module.def("struct_", [](nb::kwargs fields) {
    std::vector<std::pair<std::string, Expr>> values;
    for (auto [name, value] : fields) values.emplace_back(Text(name), Expression(value));
    return StructPack(std::move(values));
  });
  module.def("list_", [](nb::args args) {
    std::vector<Expr> values;
    values.reserve(args.size());
    for (auto arg : args) values.push_back(Expression(arg));
    return ListPack(std::move(values));
  }, "Return a list of these values in each row. No values give an empty list of int32; cast it to another type.");
  module.def("make_date", [](nb::handle year, nb::handle month, nb::handle day) {
    return MakeDate(Expression(year), Expression(month), Expression(day));
  }, "year"_a, "month"_a, "day"_a, "Build a Date32 from integers; a row out of range is an error.");
  module.def("make_time", [](nb::handle hour, nb::handle minute, nb::handle second) {
    return MakeTime(Expression(hour), Expression(minute), Expression(second));
  }, "hour"_a, "minute"_a, "second"_a, "Build a microsecond time of day; seconds may have a fraction.");
  module.def("make_timestamp", [](nb::handle year, nb::handle month, nb::handle day, nb::handle hour,
                                  nb::handle minute, nb::handle second) {
    return MakeTimestamp(Expression(year), Expression(month), Expression(day), Expression(hour),
                         Expression(minute), Expression(second));
  }, "year"_a, "month"_a, "day"_a, "hour"_a, "minute"_a, "second"_a,
     "Build a microsecond timestamp; seconds may have a fraction.");
  module.def("null_if", [](nb::handle a, nb::handle b) {
    return NullIf(Expression(a), Expression(b));
  }, "a"_a, "b"_a);
  module.def("if_else", [](nb::handle cond, nb::handle then_expr, nb::handle else_expr) {
    if (then_expr.is_none() || else_expr.is_none())
      throw nb::type_error("if_else() cannot tell which type None has: write qe.lit_null(type), such as qe.lit_null(qe.Type.float64)");
    return IfElse(Expression(cond), Expression(then_expr), Expression(else_expr));
  }, "cond"_a, "then_expr"_a.none(), "else_expr"_a.none());
  module.def("col", [](nb::str name) { return Col(Text(name)); }, "name"_a, "Reference an input column by its exact name; binding validates it.");
  module.def("lit_int8", &LitInt8, "value"_a);
  module.def("lit_int16", &LitInt16, "value"_a);
  module.def("lit_uint8", &LitUInt8, "value"_a);
  module.def("lit_uint16", &LitUInt16, "value"_a);
  module.def("lit_uint32", &LitUInt32, "value"_a);
  module.def("lit_uint64", &LitUInt64, "value"_a);
  module.def("lit_float32", &LitFloat32, "value"_a, "Create a single-precision floating-point literal.");
  module.def("lit_null", &LitNull, "type"_a, "Create a typed SQL NULL literal.");
  module.def("lit", Literal, "value"_a, "Create a scalar literal. Use bytes for binary and a naive or UTC datetime for timestamps.");
  module.def("row_number", RowNumber);
  module.def("rank", Rank);
  module.def("dense_rank", DenseRank);
  nb::class_<SortKey>(module, "SortKey")
    .def(nb::init<std::string, bool, bool>(), "name"_a, nb::kw_only(),
         "descending"_a = false, "nulls_first"_a = false);
  nb::class_<WindowFrame>(module, "WindowFrame",
      "The rows of its partition that a window function reads for each row. Create one with\n"
      "rows_between, range_between or groups_between.");
  const auto define_frame = [&](const char* name, WindowFrame::Unit unit, const char* doc) {
    module.def(name, [unit](nb::handle start, nb::handle end, nb::handle exclude) {
      return WindowFrame{unit, FrameEdge(start), FrameEdge(end), FrameExclusion(exclude)};
    }, "start"_a.none(), "end"_a.none(), nb::kw_only(), "exclude"_a = nb::none(), doc);
  };
  define_frame("rows_between", WindowFrame::Unit::Rows,
      "A frame between two row offsets from the current row. Negative offsets come before it.\n"
      "None reaches the end of the partition. exclude is 'current_row', 'group', 'ties', 'following' or 'preceding'.");
  define_frame("range_between", WindowFrame::Unit::Range,
      "A frame between two distances from the current row's order key. Pass numbers, or a\n"
      "timedelta or (count, unit) pair such as (-1, 'month') for dates and times. Zero includes\n"
      "every row with an equal key.");
  define_frame("groups_between", WindowFrame::Unit::Groups,
      "A frame between two offsets counted in groups of rows with equal order keys.");
  module.def("count_rows", CountRows, "Count selected rows, including null values. Empty input returns zero.");
  nb::class_<PyQuery>(module, "Query", "Immutable bound query. Plan methods return new queries; collect/stream/sink execute them.\n\nArray inputs are reusable; imported stream inputs admit one execution. Inspect\nschema or explain without pulling source batches.")
    .def_prop_ro("schema", [](const PyQuery& self) -> Schema { return self.value->schema(); },
                 "Independent output schema snapshot; does not execute or retain output buffers.")
    .def("filter", [](const PyQuery& self, Expr predicate) {
      return std::make_unique<PyQuery>(self.value->Filter(std::move(predicate)), self.session);
    }, "predicate"_a, "Keep valid true rows. False and null predicate values are discarded.")
    .def("select", [](const PyQuery& self, nb::args expressions, nb::kwargs named) {
      return std::make_unique<PyQuery>(self.value->Select(Outputs(expressions, named, Named)), self.session);
    }, "Project column names, expressions or scalar literals. Name a computed column with a keyword, as in\n"
       "select(\"city\", total=col(\"fare\") + col(\"tip\")), or with alias().\nReductions can stand together in one expression, but cannot be mixed with row expressions.")
    .def("with_columns", &WithColumns,
         "Add computed columns to all columns of the query. A keyword names one, as in with_columns(double=col(\"x\") * 2),\n"
         "and so does alias(). One with the name of a column takes its place. All expressions read the columns as they were.")
    .def("drop", &DropColumns, "Leave out columns by name.")
    .def("distinct", [](const PyQuery& self) {
      return std::make_unique<PyQuery>(self.value->Distinct(), self.session);
    }, "Keep one copy of each row. Nulls compare equal.")
    .def("group_by", [](const PyQuery& self, nb::list keys, nb::list aggregates) {
      std::vector<Expr> grouped, values;
      for (auto key : keys)
        grouped.push_back(PyUnicode_Check(key.ptr()) ? Col(Text(key)) : Expression(key));
      for (auto value : aggregates) values.push_back(Expression(value));
      return std::make_unique<PyQuery>(self.value->GroupBy(std::move(grouped), std::move(values)), self.session);
    }, "keys"_a, "aggregates"_a)
    .def("group_by", [](const PyQuery& self, nb::args expressions) {
      std::vector<Expr> keys; keys.reserve(expressions.size());
      for (nb::handle key : expressions)
        keys.push_back(PyUnicode_Check(key.ptr()) ? Col(Text(key)) : Expression(key));
      return std::make_unique<PyGroupedQuery>(*self.value, self.session, std::move(keys));
    }, "Group by column names or expressions of any type, then call agg. Null keys group together;\noutput order is unspecified. Groups that do not fit the query budget need a spill directory.\nThe values that one group keeps for a quantile, string_agg or list_agg must always fit.")
    .def("union_all", [](const PyQuery& self, const PyQuery& other) {
      return std::make_unique<PyQuery>(self.value->UnionAll(*other.value), self.session);
    }, "other"_a, "Append the rows of another query from the same session in input order.")
    .def("intersect", [](const PyQuery& self, const PyQuery& other, bool all) {
      return std::make_unique<PyQuery>(self.value->Intersect(*other.value, all), self.session);
    }, "other"_a, nb::kw_only(), "all"_a = false,
       "Keep rows in both queries. With all=True, keep the smaller number of copies.")
    .def("except_", [](const PyQuery& self, const PyQuery& other, bool all) {
      return std::make_unique<PyQuery>(self.value->Except(*other.value, all), self.session);
    }, "other"_a, nb::kw_only(), "all"_a = false,
       "Keep rows absent from the other query. With all=True, subtract its copies.")
    .def("join", [](const PyQuery& self, const PyQuery& other, nb::object on, nb::object left_on,
                    nb::object right_on, std::string how, std::optional<Expr> filter, std::string suffix) {
      if (!on.is_none() && (!left_on.is_none() || !right_on.is_none()))
        throw nb::value_error("use on or left_on and right_on");
      JoinType type;
      if (how == "inner") type = JoinType::Inner;
      else if (how == "left") type = JoinType::Left;
      else if (how == "right") type = JoinType::Right;
      else if (how == "full") type = JoinType::Full;
      else if (how == "semi") type = JoinType::LeftSemi;
      else if (how == "anti") type = JoinType::LeftAnti;
      else if (how == "right_semi") type = JoinType::RightSemi;
      else if (how == "right_anti") type = JoinType::RightAnti;
      else if (how == "cross") type = JoinType::Cross;
      else throw nb::value_error("unknown join type");
      return std::make_unique<PyQuery>(on.is_none()
          ? self.value->Join(*other.value, ColumnNames(left_on), ColumnNames(right_on), type, std::move(filter), std::move(suffix))
          : self.value->JoinUsing(*other.value, ColumnNames(on), type, std::move(filter), std::move(suffix)), self.session);
    }, "other"_a, "on"_a = nb::none(), nb::kw_only(), "left_on"_a = nb::none(),
       "right_on"_a = nb::none(), "how"_a = "inner", "filter"_a = nb::none(), "suffix"_a = "_right",
       "Pair the rows with equal keys. The keys in on have one name in both queries, and the result has each of them once,\n"
       "always with its value. left_on and right_on keep the keys of both sides.")
    .def("asof_join", [](const PyQuery& self, const PyQuery& other, nb::object on, nb::object by, nb::object left_on,
                         nb::object right_on, nb::object left_by, nb::object right_by, std::string direction,
                         nb::object within, bool strict, std::string suffix) {
      auto [left_time, right_time, left_keys, right_keys] = SeriesNames(on, by, left_on, right_on, left_by, right_by);
      if (direction != "backward" && direction != "forward")
        throw nb::value_error("direction must be 'backward' or 'forward'");
      AsofOptions options{direction == "forward", strict, FrameEdge(within), std::move(suffix)};
      return std::make_unique<PyQuery>(by.is_none()
          ? self.value->AsofJoin(*other.value, std::move(left_keys), std::move(right_keys), std::move(left_time), std::move(right_time), std::move(options))
          : self.value->AsofJoinUsing(*other.value, std::move(left_keys), left_time, right_time, std::move(options)), self.session);
    }, "other"_a, "on"_a = nb::none(), nb::kw_only(), "by"_a = nb::none(), "left_on"_a = nb::none(),
       "right_on"_a = nb::none(), "left_by"_a = nb::none(), "right_by"_a = nb::none(), "direction"_a = "backward",
       "within"_a = nb::none(), "strict"_a = false, "suffix"_a = "_right",
       "Add to each row the columns of the last row of the other query at or before its time, among those with\n"
       "equal keys, or nulls. Neither input needs an order. All rows stay, in their order. within limits the\n"
       "distance in time, strict leaves out equal times, and direction='forward' takes the next row instead.\n"
       "The result has the keys in by once, and both times.")
    .def("window_join", [](const PyQuery& self, const PyQuery& other, nb::args aggregates, nb::object start, nb::object end,
                           nb::object on, nb::object by, std::string closed, nb::object left_on, nb::object right_on,
                           nb::object left_by, nb::object right_by, nb::object valid_at_start) {
      if (closed != "both" && closed != "left" && closed != "right" && closed != "none")
        throw nb::value_error("closed must be 'both', 'left', 'right' or 'none'");
      const bool needs_left = !nb::isinstance<Expr>(start) && !nb::isinstance<Expr>(end);
      auto [left_time, right_time, left_keys, right_keys] = SeriesNames(on, by, left_on, right_on, left_by, right_by, needs_left);
      auto functions = Functions(aggregates, "window_join() takes each aggregate as an argument of its own, not as a list or a name");
      TimeRange range{RangeEnd(start), RangeEnd(end), closed == "both" || closed == "left", closed == "both" || closed == "right"};
      if (nb::isinstance<nb::bool_>(valid_at_start)) range.valid_at_start = nb::cast<bool>(valid_at_start);
      else range.valid_at_start = true, range.valid_for = FrameEdge(valid_at_start);
      return std::make_unique<PyQuery>(self.value->WindowJoin(*other.value, std::move(left_keys), std::move(right_keys),
          std::move(left_time), std::move(right_time), std::move(functions), std::move(range)), self.session);
    }, "other"_a, "aggregates"_a, nb::kw_only(), "start"_a.none(), "end"_a.none(), "on"_a = nb::none(), "by"_a = nb::none(),
       "closed"_a = "both", "left_on"_a = nb::none(), "right_on"_a = nb::none(), "left_by"_a = nb::none(),
       "right_by"_a = nb::none(), "valid_at_start"_a = false,
       "Add to each row named aggregates over the rows of the other query with equal keys whose time lies between\n"
       "start and end, counted from the row's own time. None leaves a side open. closed says which end points count.\n"
       "Each of the two can also be a time of the row itself, such as col('opened'). If both are, left_on is not needed.\n"
       "valid_at_start=True also takes the last row before the start, which was still valid then, unless one lies\n"
       "exactly at the start. Instead of True it can be a length of time: how old that row may be at the start.\n"
       "Neither input needs an order. All rows stay, in their order.")
    .def("fill_gaps", [](const PyQuery& self, std::string on, nb::object by, nb::object every, nb::object carry,
                         nb::object zero, nb::object within) {
      GapOptions options{ColumnNames(carry), ColumnNames(zero), FrameEdge(within)};
      return std::make_unique<PyQuery>(self.value->FillGaps(std::move(on), ColumnNames(by), FrameEdge(every),
          std::move(options)), self.session);
    }, "on"_a, "by"_a = nb::none(), nb::kw_only(), "every"_a, "carry"_a = nb::none(), "zero"_a = nb::none(),
       "within"_a = nb::none(),
       "Add the rows that are missing in time series: between two times of a series, one for each step of every.\n"
       "In an added row the columns in carry take the last value of the series that is not null, those in zero\n"
       "are 0 and all others are null. within limits how long a value is carried. All rows stay as they are.")
    .def("limit", &Limit, "rows"_a, "offset"_a = 0,
         "Skip offset rows and keep at most rows in input order. Zero rows preserves the schema without pulling input.")
    .def("limit", &Limit, nb::kw_only(), "n"_a, "offset"_a = 0)
    .def("head", [](const PyQuery& self, nb::handle n) { return Limit(self, n, nb::int_(0)); }, "n"_a = 5,
         "Keep the first rows, the same as limit(n).")
    .def("window", [](const PyQuery& self, nb::args expressions, nb::object partition_by, nb::object order_by,
                      const WindowFrame* frame) {
      auto functions = Functions(expressions, "window() takes each window function as an argument of its own, not as a list or a name");
      return std::make_unique<PyQuery>(self.value->Window(ColumnNames(partition_by),
          SortKeys(order_by), std::move(functions), frame ? *frame : WindowFrame{}), self.session);
    }, "expressions"_a, nb::kw_only(), "partition_by"_a = nb::none(), "order_by"_a = nb::none(),
       "frame"_a = nb::none(),
       "Append named window functions over a partition, optional ordering and frame.")
    .def("sort", [](const PyQuery& self, nb::args names, nb::object descending, std::optional<bool> nulls_first) {
      std::vector<SortKey> keys;
      bool own_order = false;
      for (nb::handle name : names) {
        if (nb::isinstance<SortKey>(name)) {
          keys.push_back(nb::cast<SortKey>(name));
          own_order = true;
        } else if (PyUnicode_Check(name.ptr())) {
          keys.push_back({Text(name), false, nulls_first.value_or(false)});
        } else throw nb::type_error("sort keys must be column names or SortKey objects");
      }
      if (own_order) {
        if (nulls_first || !descending.is_none())  // Also a False, which could contradict a key.
          throw nb::value_error("sort() takes descending and nulls_first either for all keys or in each SortKey, not both");
        return std::make_unique<PyQuery>(self.value->Sort(std::move(keys)), self.session);
      }
      if (descending.is_none()) {
        // All of them ascend.
      } else if (PyBool_Check(descending.ptr())) {
        for (auto& key : keys) key.descending = descending.ptr() == Py_True;
      } else {
        nb::object directions = nb::steal(PySequence_Fast(descending.ptr(), "descending must be a bool or a sequence of bools"));
        if (!directions.is_valid()) throw nb::python_error();
        if (static_cast<std::size_t>(PySequence_Fast_GET_SIZE(directions.ptr())) != keys.size())
          throw nb::value_error("descending must have one bool per sort key");
        for (std::size_t i = 0; i < keys.size(); ++i) {
          auto* direction = PySequence_Fast_GET_ITEM(directions.ptr(), i);
          if (!PyBool_Check(direction)) throw nb::type_error("descending must contain only bools");
          keys[i].descending = direction == Py_True;
        }
      }
      return std::make_unique<PyQuery>(self.value->Sort(std::move(keys)), self.session);
    }, "by"_a, nb::kw_only(), "descending"_a = nb::none(), "nulls_first"_a = nb::none(),
       "Stable sort by column names, ascending and with nulls last unless the options say otherwise. A sequence of directions\n"
       "must match the keys. A SortKey has its own options, and then there can be none for all keys.\nConsumes all input before output. A sort that does not fit the query budget needs a spill directory.")
    .def("explain", [](const PyQuery& self) { return self.value->Explain(); },
         "Describe the bound plan without pulling source batches.")
    .def("sink_parquet", [](const PyQuery& self, nb::handle path,
                            const std::string& compression, nb::handle compression_level,
                            nb::typed<nb::handle, int> row_group_rows,
                            nb::typed<nb::handle, int> page_rows, bool overwrite,
                            nb::handle bloom_filter_columns, nb::handle bloom_filter_false_positive_ratio,
                            nb::handle bloom_filter_max_bytes,
                            nb::handle memory, nb::handle contexts, bool profile) -> std::optional<QueryProfile> {
#ifdef QUIXOTE_WITH_PARQUET
      const auto native_path = FilePath(path);
      CheckSignals(); const auto execution = Options(memory, contexts, profile);
      ParquetWriteOptions options{.row_group_rows = WriterRows(row_group_rows),
                                 .page_rows = WriterRows(page_rows), .overwrite = overwrite};
      if (compression == "uncompressed") options.compression = ParquetCompression::Uncompressed;
      else if (compression == "snappy") options.compression = ParquetCompression::Snappy;
      else if (compression == "gzip") options.compression = ParquetCompression::Gzip;
      else if (compression == "lz4") options.compression = ParquetCompression::Lz4Raw;
      else if (compression != "zstd") throw nb::value_error("compression must be zstd, snappy, lz4, gzip or uncompressed");
      if (!compression_level.is_none()) {
        if (!PyLong_Check(compression_level.ptr()) || PyBool_Check(compression_level.ptr()))
          throw nb::type_error("compression_level must be an integer or None");
        int overflow = 0;
        const auto level = PyLong_AsLongAndOverflow(compression_level.ptr(), &overflow);
        // The writer rejects zero with the levels that it takes.
        options.compression_level = overflow || !std::in_range<int>(level) ? 0 : static_cast<int>(level);
      }
      options.bloom_filter_columns = ColumnNames(bloom_filter_columns);
      if (!bloom_filter_false_positive_ratio.is_none()) {
        if (PyBool_Check(bloom_filter_false_positive_ratio.ptr()) ||
            (!PyFloat_Check(bloom_filter_false_positive_ratio.ptr()) && !PyLong_Check(bloom_filter_false_positive_ratio.ptr())))
          throw nb::type_error("bloom_filter_false_positive_ratio must be a float or None");
        const double ratio = PyFloat_AsDouble(bloom_filter_false_positive_ratio.ptr());
        if (PyErr_Occurred()) throw nb::python_error();
        options.bloom_filter_false_positive_ratio = ratio;
      }
      if (!bloom_filter_max_bytes.is_none()) {
        const uint64_t bytes = Bytes(bloom_filter_max_bytes, "bloom_filter_max_bytes", /*allow_zero=*/true);
        if (bytes < 32u || bytes > (8u << 20))
          throw nb::value_error("bloom_filter_max_bytes must be between 32 and 8388608");
        options.bloom_filter_max_bytes = static_cast<uint32_t>(bytes);
      }
      return Run([&] {
        using namespace detail::parquet_write;
        return StartWrite(*self.value, OpenWriteFile(native_path, overwrite), options, execution);
      });
#else
      throw EngineError(ErrorCode::NotImplemented, "Quixote was built without Parquet support");
#endif
    }, "path"_a, nb::kw_only(), "compression"_a = "zstd", "compression_level"_a = nb::none(), "row_group_rows"_a = 131072,
       "page_rows"_a = 8192, "overwrite"_a = false, "bloom_filter_columns"_a = nb::none(),
       "bloom_filter_false_positive_ratio"_a = nb::none(), "bloom_filter_max_bytes"_a = nb::none(),
       "memory_limit"_a = nb::none(), "max_contexts"_a = nb::none(), "profile"_a = false,
       "Execute a bounded local Parquet write. compression is zstd, snappy, lz4, gzip or uncompressed.\ncompression_level is for zstd only, from 1 (the default) to 22.\nbloom_filter_columns selects integer, text or binary columns for split-block Bloom filters.\nPaths accept str/PathLike[str]; overwrite is explicit. Waits for footer/close\nand removes a newly created partial output on failure.")
    .def("sink_vortex", [](const PyQuery& self, nb::handle path, bool overwrite, nb::handle memory,
                           nb::handle contexts, bool profile) -> std::optional<QueryProfile> {
#ifdef QUIXOTE_WITH_VORTEX
      const auto native_path = FilePath(path);
      CheckSignals(); const auto execution = Options(memory, contexts, profile);
      return Run([&] {
        return detail::vortex::StartWrite(*self.value, native_path, {.overwrite = overwrite}, execution);
      });
#else
      (void)self; (void)path; (void)overwrite; (void)memory; (void)contexts; (void)profile;
      NoVortex();
#endif
    }, "path"_a, nb::kw_only(), "overwrite"_a = false, "memory_limit"_a = nb::none(),
       "max_contexts"_a = nb::none(), "profile"_a = false,
       "Execute a local Vortex write. Paths accept str/PathLike[str]; overwrite is explicit.\n"
       "The file appears only after a complete write; failure leaves no output.")
    .def("collect", [](const PyQuery& self, nb::handle memory, nb::handle contexts, bool profile) {
      CheckSignals(); const auto options = Options(memory, contexts, profile);
      return Run([&] { return detail::QueryAccess::StartCollect(*self.value, options); });
    }, nb::kw_only(), "memory_limit"_a = nb::none(), "max_contexts"_a = nb::none(), "profile"_a = false,
       "Execute and retain a Result. Complete output must fit the query working budget.\nmemory_limit overrides the session default; max_contexts is a positive CPU-context cap.\nUse stream() when the output would not fit. Python waits are interruptible.")
    .def("to_arrow", [](const PyQuery& self, nb::handle memory, nb::handle contexts, bool profile) {
      auto pyarrow = ImportOptional("pyarrow", "to_arrow");
      CheckSignals(); const auto options = Options(memory, contexts, profile);
      auto table = Run([&] { return detail::QueryAccess::StartCollect(*self.value, options); });
      return pyarrow.attr("table")(nb::cast(std::move(table)));
    }, nb::kw_only(), "memory_limit"_a = nb::none(), "max_contexts"_a = nb::none(), "profile"_a = false,
       "Execute and return a PyArrow Table (zero-copy via Arrow C Stream). Requires pyarrow.\n"
       "Uses the same working budget and Ctrl-C handling as collect(). Retained buffers count\n"
       "toward runtime held_bytes until released.")
    .def("to_polars", [](const PyQuery& self, nb::handle memory, nb::handle contexts, bool profile) {
      auto polars = ImportOptional("polars", "to_polars");
      CheckSignals(); const auto options = Options(memory, contexts, profile);
      auto table = Run([&] { return detail::QueryAccess::StartCollect(*self.value, options); });
      return polars.attr("DataFrame")(nb::cast(std::move(table)));
    }, nb::kw_only(), "memory_limit"_a = nb::none(), "max_contexts"_a = nb::none(), "profile"_a = false,
       "Execute and return a Polars DataFrame through the Arrow C Stream interface. Requires polars.\n"
       "Uses the same working budget and Ctrl-C handling as collect(). Polars copies types that it\n"
       "stores in another way. Buffers that it shares count toward runtime held_bytes until released.")
    .def("__repr__", [](const PyQuery& self) {
      return "Query(schema=" + FormatSchemaSummary(self.value->schema()) + ")";
    })
    .def("stream", [](const PyQuery& self, nb::handle memory, nb::handle contexts, bool profile) {
      CheckSignals(); const auto options = Options(memory, contexts, profile);
      Starting starting;
      WithoutGil unlock;
      return std::make_unique<PyStream>(self.value->Stream(options), self.session);
    }, nb::kw_only(), "memory_limit"_a = nb::none(), "max_contexts"_a = nb::none(), "profile"_a = false,
       "Start bounded batch production. Iterate the single cursor or export it through Arrow.\nRetaining delivered batches does not block later pulls. Close or use a with block.\nmemory_limit and max_contexts have the same meaning as in collect().");
  auto query_type = module.attr("Query");
  query_type.attr("write_parquet") = query_type.attr("sink_parquet");
  query_type.attr("write_vortex") = query_type.attr("sink_vortex");
  // Without this, Python would take __getitem__ for a sequence without an end.
  module.attr("Expr").attr("__iter__") = nb::none();
  nb::class_<PyGroupedQuery>(module, "GroupedQuery", "Grouped query builder; agg binds its reductions and returns a Query.")
    .def("agg", [](const PyGroupedQuery& self, nb::args expressions, nb::kwargs named) {
      return std::make_unique<PyQuery>(self.query.value->GroupBy(self.keys, Outputs(expressions, named, Expression)), self.query.session);
    }, "Aggregate sum/count/count_rows expressions. No arguments returns distinct keys.\n"
       "Name a result with a keyword, as in agg(total=col(\"fare\").sum()), or with alias().\n"
       "An expression can hold several aggregates, constants and the names of the keys.\n"
       "Without keys, all rows are one group, also when there are none.");
  nb::class_<QueryProfile>(module, "QueryProfile")
    .def("summary", &QueryProfile::Summary)
    .def("to_dict", [](const QueryProfile& p) {
      auto out = ProfileMetrics(p);
      out["trace_id"] = p.trace_id;
      out["operators"] = ProfileOperators(p);
      out["spans"] = ProfileSpans(p);
      return out;
    })
    .def("to_json", &QueryProfile::ToJson)
    .def("to_otel_json", &QueryProfile::ToOtelJson)
    .def("to_chrome_trace_json", &QueryProfile::ToChromeTraceJson)
    .def_prop_ro("total_wall_ms", [](const QueryProfile& p) { return p.total_wall_ns / 1e6; })
    .def_prop_ro("total_cpu_ms", [](const QueryProfile& p) { return p.total_cpu_ns / 1e6; })
    .def_prop_ro("operators", ProfileOperators)
    .def_prop_ro("spans", ProfileSpans)
    .def_ro("peak_working_bytes", &QueryProfile::peak_working_bytes)
    .def_ro("peak_spilled_bytes", &QueryProfile::peak_spilled_bytes)
    .def_ro("total_spilled_bytes", &QueryProfile::total_spilled_bytes)
    .def_ro("memory_limit", &QueryProfile::memory_limit, "How much memory the query could use in the end. If nobody has set its limit,\nthat can be more than session.query_memory_limit.")
    .def_ro("cpu_threads", &QueryProfile::cpu_threads)
    .def_ro("query_threads", &QueryProfile::query_threads)
    .def_ro("estimated_cpu_ns", &QueryProfile::estimated_cpu_ns)
    .def_ro("io_threads", &QueryProfile::io_threads)
    .def_ro("spans_dropped", &QueryProfile::spans_dropped);
  nb::class_<Table>(module, "Result", "Immutable retained table. Batch iterators and Arrow stream exports are independent and repeatable.\nThe result and its batches remain usable after session/runtime close.")
    .def_prop_ro("profile", &Table::profile)
    .def_prop_ro("num_rows", &Table::num_rows)
    .def_prop_ro("schema", [](const Table& self) { return self.schema(); })
    .def("iter_batches", [](const Table& self) {
      const auto batches = self.batches();
      return nb::make_iterator<nb::rv_policy::copy>(nb::type<Table>(), "_BatchIterator",
                                                   batches.begin(), batches.end());
    }, nb::keep_alive<0, 1>(), "Iterate immutable batches from the beginning. The iterator retains this result;\neach returned batch owns its storage independently.")
    .def("to_arrow", [](nb::handle self) {
      return ImportOptional("pyarrow", "to_arrow").attr("table")(self);
    }, "Return a PyArrow Table (zero-copy via Arrow C Stream). Requires pyarrow.\nRetained buffers count toward runtime held_bytes until released.")
    .def("to_polars", [](nb::handle self) {
      return ImportOptional("polars", "to_polars").attr("DataFrame")(self);
    }, "Return a Polars DataFrame through the Arrow C Stream interface. Requires polars.\nPolars copies types that it stores in another way. Buffers that it shares count toward runtime\nheld_bytes until released.")
    .def("rows", &Rows,
         "Return all rows as a list of tuples of Python values. Needs no other package.\n"
         "The values are those of PyArrow's to_pylist(), but always of Python itself: a datetime, for example.\n"
         "One that Python cannot hold, such as a time with nanoseconds, is an error. For many rows use to_arrow().")
    .def("__repr__", [](const Table& self) {
      try {
        return command::Preview(self);
      } catch (const std::exception&) {  // Arrow cannot take every name, such as one with a zero byte. To look at a result must not fail.
        return "Result(num_rows=" + std::to_string(self.num_rows()) + ", schema=" + command::Visible(FormatSchemaSummary(self.schema())) + ")";
      }
    })
    .def("__arrow_c_stream__", ExportResult, "requested_schema"_a = nb::none());
  nb::class_<Batch>(module, "Batch", "Immutable batch with schema, row count and Arrow C Data export. Retains its own storage.")
    .def_prop_ro("num_rows", &Batch::num_rows)
    .def_prop_ro("schema", [](const Batch& self) { return self.schema(); })
    .def("to_arrow", [](nb::handle self) {
      return ImportOptional("pyarrow", "to_arrow").attr("record_batch")(self);
    }, "Return a PyArrow RecordBatch (zero-copy via Arrow C Data). Requires pyarrow.\nRetained buffers count toward runtime held_bytes until released.")
    .def("__repr__", [](const Batch& self) {
      return "Batch(num_rows=" + std::to_string(self.num_rows()) +
             ", schema=" + FormatSchemaSummary(self.schema()) + ")";
    })
    .def("__arrow_c_array__", ExportBatch, "requested_schema"_a = nb::none());
  nb::class_<StreamRows>(module, "_RowIterator")
    .def("__iter__", [](nb::handle self) { return nb::borrow(self); })
    .def("__next__", &StreamRows::Next);
  nb::class_<PyStream>(module, "Stream", "Single-consumer batch cursor. Close or use a with block to cancel/drain unfinished work.\nArrow stream export transfers the cursor; retained batches remain valid.")
    .def_prop_ro("profile", [](PyStream& self) -> std::optional<QueryProfile> {
      if (self.completion) if (auto p = self.completion->Get()) return *p;
      return {};
    })
    .def_prop_ro("schema", [](PyStream& self) -> Schema {
      Busy busy(self);
      return self.value->schema();
    })
    .def("__iter__", [](PyStream& self) -> PyStream& { return self; }, nb::rv_policy::reference_internal)
    .def("__next__", [](PyStream& self) {
      Busy busy(self);
      auto batch = Wait(*self.value, [&] { return self.value->Next(); });
      if (!batch) throw nb::stop_iteration();
      return *batch;
    })
    .def("rows", [](nb::object self) { return std::make_unique<StreamRows>(std::move(self)); },
         "Iterate the rows as tuples of Python values, like Result.rows(). Pulls one batch after the other and\n"
         "keeps only the one that it is at. An error closes the stream, and so does Ctrl-C.")
    .def("close", Close)
    .def("__enter__", [](PyStream& self) -> PyStream& { return self; }, nb::rv_policy::reference_internal)
    .def("__exit__", [](PyStream& self, nb::handle, nb::handle, nb::handle) { Close(self); }, nb::arg().none(), nb::arg().none(), nb::arg().none())
    .def("__arrow_c_stream__", ExportCursor, "requested_schema"_a = nb::none());
}
}  // namespace quixote::python
#if defined(QUIXOTE_OPTIONAL_PYTHON)
#define PyInit__native quixote_start_module  // What nanobind defines. Python calls the one at the end of this file.
#endif
NB_MODULE(_native, module) {
  module.doc() = "Quixote native bindings.";
  module.attr("__version__") = QUIXOTE_VERSION;
  // A generator at module level refers to the module's variables. A query over it, or a batch from
  // it, keeps it alive inside C++, where Python's garbage collector cannot see it, so Python does not
  // release them at the end. That is normal, but nanobind would report it as our mistake.
  nanobind::set_leak_warnings(std::getenv("QUIXOTE_TEST_LEAK_WARNINGS") != nullptr);
  quixote::python::Bind(module);
}

#if defined(QUIXOTE_OPTIONAL_PYTHON)
#undef PyInit__native
#if !defined(_WIN32)  // Windows has these in python_names.cc.
namespace quixote::python {
const char* MissingPythonName() noexcept { return PyModuleDef_Init ? nullptr : ""; }
void* FindInPython(const char* name) noexcept { return dlsym(RTLD_DEFAULT, name); }
}  // namespace quixote::python
#endif
// A program can load this file as the ADBC driver before it has Python. Its references to Python are filled only then, so they
// stay empty when Python comes later. The module cannot work in such a process, and none of these references can be used to say so.
extern "C" NB_EXPORT PyObject* PyInit__native() {
  const auto missing = quixote::python::MissingPythonName();
  if (!missing) return quixote_start_module();
  const auto set_error = reinterpret_cast<void (*)(PyObject*, const char*)>(quixote::python::FindInPython("PyErr_SetString"));
  const auto type = static_cast<PyObject**>(quixote::python::FindInPython("PyExc_ImportError"));
  // Without these two, Python says itself that the module has not started.
  if (set_error && type) set_error(*type, *missing ? (std::string("Quixote cannot start: this Python has no ") + missing).c_str()
    : "Quixote cannot start: this program loaded the same file as an ADBC driver before it started Python. Start Python first");
  return nullptr;
}
#endif
