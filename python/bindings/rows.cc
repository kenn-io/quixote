// SPDX-License-Identifier: MIT
#include "bindings.h"
#include <datetime.h>
#include <cstring>
#include <string>
#include "batch.h"
#include "cast_text.h"
#include "quixote/error.h"
#include "temporal.h"
#include "utf8.h"

namespace quixote::python {
namespace {
using detail::Column;

nb::object Made(PyObject* value) {
  if (!value) throw nb::python_error();
  return nb::steal(value);
}
template <class T> T Load(const Column& column, uint64_t row) {
  T value;
  std::memcpy(&value, column.values.data() + (column.offset + row) * sizeof(T), sizeof(T));
  return value;
}
bool Bit(const detail::Buffer& bits, uint64_t at) { return (uint8_t(bits.data()[at / 8]) >> (at % 8)) & 1; }

constexpr int64_t kFirstDay = detail::DaysFromCivil(1, 1, 1), kLastDay = detail::DaysFromCivil(9999, 12, 31);
constexpr int64_t kMostDays = 999'999'999;  // Of a timedelta.

// A count of `unit` in whole days, and the microseconds of the last one. `exact` is false if nanoseconds are left.
struct DayAndTime {
  DayAndTime(int64_t ticks, TimeUnit unit) {
    const auto second = detail::TicksPerSecond(unit);
    days = detail::FloorQuotient(ticks, 86400 * second);
    auto rest = ticks % (86400 * second);
    if (rest < 0) rest += 86400 * second;
    seconds = static_cast<int>(rest / second);
    const auto part = rest % second;
    exact = unit != TimeUnit::Nano || part % 1000 == 0;
    micros = static_cast<int>(unit == TimeUnit::Nano ? part / 1000 : part * (1'000'000 / second));
  }
  int64_t days;
  int seconds, micros;
  bool exact;
};

// Now and then in a long result or list: lets other threads run, and hears of Ctrl+C.
void TakeTurns(uint64_t& made) {
  if (++made % 4096) return;
  { WithoutGil turn; }
  if (PyErr_CheckSignals() != 0) throw nb::python_error();
}

// The minutes east of UTC that a zone such as +05:30 says.
std::optional<int> OffsetOf(std::string_view zone) {
  const auto digit = [&](std::size_t i) { return zone[i] >= '0' && zone[i] <= '9'; };
  if (zone.size() != 6 || (zone[0] != '+' && zone[0] != '-') || zone[3] != ':' || !digit(1) || !digit(2) || !digit(4) || !digit(5)) return {};
  const int hours = (zone[1] - '0') * 10 + zone[2] - '0', minutes = (zone[4] - '0') * 10 + zone[5] - '0';
  if (hours > 23 || minutes > 59) return {};
  return (zone[0] == '-' ? -1 : 1) * (hours * 60 + minutes);
}
}  // namespace

// Makes the values of one column, or of the items or fields inside of it. Modules of Python are loaded only for types that need
// them, because that is a good part of the time of a small program.
class RowReader::Values {
 public:
  Values(const Field& field, std::string column) : type_(field.type), column_(std::move(column)) {
    if (type_.has_unit() || type_.is_date()) {
      if (!PyDateTimeAPI) PyDateTime_IMPORT;
      if (!PyDateTimeAPI) throw nb::python_error();
    } else if (type_.id() == TypeId::Decimal128) {
      decimal_ = nb::module_::import_("decimal").attr("Decimal");
    }
    fields_.reserve(type_.fields().size());
    for (const auto& inner : type_.fields()) {
      fields_.emplace_back(inner, column_);
      if (type_.id() == TypeId::kStruct) names_.push_back(Made(PyUnicode_FromStringAndSize(inner.name.data(), std::ssize(inner.name))));
    }
  }

  nb::object At(const Column& column, uint64_t row, uint64_t& made) const {
    TakeTurns(made);
    if (column.validity.size() && !Bit(column.validity, column.offset + row)) return nb::none();
    switch (type_.id()) {
      case TypeId::Boolean: return nb::bool_(Bit(column.values, column.offset + row));
      case TypeId::Int8: return Made(PyLong_FromLong(Load<int8_t>(column, row)));
      case TypeId::Int16: return Made(PyLong_FromLong(Load<int16_t>(column, row)));
      case TypeId::Int32: return Made(PyLong_FromLong(Load<int32_t>(column, row)));
      case TypeId::Int64: return Made(PyLong_FromLongLong(Load<int64_t>(column, row)));
      case TypeId::UInt8: return Made(PyLong_FromLong(Load<uint8_t>(column, row)));
      case TypeId::UInt16: return Made(PyLong_FromLong(Load<uint16_t>(column, row)));
      case TypeId::UInt32: return Made(PyLong_FromUnsignedLong(Load<uint32_t>(column, row)));
      case TypeId::UInt64: return Made(PyLong_FromUnsignedLongLong(Load<uint64_t>(column, row)));
      case TypeId::Float32: return Made(PyFloat_FromDouble(Load<float>(column, row)));
      case TypeId::Float64: return Made(PyFloat_FromDouble(Load<double>(column, row)));
      case TypeId::Utf8: case TypeId::kLargeUtf8: {
        const auto text = *detail::StringAt(column, row);
        return Made(PyUnicode_FromStringAndSize(text.data(), std::ssize(text)));
      }
      case TypeId::Binary: case TypeId::kLargeBinary: {
        const auto bytes = *detail::StringAt(column, row);
        return Made(PyBytes_FromStringAndSize(bytes.data(), std::ssize(bytes)));
      }
      case TypeId::Decimal128: {
        char text[48];
        const auto size = detail::FormatDecimal(Load<__int128>(column, row), type_.scale(), text);
        return Made(PyObject_CallOneArg(decimal_.ptr(), Made(PyUnicode_FromStringAndSize(text, static_cast<Py_ssize_t>(size))).ptr()));
      }
      case TypeId::Date32: return Date(Load<int32_t>(column, row), Load<int32_t>(column, row));
      case TypeId::kDate64: return Date(Load<int64_t>(column, row), detail::FloorQuotient(Load<int64_t>(column, row), 86'400'000));
      case TypeId::kTime32: return Time(Load<int32_t>(column, row));
      case TypeId::kTime64: return Time(Load<int64_t>(column, row));
      case TypeId::Timestamp: return Timestamp(Load<int64_t>(column, row));
      case TypeId::kDuration: return Duration(Load<int64_t>(column, row));
      case TypeId::kStruct: return Struct(column, column.offset + row, made);
      case TypeId::kList: case TypeId::kLargeList: case TypeId::kMap: return List(column, column.offset + row, made);
    }
    throw EngineError(ErrorCode::Internal, "no Python value for " + type_.ToString());
  }

 private:
  // Only once there is a time in it. Python does not know every zone on every machine, and a null needs none.
  void FindZone() const {
    const auto zone = type_.timezone();
    if (zone == "UTC") {
      zone_ = nb::borrow(PyDateTime_TimeZone_UTC);
    } else if (const auto minutes = OffsetOf(zone)) {
      zone_ = Made(PyTimeZone_FromOffset(Made(PyDelta_FromDSU(0, *minutes * 60, 0)).ptr()));
    } else {
      try {
        zone_ = nb::module_::import_("zoneinfo").attr("ZoneInfo")(nb::str(zone.data(), zone.size()));
      } catch (nb::python_error& error) {
        if (!error.matches(PyExc_Exception)) throw;  // Ctrl+C
        nb::raise_from(error, PyExc_ValueError,
            "column '%s' has times in the zone '%s', which Python does not know. If it knows no zones at all, install the package tzdata. "
            "You can also cast the column to a timestamp without a zone, or use to_arrow()", column_.c_str(), std::string(zone).c_str());
      }
    }
  }
  // No value of Python is this one.
  [[noreturn]] void Refuse(int64_t value, const char* why) const {
    char text[96];
    const std::string shown(text, detail::FormatTemporal(value, type_, text));
    throw EngineError(ErrorCode::Invalid, "column '" + column_ + "' has the value " + shown + ", but " + why);
  }
  [[noreturn]] void RefuseNanoseconds(int64_t value) const {
    Refuse(value, "Python's datetime has no nanoseconds: cast the column to microseconds, or use to_arrow()");
  }
  [[noreturn]] void RefuseYear(int64_t value) const {
    Refuse(value, "Python's datetime has only the years 1 to 9999: cast the column to text, or use to_arrow()");
  }
  nb::object Date(int64_t value, int64_t days) const {
    if (days < kFirstDay || days > kLastDay) RefuseYear(value);
    const auto [year, month, day] = detail::GregorianDate(days);
    return Made(PyDate_FromDate(static_cast<int>(year), static_cast<int>(month), static_cast<int>(day)));
  }
  nb::object Time(int64_t value) const {
    const DayAndTime at(value, type_.unit());
    if (at.days) Refuse(value, "the time of a day is from 00:00 to 23:59:59.999999 in Python: use to_arrow()");
    if (!at.exact) RefuseNanoseconds(value);
    return Made(PyTime_FromTime(at.seconds / 3600, at.seconds / 60 % 60, at.seconds % 60, at.micros));
  }
  nb::object Timestamp(int64_t value) const {
    const DayAndTime at(value, type_.unit());
    if (at.days < kFirstDay || at.days > kLastDay) RefuseYear(value);
    if (!at.exact) RefuseNanoseconds(value);
    if (!zone_.is_valid() && !type_.timezone().empty()) FindZone();
    const auto [year, month, day] = detail::GregorianDate(at.days);
    auto* zone = zone_.is_valid() ? zone_.ptr() : Py_None;
    auto time = Made(PyDateTimeAPI->DateTime_FromDateAndTime(static_cast<int>(year), static_cast<int>(month), static_cast<int>(day),
        at.seconds / 3600, at.seconds / 60 % 60, at.seconds % 60, at.micros, zone, PyDateTimeAPI->DateTimeType));
    if (zone == Py_None || zone == PyDateTime_TimeZone_UTC) return time;
    try {
      return zone_.attr("fromutc")(time);
    } catch (nb::python_error& error) {
      if (!error.matches(PyExc_OverflowError)) throw;
    }
    RefuseYear(value);
  }
  nb::object Duration(int64_t value) const {
    const DayAndTime length(value, type_.unit());
    if (length.days < -kMostDays || length.days > kMostDays) Refuse(value, "Python's timedelta has at most 999,999,999 days: use to_arrow()");
    if (!length.exact) Refuse(value, "Python's timedelta has no nanoseconds: cast the column to microseconds, or use to_arrow()");
    return Made(PyDelta_FromDSU(static_cast<int>(length.days), length.seconds, length.micros));
  }
  nb::object Struct(const Column& column, uint64_t row, uint64_t& made) const {
    auto values = Made(PyDict_New());
    for (std::size_t i = 0; i < fields_.size(); ++i)
      if (PyDict_SetItem(values.ptr(), names_[i].ptr(), fields_[i].At(column.children->columns[i], row, made).ptr()) < 0)
        throw nb::python_error();
    return values;
  }
  // A map is a list of pairs, as in PyArrow: its keys can be values that a dict does not take.
  nb::object List(const Column& column, uint64_t row, uint64_t& made) const {
    const auto begin = detail::StringOffset(column, row), end = detail::StringOffset(column, row + 1);
    const auto& items = column.children->columns.front();
    auto values = Made(PyList_New(end - begin));
    for (auto i = begin; i < end; ++i) {
      nb::object value;
      if (type_.id() == TypeId::kMap) {
        const auto& entry = fields_.front().fields_;
        const auto& parts = items.children->columns;
        value = Made(PyTuple_New(2));
        for (Py_ssize_t part = 0; part < 2; ++part)
          PyTuple_SET_ITEM(value.ptr(), part, entry[part].At(parts[part], items.offset + i, made).release().ptr());
      } else {
        value = fields_.front().At(items, i, made);
      }
      PyList_SET_ITEM(values.ptr(), i - begin, value.release().ptr());
    }
    return values;
  }

  const Type type_;
  const std::string column_;  // For errors.
  std::vector<Values> fields_;
  std::vector<nb::object> names_;  // Of the fields of a struct.
  nb::object decimal_;
  mutable nb::object zone_;
};

RowReader::RowReader(const Schema& schema) {
  columns_.reserve(schema.fields.size());
  for (const auto& field : schema.fields) {
    columns_.emplace_back(field, field.name);
    nested_ |= field.type.is_nested();
  }
}
RowReader::~RowReader() = default;

nb::object RowReader::Read(const Batch& batch, uint64_t row) {
  TakeTurns(made_);  // Also for rows without columns.
  const auto columns = detail::Columns(batch);
  auto values = Made(PyTuple_New(std::ssize(columns)));
  for (std::size_t i = 0; i < columns.size(); ++i)
    PyTuple_SET_ITEM(values.ptr(), static_cast<Py_ssize_t>(i), columns_[i].At(columns[i], row, made_).release().ptr());
  // The garbage collector does the same with a tuple once it finds nothing in it that could be a part of a cycle.
  if (!nested_ && !columns.empty()) PyObject_GC_UnTrack(values.ptr());
  return values;
}

nb::list Rows(const Table& table) {
  nb::list rows = nb::steal<nb::list>(Made(PyList_New(static_cast<Py_ssize_t>(table.num_rows()))).release());
  if (!table.num_rows()) return rows;
  // The garbage collector would go through the whole list again and again while it fills.
  PyObject_GC_UnTrack(rows.ptr());
  RowReader reader(table.schema());
  Py_ssize_t next = 0;
  for (const auto& batch : table.batches()) {
    detail::RequireCanonicalBatch(batch);
    for (uint64_t row = 0; row < batch.num_rows(); ++row) PyList_SET_ITEM(rows.ptr(), next++, reader.Read(batch, row).release().ptr());
  }
  PyObject_GC_Track(rows.ptr());
  return rows;
}
}  // namespace quixote::python
