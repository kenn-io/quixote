// SPDX-License-Identifier: MIT
#include "bindings.h"
#include "quixote/error.h"
#include <limits>
#include <nanobind/stl/optional.h>
#include <nanobind/stl/vector.h>
#include <nanobind/stl/string.h>

namespace quixote::python {
namespace {
using namespace nb::literals;

int DecimalParameter(nb::handle input) {
  if (!PyLong_Check(input.ptr()) || PyBool_Check(input.ptr()))
    throw nb::type_error("decimal precision and scale must be integers");
  const auto value = PyLong_AsLongLong(input.ptr());
  if (PyErr_Occurred()) throw nb::python_error();
  if (value < std::numeric_limits<int>::min() || value > std::numeric_limits<int>::max()) {
    PyErr_SetString(PyExc_OverflowError, "decimal parameter exceeds int");
    throw nb::python_error();
  }
  return static_cast<int>(value);
}

nb::tuple MetadataTuple(const Metadata& metadata) {
  auto result = nb::steal<nb::tuple>(PyTuple_New(metadata.size()));
  if (!result.is_valid()) throw nb::python_error();
  for (std::size_t i = 0; i < metadata.size(); ++i) {
    const auto& [key, value] = metadata[i];
    auto pair = nb::make_tuple(nb::bytes(key.data(), key.size()),
                               nb::bytes(value.data(), value.size()));
    PyTuple_SET_ITEM(result.ptr(), i, pair.release().ptr());
  }
  return result;
}

std::string FieldName(const Field& field) {
  const auto name = nb::cast<std::string>(nb::repr(nb::cast(field.name)));
  return "Field(" + name + ", " + field.type.ToString() + ", nullable=" +
         (field.nullable ? "True)" : "False)");
}
}  // namespace

TimeUnit ParseTimeUnit(const std::string& unit) {
  if (unit == "s") return TimeUnit::Second;
  if (unit == "ms") return TimeUnit::Milli;
  if (unit == "us") return TimeUnit::Micro;
  if (unit == "ns") return TimeUnit::Nano;
  throw nb::value_error("time unit must be 's', 'ms', 'us' or 'ns'");
}

void BindTypes(nb::module_& module) {
  nb::enum_<TypeId>(module, "TypeId", "Supported scalar type kinds; decimal parameters belong to Type.")
    .value("INT8", TypeId::Int8)
    .value("INT16", TypeId::Int16)
    .value("UINT8", TypeId::UInt8)
    .value("UINT16", TypeId::UInt16)
    .value("UINT32", TypeId::UInt32)
    .value("UINT64", TypeId::UInt64)
    .value("INT32", TypeId::Int32)
    .value("FLOAT32", TypeId::Float32)
    .value("FLOAT64", TypeId::Float64)
    .value("TIMESTAMP", TypeId::Timestamp)
    .value("MAP", TypeId::Map)
    .value("STRUCT", TypeId::Struct)
    .value("LIST", TypeId::List)
    .value("LARGE_LIST", TypeId::LargeList)
    .value("DATE64", TypeId::Date64)
    .value("LARGE_UTF8", TypeId::LargeUtf8)
    .value("LARGE_BINARY", TypeId::LargeBinary)
    .value("BINARY", TypeId::Binary)
    .value("UTF8", TypeId::Utf8)
    .value("INT64", TypeId::Int64)
    .value("BOOLEAN", TypeId::Boolean)
    .value("DATE32", TypeId::Date32)
    .value("DECIMAL128", TypeId::Decimal128)
    .value("TIME32", TypeId::Time32)
    .value("TIME64", TypeId::Time64);
  nb::class_<Type>(module, "Type", "Read-only type descriptor. Compare by value; descriptors are unhashable.\nUse fixed-width integers, float32, float64, utf8, boolean, date32 or decimal128(precision, scale). Use binary() for bytes, timestamp(unit, tz=None) and time(unit) with unit 's', 'ms', 'us' or 'ns'.")
    .def_static("map", nb::overload_cast<Type, Type, bool>(&Type::Map),
                "key_type"_a, "value_type"_a, nb::kw_only(), "keys_sorted"_a = false)
    .def_prop_ro("key_field", [](const Type& t) { return t.key_field(); })
    .def_prop_ro("item_field", [](const Type& t) { return t.item_field(); })
    .def_prop_ro("keys_sorted", &Type::keys_sorted)
    .def_static("struct", &Type::Struct, "fields"_a)
    .def_static("list", nb::overload_cast<Type>(&Type::List), "item"_a)
    .def_static("list", nb::overload_cast<Field>(&Type::List), "item"_a)
    .def_static("large_list", nb::overload_cast<Type>(&Type::LargeList), "item"_a)
    .def_static("large_list", nb::overload_cast<Field>(&Type::LargeList), "item"_a)
    .def_prop_ro("fields", [](const Type& t) {
      return nb::tuple(nb::cast(std::vector<Field>(t.fields().begin(), t.fields().end())));
    })
    .def_prop_ro("value_field", [](const Type& t) { return t.value_field(); })
    .def_prop_ro("value_type", [](const Type& t) { return t.value_field().type; })
    .def_prop_ro_static("date64", [](nb::handle) { return Type::Date64; })
    .def_prop_ro_static("large_utf8", [](nb::handle) { return Type::LargeUtf8; })
    .def_prop_ro_static("large_binary", [](nb::handle) { return Type::LargeBinary; })
    .def_prop_ro_static("binary", [](nb::handle) { return Type::Binary; })
    .def_static("timestamp", [](const std::string& unit, nb::object tz) {
      return Type::Timestamp(ParseTimeUnit(unit), tz.is_none() ? std::string() : nb::cast<std::string>(tz));
    }, "unit"_a, "tz"_a = nb::none())
    .def_static("time", [](const std::string& unit) { return Type::Time(ParseTimeUnit(unit)); }, "unit"_a)
    .def_prop_ro("unit", [](const Type& t) -> nb::object {
      if (t.id() != TypeId::Timestamp && !t.is_time()) return nb::none();
      constexpr const char* names[] = {"us", "ms", "s", "ns"};
      return nb::str(names[static_cast<int>(t.unit())]);
    })
    .def_prop_ro("tz", [](const Type& t) -> nb::object {
      if (t.id() != TypeId::Timestamp || t.timezone().empty()) return nb::none();
      return nb::str(std::string(t.timezone()).c_str());
    })
    .def_prop_ro_static("int8", [](nb::handle) { return Type::Int8; })
    .def_prop_ro_static("int16", [](nb::handle) { return Type::Int16; })
    .def_prop_ro_static("uint8", [](nb::handle) { return Type::UInt8; })
    .def_prop_ro_static("uint16", [](nb::handle) { return Type::UInt16; })
    .def_prop_ro_static("uint32", [](nb::handle) { return Type::UInt32; })
    .def_prop_ro_static("uint64", [](nb::handle) { return Type::UInt64; })
    .def_prop_ro_static("int32", [](nb::handle) { return Type::Int32; })
    .def_prop_ro_static("float32", [](nb::handle) { return Type::Float32; })
    .def_prop_ro_static("float64", [](nb::handle) { return Type::Float64; })
    .def_prop_ro_static("utf8", [](nb::handle) { return Type::Utf8; })
    .def_prop_ro_static("int64", [](nb::handle) { return Type::Int64; })
    .def_prop_ro_static("boolean", [](nb::handle) { return Type::Boolean; })
    .def_prop_ro_static("date32", [](nb::handle) { return Type::Date32; })
    .def_prop_ro("id", &Type::id)
    .def_prop_ro("precision", [](const Type& t) { return t.id() == TypeId::Decimal128 ? std::optional(t.precision()) : std::nullopt; })
    .def_prop_ro("scale", [](const Type& t) { return t.id() == TypeId::Decimal128 ? std::optional(t.scale()) : std::nullopt; })
    .def_static("decimal128", [](nb::typed<nb::handle, int> precision, nb::typed<nb::handle, int> scale) {
      return Type::Decimal128(DecimalParameter(precision), DecimalParameter(scale));
    }, "precision"_a, "scale"_a,
                "Exact decimal type with precision 1..38 and scale 0..precision.")
    .def("__eq__", [](Type self, Type other) { return self == other; }, nb::is_operator())
    .def("__repr__", &Type::ToString);
  nb::class_<Field>(module, "Field", "Read-only column name, type, nullability and ordered binary metadata pairs.")
    .def(nb::init<std::string, Type, bool>(), "name"_a, "type"_a, "nullable"_a = true)
    .def_ro("name", &Field::name)
    .def_prop_ro("type", [](const Field& self) { return self.type; })
    .def_ro("nullable", &Field::nullable)
    .def_prop_ro("metadata", [](const Field& self) { return MetadataTuple(self.metadata); })
    .def("__eq__", [](const Field& self, const Field& other) { return self == other; }, nb::is_operator())
    .def("__repr__", FieldName);
  nb::class_<Schema>(module, "Schema", "Read-only schema snapshot with fields and ordered (bytes, bytes) metadata.\nSnapshots compare by value, are unhashable and do not retain data buffers.")
    .def_prop_ro("fields", [](const Schema& self) {
      auto fields = nb::steal<nb::tuple>(PyTuple_New(self.fields.size()));
      if (!fields.is_valid()) throw nb::python_error();
      for (std::size_t i = 0; i < self.fields.size(); ++i)
        PyTuple_SET_ITEM(fields.ptr(), i, nb::cast(self.fields[i], nb::rv_policy::copy).release().ptr());
      return fields;
    })
    .def_prop_ro("names", [](const Schema& self) {
      auto names = nb::steal<nb::tuple>(PyTuple_New(self.fields.size()));
      if (!names.is_valid()) throw nb::python_error();
      for (std::size_t i = 0; i < self.fields.size(); ++i)
        PyTuple_SET_ITEM(names.ptr(), i, nb::str(self.fields[i].name.c_str(), self.fields[i].name.size()).release().ptr());
      return names;
    }, "Column names in schema order.")
    .def_prop_ro("metadata", [](const Schema& self) { return MetadataTuple(self.metadata); })
    .def("__eq__", [](const Schema& self, const Schema& other) { return self == other; }, nb::is_operator())
    .def("__repr__", [](const Schema& self) {
      std::string result = "Schema([";
      for (std::size_t i = 0; i < self.fields.size(); ++i) {
        if (i) result += ", ";
        result += FieldName(self.fields[i]);
      }
      return result + "])";
    });
  // Value equality must not coexist with object identity hashes.
  for (const char* name : {"Type", "Field", "Schema"})
    module.attr(name).attr("__hash__") = nb::none();
}
}  // namespace quixote::python
