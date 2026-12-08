// SPDX-License-Identifier: MIT
#include <nanobind/nanobind.h>
#include <cerrno>
#include <memory_resource>
#include <vector>
#include "memory.h"
#include "quixote/c_abi.h"
namespace nb = nanobind;
namespace {
struct FailingResource : std::pmr::memory_resource {
  void* do_allocate(std::size_t, std::size_t) override { throw std::bad_alloc(); }
  void do_deallocate(void*, std::size_t, std::size_t) override {}
  bool do_is_equal(const std::pmr::memory_resource& other) const noexcept override { return this == &other; }
};
void Allocate(bool upstream_failure) {
  using namespace quixote::detail;
  auto ledger = std::make_shared<MemoryLedger>();
  auto budget = std::make_shared<QueryBudget>(ledger, upstream_failure ? 1024 : 32);
  BudgetResource resource(budget, upstream_failure ? std::make_shared<FailingResource>() : NewDeleteResource());
  std::pmr::vector<int64_t> values(&resource);
  values.resize(16);
}
// This fixture is deliberately Python-backed: the adapter must hold the GIL
// at each foreign callback, including release on a native worker.
struct Producer {
  nb::object schema, pull, released;
  static Producer& Get(ArrowArrayStream* stream) { return *static_cast<Producer*>(stream->private_data); }
  static int Schema(ArrowArrayStream* stream, ArrowSchema* out) noexcept {
    *out = {};
    if (!PyGILState_Check()) std::abort();
    try {
      auto capsule = Get(stream).schema.attr("__arrow_c_schema__")();
      auto* schema = static_cast<ArrowSchema*>(PyCapsule_GetPointer(capsule.ptr(), "arrow_schema"));
      if (!schema) throw nb::python_error();
      *out = *schema; schema->release = nullptr;
      return 0;
    } catch (nb::python_error& e) { e.restore(); return EIO; }
      catch (...) { return EIO; }
  }
  static int Next(ArrowArrayStream* stream, ArrowArray* out) noexcept {
    *out = {};
    if (!PyGILState_Check()) std::abort();
    try {
      auto batch = Get(stream).pull();
      if (batch.is_none()) return 0;
      nb::object capsules = batch.attr("__arrow_c_array__")();
      auto* array = static_cast<ArrowArray*>(PyCapsule_GetPointer(PyTuple_GET_ITEM(capsules.ptr(), 1), "arrow_array"));
      if (!array) throw nb::python_error();
      *out = *array; array->release = nullptr;
      return 0;
    } catch (nb::python_error& e) { e.restore(); return EIO; }
      catch (...) { return EIO; }
  }
  static const char* Error(ArrowArrayStream*) noexcept { return "test producer failed"; }
  static void Free(ArrowArrayStream* stream) noexcept {
    if (!PyGILState_Check()) std::abort();
    stream->release = nullptr;
    auto state = std::unique_ptr<Producer>(static_cast<Producer*>(stream->private_data));
    try { state->released(); }
    catch (nb::python_error& e) { e.discard_as_unraisable("test producer release"); }
    catch (...) {}
    stream->private_data = nullptr;
  }
};
nb::object Stream(nb::object schema, nb::object pull, nb::object released) {
  auto state = std::make_unique<Producer>(std::move(schema), std::move(pull), std::move(released));
  auto stream = std::make_unique<ArrowArrayStream>();
  *stream = {Producer::Schema, Producer::Next, Producer::Error, Producer::Free, state.get()};
  auto* capsule = PyCapsule_New(stream.get(), "arrow_array_stream", [](PyObject* capsule) noexcept {
    auto* stream = static_cast<ArrowArrayStream*>(PyCapsule_GetPointer(capsule, "arrow_array_stream"));
    if (stream->release) stream->release(stream);
    delete stream;
  });
  if (!capsule) throw nb::python_error();
  state.release(); stream.release();
  return nb::steal(capsule);
}
}  // namespace
NB_MODULE(_quixote_test, module) {
  module.def("allocate", Allocate);
  module.def("stream", Stream);
  // The experimental Acero grouping build has no append mode to assert on.
#if defined(QUIXOTE_EXPERIMENTAL_ACERO_GROUPING)
  module.attr("appends_group_keys") = false;
#else
  module.attr("appends_group_keys") = true;
#endif
}
