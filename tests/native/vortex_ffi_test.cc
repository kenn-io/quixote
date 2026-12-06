// SPDX-License-Identifier: MIT
// The wrapper must turn every Vortex error into a Quixote error that names the
// failed operation, and must free each handle exactly once.
#include "vortex/ffi.h"
#include "quixote/error.h"
#include "check.h"
#include <filesystem>
#include <fstream>
#include <iostream>
#include <string>
#include <vector>

namespace {
using namespace quixote;
using namespace quixote::detail::vortex;

void MissingPathReportsIo() {
  auto session = NewSession();
  const std::string path = "/nonexistent/x.vortex";
  const vx_view view = View(path);
  vx_data_source_options options{&view, 1};
  ErrorSlot error;
  DataSourceHandle source(vx_data_source_new(session.get(), &options, error.out()));
  bool threw = false;
  try {
    error.Check("open Vortex file '" + path + "'", ErrorCode::IO);
  } catch (const EngineError& e) {
    threw = true;
    CHECK(e.code() == ErrorCode::IO);
    const std::string message = e.what();
    CHECK(message.find("open Vortex file '/nonexistent/x.vortex'") != std::string::npos);
    // The Vortex diagnostic follows the operation.
    CHECK(message.size() > std::string("open Vortex file '/nonexistent/x.vortex'").size() + 2);
  }
  CHECK(threw);
  CHECK(!source);
}

void SuccessfulCallDoesNotThrow() {
  auto session = NewSession();
  ErrorSlot error;
  DtypeHandle dtype(vx_dtype_new_primitive(PTYPE_I64, true));
  error.Check("make dtype", ErrorCode::Internal);
  CHECK(dtype);
}

void MovedHandleFreesOnce() {
  ArrayHandle first(vx_array_new_null(3));
  CHECK(first);
  ArrayHandle second(std::move(first));
  CHECK(!first);
  CHECK(second);
  CHECK(vx_array_len(second.get()) == 3);
  ArrayHandle third;
  third = std::move(second);
  CHECK(!second);
  CHECK(vx_array_len(third.get()) == 3);
  // Destruction of all three frees the array once; the ASan sidecar checks it.
}

void RepeatedUnchangedPathsReuseSharedSession() {
  // 2,049 unchanged paths exceed half of the 4,096 distinct-path cap: a second
  // call with the same paths must reuse the session instead of counting them
  // twice and retiring a fresh session on every scan.
  const auto dir = std::filesystem::temp_directory_path() / "quixote-vortex-session-reuse";
  std::filesystem::remove_all(dir);
  std::filesystem::create_directories(dir);
  std::vector<std::string> paths;
  paths.reserve(2049);
  for (std::size_t i = 0; i < 2049; ++i) {
    const auto p = (dir / ("f" + std::to_string(i) + ".vortex")).string();
    std::ofstream(p).put('x');
    paths.push_back(p);
  }
  auto first = SharedSession(paths);
  auto second = SharedSession(paths);
  auto third = SharedSession(paths);
  CHECK(first.get() == second.get());
  CHECK(first.get() == third.get());
  std::filesystem::remove_all(dir);
}
}  // namespace

int main() {
  MissingPathReportsIo();
  SuccessfulCallDoesNotThrow();
  MovedHandleFreesOnce();
  RepeatedUnchangedPathsReuseSharedSession();
  std::cout << "vortex ffi tests passed\n";
}
