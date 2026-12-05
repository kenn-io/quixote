// SPDX-License-Identifier: MIT
// Allocation failures inside ADBC calls become status codes; nothing escapes the C ABI.
#include <cstring>
#include <iostream>
#include <string>

#include "failing_new.h"
#include "quixote/adbc.h"

#define CHECK(cond)                                                              \
  do {                                                                           \
    if (!(cond)) {                                                               \
      std::cerr << __FILE__ << ":" << __LINE__ << ": check failed: " #cond "\n"; \
      return 1;                                                                  \
    }                                                                            \
  } while (0)

namespace {
void Clear(AdbcError* error) {
  if (error->release) error->release(error);
  *error = ADBC_ERROR_INIT;
}

struct TwoBatchStream {
  int sent = 0;
  int64_t b0[2] = {10, 20};
  int64_t b1[2] = {30, 40};
};

struct BatchOwned {
  int64_t values[2];
  const void* buffers[2];
  ArrowArray child;
  ArrowArray* children[1];
  ArrowSchema child_schema;
  ArrowSchema* child_schemas[1];
};

void ReleaseOwnedArray(ArrowArray* a) {
  delete static_cast<BatchOwned*>(a->private_data);
  a->private_data = nullptr;
  a->release = nullptr;
}
void ReleaseNoopArray(ArrowArray* a) { a->release = nullptr; }
void ReleaseOwnedSchema(ArrowSchema* s) {
  delete static_cast<BatchOwned*>(s->private_data);
  s->private_data = nullptr;
  s->release = nullptr;
}
void ReleaseNoopSchema(ArrowSchema* s) { s->release = nullptr; }

void FillInt64Schema(ArrowSchema* out) {
  auto* owned = new BatchOwned{};
  owned->child_schema = {"l", "v", nullptr, 0, 0, nullptr, nullptr, ReleaseNoopSchema, nullptr};
  owned->child_schemas[0] = &owned->child_schema;
  *out = {"+s", "", nullptr, 0, 1, owned->child_schemas, nullptr, ReleaseOwnedSchema, owned};
}

int TwoBatchGetSchema(ArrowArrayStream*, ArrowSchema* out) {
  FillInt64Schema(out);
  return 0;
}

int TwoBatchGetNext(ArrowArrayStream* s, ArrowArray* out) {
  auto* st = static_cast<TwoBatchStream*>(s->private_data);
  if (st->sent >= 2) {
    out->release = nullptr;
    return 0;
  }
  auto* owned = new BatchOwned{};
  const int64_t* src = st->sent == 0 ? st->b0 : st->b1;
  ++st->sent;
  std::memcpy(owned->values, src, sizeof(owned->values));
  owned->buffers[0] = nullptr;
  owned->buffers[1] = owned->values;
  owned->child = {2, 0, 0, 2, 0, owned->buffers, nullptr, nullptr, ReleaseNoopArray, nullptr};
  owned->children[0] = &owned->child;
  static const void* struct_bufs[1] = {nullptr};
  *out = {2, 0, 0, 1, 1, struct_bufs, owned->children, nullptr, ReleaseOwnedArray, owned};
  return 0;
}

const char* TwoBatchError(ArrowArrayStream*) { return nullptr; }
void TwoBatchRelease(ArrowArrayStream* s) {
  delete static_cast<TwoBatchStream*>(s->private_data);
  s->private_data = nullptr;
  s->release = nullptr;
}
}  // namespace

int main() {
  AdbcDriver driver;
  std::memset(&driver, 0, sizeof(driver));
  AdbcError error = ADBC_ERROR_INIT;
  CHECK(QuixoteAdbcDriverInit(ADBC_VERSION_1_1_0, &driver, &error) == ADBC_STATUS_OK);

  AdbcDatabase db{};
  CHECK(driver.DatabaseNew(&db, &error) == ADBC_STATUS_OK);
  for (int n = 0; n < 8; ++n) {
    FailNewAfter(n);
    const auto text = driver.DatabaseSetOption(&db, "quixote.cpu_threads", "2", &error);
    FailNewAfter(-1);
    CHECK(text == ADBC_STATUS_OK || text == ADBC_STATUS_INTERNAL);
    Clear(&error);
    FailNewAfter(n);
    const auto number = driver.DatabaseSetOptionInt(&db, "quixote.io_threads", 2, &error);
    FailNewAfter(-1);
    CHECK(number == ADBC_STATUS_OK || number == ADBC_STATUS_INTERNAL);
    Clear(&error);
  }
  CHECK(driver.DatabaseInit(&db, &error) == ADBC_STATUS_OK);
  AdbcConnection conn{};
  CHECK(driver.ConnectionNew(&conn, &error) == ADBC_STATUS_OK);
  CHECK(driver.ConnectionInit(&conn, &db, &error) == ADBC_STATUS_OK);

  // A metadata stream that fails to build leaves the caller's output untouched.
  bool succeeded = false;
  for (int n = 0; n < 400 && !succeeded; ++n) {
    ArrowArrayStream out{};
    FailNewAfter(n);
    const auto status = driver.ConnectionGetInfo(&conn, nullptr, 0, &out, &error);
    FailNewAfter(-1);
    if (status == ADBC_STATUS_OK) {
      CHECK(out.release != nullptr);
      out.release(&out);
      succeeded = true;
    } else {
      CHECK(status == ADBC_STATUS_INTERNAL && out.release == nullptr);
    }
    Clear(&error);
  }
  CHECK(succeeded);

  // M11: allocation failure partway through multi-batch ToTable conversion must leave
  // every bound batch available so retrying ingest publishes all 4 rows.
  bool saw_mid_conversion_failure = false;
  for (int n = 0; n < 200; ++n) {
    AdbcStatement st{};
    CHECK(driver.StatementNew(&conn, &st, &error) == ADBC_STATUS_OK);
    const std::string tname = "retry_t_" + std::to_string(n);
    CHECK(driver.StatementSetOption(&st, ADBC_INGEST_OPTION_TARGET_TABLE, tname.c_str(), &error) == ADBC_STATUS_OK);
    ArrowArrayStream input{TwoBatchGetSchema, TwoBatchGetNext, TwoBatchError, TwoBatchRelease, new TwoBatchStream()};
    CHECK(driver.StatementBindStream(&st, &input, &error) == ADBC_STATUS_OK);

    int64_t affected = -1;
    FailNewAfter(n);
    const auto status = driver.StatementExecuteQuery(&st, nullptr, &affected, &error);
    FailNewAfter(-1);
    Clear(&error);
    if (status == ADBC_STATUS_OK) {
      CHECK(affected == 4);
      CHECK(driver.StatementRelease(&st, &error) == ADBC_STATUS_OK);
      break;
    }
    saw_mid_conversion_failure = true;
    CHECK(status == ADBC_STATUS_INTERNAL);
    // Retry on the same statement without rebinding: all 4 rows across both batches must land.
    affected = -1;
    CHECK(driver.StatementExecuteQuery(&st, nullptr, &affected, &error) == ADBC_STATUS_OK);
    CHECK(affected == 4);
    CHECK(driver.StatementRelease(&st, &error) == ADBC_STATUS_OK);
  }
  CHECK(saw_mid_conversion_failure);

  CHECK(driver.ConnectionRelease(&conn, &error) == ADBC_STATUS_OK);
  CHECK(driver.DatabaseRelease(&db, &error) == ADBC_STATUS_OK);
  std::cout << "adbc_alloc_test passed\n";
  return 0;
}
