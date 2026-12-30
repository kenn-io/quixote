// SPDX-License-Identifier: MIT
// Planning a program in Sancho takes work: that has a limit, and StatementCancel ends it.
#include <atomic>
#include <functional>
#include <string>
#include <thread>

#include "check.h"
#include "plan_work.h"
#include "quixote/adbc.h"

namespace {
struct Program {
  AdbcDriver driver{};
  AdbcDatabase database{};
  AdbcConnection connection{};
  AdbcStatement statement{};
  AdbcError error = ADBC_ERROR_INIT;

  // So many tables, each with all the columns of the one above.
  explicit Program(int columns, int tables) {
    std::string text = "input t\n";
    for (int i = 0; i < columns; ++i) text += "  c" + std::to_string(i) + " : float\n";
    for (int i = 0; i < tables; ++i) text += "table t" + std::to_string(i) + ": each row of t" + (i ? std::to_string(i - 1) : "") + "\n  keep all\n";
    CHECK(QuixoteAdbcDriverInit(ADBC_VERSION_1_1_0, &driver, &error) == ADBC_STATUS_OK);
    CHECK(driver.DatabaseNew(&database, &error) == ADBC_STATUS_OK && driver.DatabaseInit(&database, &error) == ADBC_STATUS_OK);
    CHECK(driver.ConnectionNew(&connection, &error) == ADBC_STATUS_OK && driver.ConnectionInit(&connection, &database, &error) == ADBC_STATUS_OK);
    CHECK(driver.StatementNew(&connection, &statement, &error) == ADBC_STATUS_OK);
    CHECK(driver.StatementSetOption(&statement, "quixote.statement.language", "sancho", &error) == ADBC_STATUS_OK);
    CHECK(driver.StatementSetSqlQuery(&statement, text.c_str(), &error) == ADBC_STATUS_OK);
  }
  Program(const Program&) = delete;
  Program& operator=(const Program&) = delete;
  void Release() {
    CHECK(driver.StatementRelease(&statement, &error) == ADBC_STATUS_OK && driver.ConnectionRelease(&connection, &error) == ADBC_STATUS_OK);
    CHECK(driver.DatabaseRelease(&database, &error) == ADBC_STATUS_OK);
    if (driver.release) CHECK(driver.release(&driver, &error) == ADBC_STATUS_OK);
  }

  // The message, or nothing if the program is right.
  std::string Prepare(AdbcStatusCode expected) {
    CHECK(driver.StatementPrepare(&statement, &error) == expected);
    const std::string message = error.message ? error.message : "";
    if (error.release) error.release(&error);
    error = ADBC_ERROR_INIT;
    return message;
  }
};

void LimitTest() {
  Program program(300, 100);
  (void)program.Prepare(ADBC_STATUS_OK);
  const auto usual = quixote::detail::max_plan_work;
  quixote::detail::max_plan_work = 100;
  CHECK(program.Prepare(ADBC_STATUS_INTERNAL).find("the program is too large to plan") != std::string::npos);
  quixote::detail::max_plan_work = usual;
  program.Release();
}

// `run` plans the program.
void CancelTest(const std::function<AdbcStatusCode(Program&)>& run) {
  Program program(1000, 1000);
  // It takes a while, but another thread can still come too late. Then it is planned again.
  for (bool cancelled = false; !cancelled;) {
    std::atomic<bool> planned = false;
    std::thread other([&] {
      AdbcError error = ADBC_ERROR_INIT;
      while (!cancelled && !planned) {
        cancelled = program.driver.StatementCancel(&program.statement, &error) == ADBC_STATUS_OK;
        if (error.release) error.release(&error);
        error = ADBC_ERROR_INIT;
      }
    });
    const auto status = run(program);
    planned = true;
    other.join();
    if (program.error.release) program.error.release(&program.error);
    program.error = ADBC_ERROR_INIT;
    // A cancel just before the end finds nothing left to stop.
    cancelled = cancelled && status == ADBC_STATUS_CANCELLED;
  }
  program.Release();
}
}  // namespace

int main() {
  LimitTest();
  CancelTest([](Program& p) { return p.driver.StatementPrepare(&p.statement, &p.error); });
  CancelTest([](Program& p) { return p.driver.StatementExecuteQuery(&p.statement, nullptr, nullptr, &p.error); });
  CancelTest([](Program& p) {
    ArrowSchema schema{};
    const auto status = p.driver.StatementExecuteSchema(&p.statement, &schema, &p.error);
    if (schema.release) schema.release(&schema);
    return status;
  });
}
