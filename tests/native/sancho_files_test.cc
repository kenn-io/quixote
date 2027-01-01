// SPDX-License-Identifier: MIT
// The files of a Sancho program are read before it is planned, and a cancel ends that, too.
#include <map>
#include <string>

#include "check.h"
#include "run_test.h"
#include "sancho/syntax.h"

using namespace quixote;

namespace {
void CancelTest() {
  // The last text is none, so whoever reads it gets another error.
  const std::map<std::string, std::string> files{{"a", "use c from \"b\"\nlet d = c\n"}, {"b", "use c from \"not text\"\n"}, {"not text", "\xff"}};
  const std::string program = "use d from \"a\"\n";
  const auto error = [&](int texts) {
    try {
      (void)sancho::Gather(program, files, [&] {
        if (!texts--) throw EngineError(ErrorCode::Cancelled, "cancelled");
      });
    } catch (const EngineError& found) {
      return found.code();
    }
    return ErrorCode::Internal;
  };
  for (int texts = 0; texts < 4; ++texts) CHECK(error(texts) == ErrorCode::Cancelled);
  CHECK(error(4) == ErrorCode::Invalid);
}
}  // namespace

int main() { RUN(CancelTest()); }
