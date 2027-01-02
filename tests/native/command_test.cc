// SPDX-License-Identifier: MIT
// Runs the program `quixote` as a shell does.
#include <cstdio>
#include <cstdlib>
#include <filesystem>
#include <fstream>
#include <iterator>
#include <stdexcept>
#include <string>
#include <vector>

#include "check.h"
#include "run_test.h"
#ifndef _WIN32
#include <algorithm>
#include <cerrno>
#include <csignal>
#include <fcntl.h>
#include <poll.h>
#include <sched.h>
#include <sys/wait.h>
#include <unistd.h>
#endif

namespace {
namespace fs = std::filesystem;
std::string program;  // With its whole path.
fs::path folder;      // Of this run, and the working directory.

std::string Contents(const fs::path& path) {
  std::ifstream file(path, std::ios::binary);
  return {std::istreambuf_iterator<char>(file), {}};
}
void Store(const fs::path& path, const std::string& text) { std::ofstream(path, std::ios::binary) << text; }

struct Result {
  int code;
  std::string out, error;
};

// All texts here are UTF-8, also on Windows, where a narrow text would have the character set of the system.
fs::path Utf8(const std::string& text) { return fs::path(std::u8string(text.begin(), text.end())); }

// No argument here may have a double quote, a dollar or a percent sign or an end of line, so that all shells take it as it is.
Result Call(const std::vector<std::string>& arguments, const std::string& input = "") {
  Store("in.txt", input);
  std::string line = "\"" + program + "\"";
  for (const auto& argument : arguments) line += " \"" + argument + "\"";
  line += " < in.txt > out.txt 2> error.txt";
#ifdef _WIN32
  const int code = _wsystem(Utf8("\"" + line + "\"").c_str());
#else
  const int status = std::system(line.c_str()), code = WIFEXITED(status) ? WEXITSTATUS(status) : -1;
#endif
  return {code, Contents("out.txt"), Contents("error.txt")};
}

// Shows both texts if they differ.
void Same(const std::string& actual, const std::string& expected, int line) {
  if (actual != expected)
    throw std::runtime_error("line " + std::to_string(line) + ": got\n" + actual + "\nand not\n" + expected);
}
#define SAME(actual, expected) Same(actual, expected, __LINE__)

bool Has(const std::string& text, const std::string& part) { return text.find(part) != text.npos; }

void FormatsWriteEachType() {
  Store("types.sql", R"(SELECT 1 AS i, NULL AS nothing, 1.5::DOUBLE AS f, -0.05::DECIMAL(4, 2) AS d, 'a "b", c' AS t, [1, NULL] AS l,
  {'u': 'x "y"', 'v': DATE '2026-01-02'} AS s, TIMESTAMPTZ '2026-01-02 03:04Z' AS z, 'ab'::BLOB AS b, INTERVAL 5 MINUTE AS iv, 'nan'::DOUBLE AS n,
  '' AS e, true AS y, 9223372036854775807 AS big, 1e300::DOUBLE AS far;)");
  SAME(Call({"types.sql"}).out,
       "i  nothing    f      d  t         l          s                              z                       b       iv          n  e  y                     big     far\n"
       "-  -------  ---  -----  --------  ---------  -----------------------------  ----------------------  ------  --------  ---  -  ----  -------------------  ------\n"
       "1     NULL  1.5  -0.05  a \"b\", c  [1, NULL]  {u: \"x \\\"y\\\"\", v: 2026-01-02}  2026-01-02 03:04:00+00  0x6162  00:05:00  nan     true  9223372036854775807  1e+300\n");
  SAME(Call({"--format", "csv", "types.sql"}).out,
       "i,nothing,f,d,t,l,s,z,b,iv,n,e,y,big,far\n"
       "1,,1.5,-0.05,\"a \"\"b\"\", c\",\"[1, null]\",\"{\"\"u\"\": \"\"x \\\"\"y\\\"\"\"\", \"\"v\"\": \"\"2026-01-02\"\"}\",2026-01-02 03:04:00+00,0x6162,00:05:00,nan,\"\",true,"
       "9223372036854775807,1e+300\n");
  SAME(Call({"--format=jsonl", "types.sql"}).out,
       "{\"i\": 1, \"nothing\": null, \"f\": 1.5, \"d\": -0.05, \"t\": \"a \\\"b\\\", c\", \"l\": [1, null], \"s\": {\"u\": \"x \\\"y\\\"\", \"v\": \"2026-01-02\"}, "
       "\"z\": \"2026-01-02 03:04:00+00\", \"b\": \"0x6162\", \"iv\": \"00:05:00\", \"n\": \"nan\", \"e\": \"\", \"y\": true, \"big\": 9223372036854775807, \"far\": 1e+300}\n");
  SAME(Call({"--format", "jsonl", "SELECT 'inf'::DOUBLE AS a, -'inf'::DOUBLE AS b, 9007199254740993 AS c"}).out, "{\"a\": \"inf\", \"b\": \"-inf\", \"c\": 9007199254740993}\n");
  // A map, and a text with an end of line in each of them.
  Store("map.sql", "SELECT map([1, 2], ['q', NULL]) AS m, 'a\nb' AS t");
  SAME(Call({"map.sql"}).out, "m                    t\n-------------------  ----\n{1 = \"q\", 2 = NULL}  a\\nb\n");
  SAME(Call({"--format", "jsonl", "map.sql"}).out, "{\"m\": [{\"key\": 1, \"value\": \"q\"}, {\"key\": 2, \"value\": null}], \"t\": \"a\\nb\"}\n");
  // Without a row, the names are still there.
  SAME(Call({"SELECT 1 AS a WHERE false"}).out, "a\n-\n");
  SAME(Call({"--format", "csv", "SELECT 1 AS a WHERE false"}).out, "a\n");
  SAME(Call({"--format", "jsonl", "SELECT 1 AS a WHERE false"}).out, "");
}

void WidthsComeFromTheFirstRows() {
  // The first 1,000 rows set the width. One that is longer moves only its own line, and so does one of more than 60 characters.
  const auto lines = Call({"SELECT CASE WHEN range = 1500 THEN 'longer' WHEN range = 3 THEN repeat('x', 61) ELSE 'ab' END AS t, range AS n FROM range(1501) ORDER BY n"}).out;
  CHECK(lines.starts_with("t     n\n--  ---\nab    0\nab    1\nab    2\n" + std::string(61, 'x') + "    3\nab    4\n"));
  CHECK(lines.ends_with("\nab  1499\nlonger  1500\n"));
  SAME(Call({"SELECT 'üñ' AS name, 1 AS n"}).out, "name  n\n----  -\nüñ    1\n");
  Store(Utf8("größe.sql"), "SELECT 'ß' AS name");
  SAME(Call({"größe.sql"}).out, "name\n----\nß\n");
  CHECK(Has(Call({"größer.sql"}).error, "cannot open größer.sql: "));
}

void StatementsRunInOneSession() {
  const std::string script = "CREATE TABLE t AS SELECT 1 AS a;\nINSERT INTO t VALUES (2);\nSELECT * FROM t ORDER BY a;\nSELECT a,\n  bogus FROM t;\nSELECT 3;\n";
  Store("script.sql", "\xEF\xBB\xBF" + script);  // Some editors on Windows write these three bytes first.
  auto result = Call({"script.sql"});
  CHECK(result.code == 1);
  SAME(result.out, "a\n-\n1\n2\n");
  CHECK(result.error.starts_with("script.sql: SQL error at line 5, column 3: ") && Has(result.error, "bogus"));
  result = Call({}, script);
  CHECK(result.code == 1 && result.error.starts_with("SQL error at line 5, column 3: "));
  SAME(result.out, "a\n-\n1\n2\n");
  // A mistake in the text of a script is found before its first statement.
  result = Call({"SELECT 1; SELEC 2"});
  CHECK(result.code == 1 && result.out.empty() && !result.error.empty());
  // Several inputs, with an empty line between two results, but not between objects.
  result = Call({"CREATE TABLE t AS SELECT 5 AS a", "-", "SELECT a + 1 AS b FROM t"}, "SELECT a FROM t");
  CHECK(result.code == 0 && result.error.empty());
  SAME(result.out, "a\n-\n5\n\nb\n-\n6\n");
  SAME(Call({"--format", "jsonl", "SELECT 1 AS a", "SELECT 2 AS a"}).out, "{\"a\": 1}\n{\"a\": 2}\n");
  // Without a statement, something before it has probably failed.
  for (const std::string empty : {"", "-- a comment\n"}) CHECK(Call({}, empty).code == 1 && Has(Call({}, empty).error, "empty SQL statement"));
  SAME(Call({"EXPLAIN SELECT 1 AS a"}).error, "");
  CHECK(!Has(Call({"EXPLAIN SELECT 1 AS a"}).out, "---"));
}

void EachStatementIsTimed() {
  // How many lines of `text` are times such as 0.123, if all before `rest` are.
  const auto times = [](const std::string& text, const std::string& rest = "") {
    int count = 0;
    std::size_t at = 0;
    for (; at < text.size() && text.substr(at) != rest; ++count) {
      const auto end = text.find('\n', at), digits = text.find_first_not_of("0123456789", at);
      if (end == text.npos || digits == at || digits + 4 != end || text[digits] != '.' || text.find_first_not_of("0123456789", digits + 1) != end)
        throw std::runtime_error("not only times: " + text);
      at = end + 1;
    }
    return count;
  };
  Store("two.sql", "CREATE TABLE t AS SELECT 1 AS a; INSERT INTO t VALUES (2);");
  Store("rows.sancho", "input t\n  a : int\n\ntable result: each row of t\n  keep all\n");
  const std::string input = "SELECT a FROM t ORDER BY a; SELECT 3 AS b";
  const auto result = Call({"--time", "two.sql", "-", "EXPLAIN SELECT a FROM t", "rows.sancho"}, input);
  CHECK(result.code == 0 && times(result.error) == 6);
  // The rows are the same as without it.
  const auto plain = Call({"two.sql", "-", "EXPLAIN SELECT a FROM t", "rows.sancho"}, input);
  CHECK(plain.code == 0);
  SAME(plain.error, "");
  SAME(result.out, plain.out);
  // One that fails has an error and no time.
  const auto error = Call({"SELECT b"}).error;
  const auto failed = Call({"--time", "SELECT 1 AS a", "SELECT b", "SELECT 2 AS a"});
  CHECK(failed.code == 1 && Has(error, "unknown column") && times(failed.error, error) == 1 && failed.error.ends_with(error));
}

void WrongCallsRunNothing() {
  const auto refused = [](const std::vector<std::string>& arguments, const std::string& part) {
    const auto result = Call(arguments);
    if (result.code != 2 || !result.out.empty() || !Has(result.error, part) || !Has(result.error, "quixote --help"))
      throw std::runtime_error("code " + std::to_string(result.code) + " with " + result.out + result.error + " and not " + part);
  };
  refused({"SELECT 1", "nothing.sql"}, "cannot open nothing.sql: ");
  refused({"--fromat", "csv", "SELECT 1"}, "there is no option --fromat");
  refused({"-f", "SELECT 1"}, "there is no option -f");
  refused({"--format", "yaml", "SELECT 1"}, "--format is table, csv or jsonl, and not yaml");
  refused({"SELECT 1", "--format"}, "--format needs a value");
  refused({"--sancho=yes", "SELECT 1"}, "--sancho takes no value");
  for (const std::string wrong : {"0", "-1", "2x", "99999999999999999999"}) refused({"--threads", wrong, "SELECT 1"}, "--threads needs a number from 1, and not " + wrong);
  for (const std::string wrong : {"0MiB", "5", "5MB", "MiB", "99999999999999GiB"}) refused({"--memory-limit", wrong, "SELECT 1"}, "--memory-limit needs a size such as 500MiB or 4GiB, and not " + wrong);
  CHECK(Call({"--version"}).out.starts_with("quixote ") && Call({"--version"}).code == 0);
  const auto help = Call({"-h"});
  CHECK(help.code == 0 && help.out == Call({"--help"}).out && Has(help.out, "--format jsonl"));
  // What follows -- is no option but SQL.
  CHECK(Call({"--", "-f"}).code == 1);
}

void NothingReachesTheTerminalAsACommand() {
  Store("escape.sql", "SELECT chr(27) || '[31m' || chr(155) || chr(7) AS \"a\x1b[1m\"");
  SAME(Call({"escape.sql"}).out, "a\\x1b[1m\n----------------\n\\x1b[31m\\x9b\\x07\n");
  Store("escape_error.sql", "SELECT \"\x1b[31m\"");
  const auto error = Call({"escape_error.sql"}).error;
  CHECK(Has(error, "\\x1b[31m") && !Has(error, "\x1b"));
}

void MemoryGoesAround() {
  // The table holds a part of the limit, and the next queries have to fit beside it.
  const auto result = Call({"--memory-limit", "64MiB", "--threads", "2", "CREATE TABLE t AS SELECT range AS a FROM range(1000000)", "UPDATE t SET a = a + 1 WHERE a < 10",
                            "SELECT count(*) AS n, sum(a) AS s FROM t"});
  CHECK(result.code == 0);
  SAME(result.out, "      n             s\n-------  ------------\n1000000  499999500010\n");
  const std::string large = "SELECT count(DISTINCT 'a long text ' || range) AS n FROM range(300000)";
  const auto refused = Call({"--memory-limit", "8MiB", "--threads", "1", large});
  CHECK(refused.code == 1 && refused.out.empty() && Has(refused.error, "--memory-limit") && Has(refused.error, "--temp-directory") && !Has(refused.error, "stream()"));
  fs::create_directory("temporary");
  SAME(Call({"--memory-limit", "8MiB", "--threads", "1", "--temp-directory", "temporary", large}).out, "     n\n------\n300000\n");
  CHECK(fs::is_empty("temporary"));
}

void SanchoFindsItsFiles() {
  fs::create_directories("programs/library");
  Store("programs/library/double.sancho", "function double(x) = x * 2\n");
  Store("programs/main.sancho", "use double from \"library/double.sancho\"\n\ninput trades\n  size : int\n\ntable result: each row of trades\n  twice = double(size)\n");
  const std::string view = "CREATE TABLE trades AS SELECT 21 AS size";
  auto result = Call({view, "programs/main.sancho"});
  SAME(result.error, "");
  SAME(result.out, "twice\n-----\n   42\n");
  // Another program means another file by the same name. Files use files, and a line can go on below.
  const std::string uses = "use double from\n    \"library/double.sancho\"\n\ninput trades\n  size : int\n\ntable result: each row of trades\n  twice = double(size)\n";
  fs::create_directories("other/library");
  Store("other/library/double.sancho", "use add from \"more/add.sancho\"\nfunction double(x) = add(x, x) + 1000\n");
  fs::create_directories("other/more");
  Store("other/more/add.sancho", "function add(x, y) = x + y\n");
  Store("other/main.sancho", uses);
  result = Call({"--format", "csv", view, "programs/main.sancho", "other/main.sancho", "programs/main.sancho"});
  SAME(result.error, "");
  SAME(result.out, "twice\n42\n\ntwice\n1042\n\ntwice\n42\n");
  // A program without a file finds its files from the working directory.
  Store("trades.sql", view);
  fs::create_directories("library");
  Store("library/double.sancho", "function double(x) = x * 3\n");
  SAME(Call({"--sancho", "--format", "csv", "trades.sql", "-"}, uses).out, "twice\n63\n");
  fs::remove_all("library");
  result = Call({"--sancho", "trades.sql", "-"}, uses);
  CHECK(result.code == 1 && Has(result.error, "there is no file 'library/double.sancho'") && !Has(result.error, "caller"));
  const std::string plain = "input trades\n  size : int\n\ntable result: each row of trades\n  more = size + 1\n";
  // With --sancho, the standard input is a program, and the file before it is still SQL.
  SAME(Call({"--sancho", "trades.sql", "-"}, plain).out, "more\n----\n  22\n");
  CHECK(Call({"trades.sql", "-"}, plain).code == 1);
  Store("plain.sancho", plain);
  SAME(Call({view, "plain.sancho", "--format", "csv"}).out, "more\n22\n");
  result = Call({"plain.sancho"});
  CHECK(result.code == 1 && result.out.empty() && result.error.starts_with("plain.sancho: "));
}

#ifdef QUIXOTE_TEST_PARQUET
void ParquetFilesAreWrittenAndRead() {
  const auto result = Call({"COPY (SELECT range AS a FROM range(10)) TO 'ten.parquet'", "SELECT sum(a) AS s FROM '*.parquet'"});
  SAME(result.error, "");
  SAME(result.out, " s\n--\n45\n");
}
#endif

#ifndef _WIN32
struct Child {
  pid_t id;
  int out;
};
// With `write_end`, the caller keeps the other end of the pipe, too. A program in the background starts with SIG_IGN for Ctrl-C. Its
// errors go to `errors`, if there is one.
Child Start(const std::vector<std::string>& arguments, int* write_end = nullptr, void (*on_interrupt)(int) = SIG_DFL, int errors = -1) {
  int out[2];
  CHECK(!::pipe(out));
  std::vector<char*> texts{program.data()};
  auto copies = arguments;
  for (auto& copy : copies) texts.push_back(copy.data());
  texts.push_back(nullptr);
  const pid_t id = ::fork();
  CHECK(id >= 0);
  if (!id) {
    ::signal(SIGINT, on_interrupt), ::signal(SIGPIPE, SIG_DFL);
    ::dup2(out[1], STDOUT_FILENO), ::close(out[0]), ::close(out[1]);
    if (errors >= 0) ::dup2(errors, STDERR_FILENO);
    ::execv(texts[0], texts.data());
    ::_exit(99);
  }
  if (write_end) *write_end = out[1];
  else ::close(out[1]);
  return {id, out[0]};
}
int Ended(const Child& child) {
  int status = 0;
  while (::waitpid(child.id, &status, 0) < 0 && errno == EINTR) {}
  return status;
}

void CtrlCCancels() {
  // The first rows are there, so each of these is at work, or about to begin its second statement. None of them would end in a year.
  const std::string endless = "SELECT count(*) AS n FROM range(1000000000) a, range(1000000000) b WHERE a.range * 3 = b.range + 1 OR a.range + b.range < 0";
  for (const std::vector<std::string>& arguments : {std::vector<std::string>{"SELECT range AS a FROM range(1000000000000)"}, {"SELECT 1 AS a", endless}}) {
    for (int round = 0; round < 5; ++round) {
      const auto child = Start(arguments);
      char buffer[4096];
      CHECK(::read(child.out, buffer, sizeof(buffer)) > 0);
      CHECK(!::kill(child.id, SIGINT));
      while (::read(child.out, buffer, sizeof(buffer)) > 0) {}
      ::close(child.out);
      const int status = Ended(child);
      CHECK(WIFSIGNALED(status) && WTERMSIG(status) == SIGINT);
    }
  }
}

void CtrlCEndsItBesideAReaderThatStandsStill() {
  int write_end = -1;
  const auto child = Start({"SELECT range AS a FROM range(1000000000000)"}, &write_end);
  // Until the pipe takes no more, which is when the program waits. How much that is depends on the system.
  for (pollfd end{write_end, POLLOUT, 0}; ::poll(&end, 1, 0) != 0; ::sched_yield()) CHECK(!::kill(child.id, 0));
  CHECK(!::kill(child.id, SIGINT));
  const int status = Ended(child);
  ::close(child.out), ::close(write_end);
  CHECK(WIFSIGNALED(status) && WTERMSIG(status) == SIGINT);
}

void CtrlCEndsItBesideATimeThatNobodyReads() {
  int errors[2];
  CHECK(!::pipe(errors));
  // Full before the program starts, so the first time has no room.
  CHECK(!::fcntl(errors[1], F_SETFL, O_NONBLOCK));
  while (::write(errors[1], "x", 1) == 1) {}
  CHECK(!::fcntl(errors[1], F_SETFL, 0));
  const auto child = Start({"--time", "SELECT 1 AS a"}, nullptr, SIG_DFL, errors[1]);
  // Once its rows are here, the time is next.
  std::string rows;
  for (char byte; rows != "a\n-\n1\n" && ::read(child.out, &byte, 1) == 1;) rows += byte;
  CHECK(!::kill(child.id, SIGINT));
  const int status = Ended(child);
  for (const int end : {child.out, errors[0], errors[1]}) ::close(end);
  CHECK(WIFSIGNALED(status) && WTERMSIG(status) == SIGINT);
}

void InTheBackgroundItIgnoresCtrlC() {
  // The rows do not fit into the pipe, so it is at work when the signal comes.
  const auto child = Start({"SELECT range AS a FROM range(100000)"}, nullptr, SIG_IGN);
  char buffer[4096];
  auto size = ::read(child.out, buffer, sizeof(buffer));
  CHECK(size > 0);
  CHECK(!::kill(child.id, SIGINT));
  std::ptrdiff_t lines = 0;
  for (; size > 0; size = ::read(child.out, buffer, sizeof(buffer))) lines += std::count(buffer, buffer + size, '\n');
  ::close(child.out);
  const int status = Ended(child);
  CHECK(WIFEXITED(status) && !WEXITSTATUS(status) && lines == 100002);
}

void AClosedPipeEndsIt() {
  // The second one has sorted its rows on disk. What it wrote there is gone, although the signal ends it at once.
  fs::create_directory("sorted");
  for (const std::vector<std::string>& arguments :
       {std::vector<std::string>{"SELECT range AS a FROM range(1000000000000)"},
        {"--memory-limit", "16MiB", "--threads", "1", "--temp-directory", "sorted", "SELECT repeat('x', 100) || range AS t FROM range(300000) ORDER BY t DESC"}}) {
    const auto child = Start(arguments);
    char byte;
    CHECK(::read(child.out, &byte, 1) == 1);
    ::close(child.out);
    const int status = Ended(child);
    CHECK(WIFSIGNALED(status) && WTERMSIG(status) == SIGPIPE);
  }
  CHECK(fs::is_empty("sorted"));
}

void AFullDiskIsAnError() {
  if (!fs::exists("/dev/full")) return;
  int status = std::system(("\"" + program + "\" \"SELECT 1\" > /dev/full 2> error.txt").c_str());
  CHECK(WIFEXITED(status) && WEXITSTATUS(status) == 1);
  CHECK(Contents("error.txt").starts_with("cannot write the output: "));
  // Nobody can read that a time is missing, but the exit code says it.
  status = std::system(("\"" + program + "\" --time \"SELECT 1 AS a\" > out.txt 2> /dev/full").c_str());
  CHECK(WIFEXITED(status) && WEXITSTATUS(status) == 1);
  SAME(Contents("out.txt"), "a\n-\n1\n");
}

// The program once waited for ever for a pipe of its own that had got the number of the closed stream.
void AClosedStreamIsAnError() {
  const auto code = [](const std::string& rest) {
    const int status = std::system(("\"" + program + "\" " + rest).c_str());
    return WIFEXITED(status) ? WEXITSTATUS(status) : -1;
  };
  CHECK(code("\"SELECT 1\" >&- 2> error.txt") == 1);
  CHECK(Contents("error.txt").starts_with("cannot write the output: "));
  CHECK(code("--time \"SELECT 1 AS a\" > out.txt 2>&-") == 1);
  SAME(Contents("out.txt"), "a\n-\n1\n");
  CHECK(code("\"CREATE TABLE t AS SELECT 1 AS a\" >&- 2>&-") == 0);  // It has nothing to write.
#ifdef QUIXOTE_TEST_PARQUET
  // The file does not get the number of the error stream either, so the error of the second statement does not go into it.
  CHECK(code("\"COPY (SELECT 7 AS a) TO 'seven.parquet'\" \"SELECT b\" >&- 2>&-") == 1);
  SAME(Call({"SELECT a FROM 'seven.parquet'"}).out, "a\n-\n7\n");
#endif
  CHECK(code("- <&- > out.txt 2> error.txt") == 2);
  CHECK(Contents("error.txt").starts_with("cannot read the standard input: "));
  CHECK(code("\"SELECT 1 AS a\" <&- > out.txt 2>&-") == 0);
  SAME(Contents("out.txt"), "a\n-\n1\n");
}
#endif
}  // namespace

int main(int count, char** arguments) {
  if (count != 2) return 2;
  const auto path = fs::absolute(arguments[1]).make_preferred().u8string();
  program.assign(path.begin(), path.end());
  folder = fs::absolute("command-test-" + std::to_string(
#ifdef _WIN32
      1
#else
      ::getpid()
#endif
      ));
  fs::create_directory(folder);
  fs::current_path(folder);
  RUN(FormatsWriteEachType());
  RUN(WidthsComeFromTheFirstRows());
  RUN(StatementsRunInOneSession());
  RUN(EachStatementIsTimed());
  RUN(WrongCallsRunNothing());
  RUN(NothingReachesTheTerminalAsACommand());
  RUN(MemoryGoesAround());
  RUN(SanchoFindsItsFiles());
#ifdef QUIXOTE_TEST_PARQUET
  RUN(ParquetFilesAreWrittenAndRead());
#endif
#ifndef _WIN32
  RUN(CtrlCCancels());
  RUN(CtrlCEndsItBesideAReaderThatStandsStill());
  RUN(CtrlCEndsItBesideATimeThatNobodyReads());
  RUN(InTheBackgroundItIgnoresCtrlC());
  RUN(AClosedPipeEndsIt());
  RUN(AFullDiskIsAnError());
  RUN(AClosedStreamIsAnError());
#endif
  fs::current_path(folder.parent_path());
  fs::remove_all(folder);
}
