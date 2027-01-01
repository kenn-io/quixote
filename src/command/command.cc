// SPDX-License-Identifier: MIT
#include "command/command.h"

#include <algorithm>
#include <cerrno>
#include <charconv>
#include <cstdint>
#include <cstdio>
#include <cstring>
#include <exception>
#include <filesystem>
#include <limits>
#include <map>
#include <optional>
#include <stdexcept>
#include <string>
#include <string_view>
#include <utility>
#include <variant>
#include <vector>

#include "command/cells.h"
#include "command/interrupt.h"
#include "command/print.h"
#include "path_text.h"
#include "quixote/error.h"
#include "quixote/interchange.h"
#include "quixote/query.h"
#include "quixote/runtime.h"
#include "quixote/sql.h"
#include "sql/ast.h"
#ifdef QUIXOTE_COMMAND_PARQUET
#include "quixote/parquet.h"
#endif
#ifdef QUIXOTE_COMMAND_VORTEX
#include "quixote/vortex.h"
#endif

#ifdef _WIN32
#include <fcntl.h>
#include <io.h>
#include <windows.h>
#else
#include <unistd.h>
#endif

namespace quixote::command {
namespace {
constexpr const char* kHelp = R"(Runs SQL over Parquet files, and programs in Sancho.

  quixote "SELECT count(*) FROM 'trips/*.parquet'"
  quixote report.sql
  quixote < report.sql
  quixote "CREATE VIEW trades AS SELECT * FROM 'trades.parquet'" bars.sancho

An argument that ends in .sql or .sancho is a file, `-` is the standard input, and all others are SQL. They run one
after the other, in one session. The first error ends the program.

  --format table|csv|jsonl   How to write the rows. The default is table, also if another program reads them. For a
                             program, take jsonl, which writes one JSON object for each row:
                               quixote --format jsonl "SELECT 1 AS a, 'x' AS b"   writes   {"a": 1, "b": "x"}
  --threads N                How many threads to use. By default one for each processor.
  --memory-limit SIZE        The most memory for all, such as 500MiB or 4GiB. By default 80 % of that of the machine.
  --temp-directory FOLDER    Write here what does not fit into the memory, and remove it again.
  --sancho                   The standard input is a program in Sancho, and so is an argument that is no file.
  --version                  Say which version this is.
  --help                     Say this.

Rows go to the standard output, and errors to the error stream. The exit code is 0 if all went well, 1 if something
failed, and 2 if the program was called in a wrong way. The guide is at https://quixote.sh.
)";

// The program was called in a wrong way.
struct UsageError : std::runtime_error {
  using runtime_error::runtime_error;
};
// Nobody reads the output any more, as with `quixote ... | head`. That is no error.
struct OutputClosed {};
struct Interrupted {};

struct Input {
  std::string name;  // Of the file, for errors. Empty for an argument.
  std::string text;
  bool sancho = false;
};

struct Options {
  Format format = Format::Table;
  std::optional<std::size_t> threads;
  std::optional<uint64_t> memory_limit;
  std::string temp_directory;
  bool sancho = false, help = false, version = false;
  std::vector<std::string> inputs;
};

std::optional<uint64_t> Number(std::string_view text, std::string_view* rest = nullptr) {
  uint64_t value = 0;
  const auto [end, error] = std::from_chars(text.data(), text.data() + text.size(), value);
  if (error != std::errc{}) return std::nullopt;
  const std::string_view left(end, static_cast<std::size_t>(text.data() + text.size() - end));
  if (rest) *rest = left;
  else if (!left.empty()) return std::nullopt;
  return value;
}

uint64_t Bytes(const std::string& option, const std::string& text) {
  std::string_view unit;
  const auto value = Number(text, &unit);
  if (unit.starts_with(' ')) unit.remove_prefix(1);
  const int shift = unit == "KiB" ? 10 : unit == "MiB" ? 20 : unit == "GiB" ? 30 : 0;
  if (!value || !*value || !shift || *value > std::numeric_limits<uint64_t>::max() >> shift)
    throw UsageError(option + " needs a size such as 500MiB or 4GiB, and not " + text);
  return *value << shift;
}

Options Read(int count, const char* const* arguments) {
  Options options;
  bool only_inputs = false;
  for (int i = 1; i < count; ++i) {
    std::string argument = arguments[i];
    if (only_inputs || argument == "-" || !argument.starts_with("--")) {
      if (!only_inputs && argument.size() == 2 && argument[0] == '-' && argument != "-h") throw UsageError("there is no option " + argument);
      if (!only_inputs && argument == "-h") options.help = true;
      else options.inputs.push_back(std::move(argument));
      continue;
    }
    if (argument == "--") {
      only_inputs = true;
      continue;
    }
    std::optional<std::string> value;
    if (const auto equals = argument.find('='); equals != argument.npos) value = argument.substr(equals + 1), argument.resize(equals);
    const auto flag = [&](bool& target) {
      if (value) throw UsageError(argument + " takes no value");
      target = true;
    };
    const auto needed = [&]() -> const std::string& {
      if (!value) {
        if (++i >= count) throw UsageError(argument + " needs a value");
        value = arguments[i];
      }
      return *value;
    };
    if (argument == "--help") flag(options.help);
    else if (argument == "--version") flag(options.version);
    else if (argument == "--sancho") flag(options.sancho);
    else if (argument == "--format") {
      const auto& name = needed();
      if (name == "table") options.format = Format::Table;
      else if (name == "csv") options.format = Format::Csv;
      else if (name == "jsonl") options.format = Format::JsonLines;
      else throw UsageError("--format is table, csv or jsonl, and not " + name);
    } else if (argument == "--threads") {
      const auto threads = Number(needed());
      if (!threads || !*threads) throw UsageError("--threads needs a number from 1, and not " + *value);
      options.threads = *threads;
    } else if (argument == "--memory-limit") options.memory_limit = Bytes(argument, needed());
    else if (argument == "--temp-directory") options.temp_directory = needed();
    else throw UsageError("there is no option " + argument);
  }
  return options;
}

std::string ReadAll(std::FILE* file, const std::string& name) {
  std::string text;
  char buffer[1 << 16];
  for (std::size_t read; (read = std::fread(buffer, 1, sizeof(buffer), file)) > 0;) text.append(buffer, read);
  if (std::ferror(file)) throw UsageError("cannot read " + name + ": " + std::strerror(errno));
  if (text.starts_with("\xEF\xBB\xBF")) text.erase(0, 3);  // Some editors on Windows begin a file with this.
  return text;
}

std::string ReadFile(const std::filesystem::path& path, const std::string& name) {
#ifdef _WIN32
  std::FILE* const file = _wfopen(path.c_str(), L"rb");
#else
  std::FILE* const file = std::fopen(path.c_str(), "rb");
#endif
  if (!file) throw UsageError("cannot open " + name + ": " + std::strerror(errno));
  struct Close {
    std::FILE* file;
    ~Close() { std::fclose(file); }
  } close{file};
  return ReadAll(file, name);
}

bool IsTerminal(std::FILE* file) {
#ifdef _WIN32
  return _isatty(_fileno(file));
#else
  return ::isatty(::fileno(file));
#endif
}

void Write(std::string_view text) {
  if (text.empty() || (std::fwrite(text.data(), 1, text.size(), stdout) == text.size() && !std::fflush(stdout))) return;
#ifdef _WIN32
  if (errno == EPIPE || errno == EINVAL) throw OutputClosed{};
#else
  if (errno == EPIPE) throw OutputClosed{};
#endif
  throw std::runtime_error(std::string("cannot write the output: ") + std::strerror(errno));
}

// Runs the inputs of one call.
class Runner {
 public:
  Runner(const Runtime& runtime, Session& session, Format format) : runtime_(runtime), session_(session), interrupt_(session), format_(format) {}

  void Sql(const std::string& text) {
    const std::map<std::string, Query> tables;
    for (const auto& statement : sql::ParseScript(text)) {
      Check();
      const bool plan = std::holds_alternative<sql::ExplainAst>(statement.body);
      if (sql::ProducesRows(statement)) {
        Print(sql::PlanStatement(session_, statement, tables).Stream(Most(true)), plan);
      } else {
        // A file takes the rows as they come. All others can keep some, and then go on with another query.
        const auto most = Most(std::holds_alternative<sql::CopyAst>(statement.body));
        const auto result = sql::ExecuteStatement(session_, statement, tables, most, {}, [&] { return interrupt_.happened(); });
        if (result.table) Print(session_.FromTable(*result.table).Stream(Most(true)), plan);
      }
    }
  }

  void Sancho(const std::string& text, const std::map<std::string, std::string>& files) {
    Check();
    Print(session_.Sancho(text, {}, {}, files).Stream(Most(true)), false);
  }

  void Check() {
    if (interrupt_.happened()) throw Interrupted{};
  }

 private:
  // There is one query at a time, so it can have nearly all that the tables of the session leave, or half of it if it is not alone.
  ExecutionOptions Most(bool alone) const {
    const auto held = runtime_.stats().held_bytes, limit = runtime_.memory_limit(), left = limit - std::min(held, limit);
    return {.memory_limit = std::max<uint64_t>(alone ? left - left / 8 : left / 2, 1)};
  }

  void Print(ResultStream rows, bool plan) {
    // A Ctrl-C while the query was planned did not find it.
    if (interrupt_.happened()) session_.Cancel();
    Owned<ArrowArrayStream> stream;
    ExportStream(std::move(rows), &stream);
    const auto check = [&](int error) {
      if (!error) return;
      Check();
      const char* const message = stream.get_last_error(&stream);
      throw EngineError(error == ENOMEM ? ErrorCode::ResourceLimit : ErrorCode::Invalid, message ? message : "the query failed");
    };
    Owned<ArrowSchema> schema;
    check(stream.get_schema(&stream, &schema));
    // A plan is a text with many lines, which a person wants to read as it is.
    const bool as_text = plan && format_ == Format::Table;
    const auto printer = as_text ? nullptr : MakePrinter(format_, schema);
    std::string out;
    if (std::exchange(printed_, true) && format_ != Format::JsonLines) out = "\n";
    for (;;) {
      Owned<ArrowArray> batch;
      check(stream.get_next(&stream, &batch));
      if (!batch.release) break;
      if (printer) printer->Rows(out, schema, batch);
      else
        for (int64_t i = 0; i < batch.length; ++i)
          out += CellText(*schema.children[0], *batch.children[0], i + batch.offset, [](std::string_view text, bool) { return Visible(text, true); }) + "\n";
      Write(out);
      out.clear();
    }
    if (printer) printer->End(out);
    Write(out);
  }

  const Runtime& runtime_;
  Session& session_;
  Interrupt interrupt_;
  const Format format_;
  bool printed_ = false;
};

// The texts of all files that a program in Sancho can use, by the names that it has for them. They are relative to its folder, also in a
// file that uses another one. Something that only looks like such a name does no harm.
void FindUsed(const std::string& text, const std::filesystem::path& folder, std::map<std::string, std::string>& files) {
  for (std::size_t at = 0; (at = text.find("from", at)) != text.npos;) {
    at += 4;
    const auto quote = text.find_first_not_of(" \t", at);
    if (quote == text.npos || text[quote] != '"') continue;
    const auto end = text.find_first_of("\"\n", quote + 1);
    if (end == text.npos || text[end] != '"') continue;
    const auto name = text.substr(quote + 1, end - quote - 1);
    const auto path = folder / detail::PathFromText(name);
    std::error_code error;
    if (files.contains(name) || !std::filesystem::is_regular_file(path, error)) continue;
    FindUsed(files[name] = ReadFile(path, name), folder, files);
  }
}

// What the engine says is for somebody who writes a program with it. Here there are options for that.
std::string Advice(const EngineError& error, bool has_folder) {
  std::string text = error.what();
  if (error.code() != ErrorCode::ResourceLimit) return text;
  constexpr std::string_view other = "; pass a larger memory_limit or use stream()";
  if (const auto at = text.find(other); at != text.npos) text.erase(at, other.size());
  return text + (has_folder ? "\nGive it more memory with --memory-limit."
                            : "\nGive it more memory with --memory-limit, or a folder for what does not fit with --temp-directory.");
}

int Run(int count, const char* const* arguments) {
  const auto options = Read(count, arguments);
  if (options.help) return Write(kHelp), 0;
  if (options.version) return Write("quixote " QUIXOTE_COMMAND_VERSION "\n"), 0;

  // All inputs are read before the first one runs, so that a wrong name changes nothing.
  std::vector<Input> inputs;
  const auto standard = [&] { inputs.push_back({"", ReadAll(stdin, "the standard input"), options.sancho}); };
  if (options.inputs.empty()) {
    if (IsTerminal(stdin)) return Write(kHelp), 0;
    standard();
  }
  std::map<std::string, std::string> files;
  for (const auto& input : options.inputs) {
    const bool sancho = input.ends_with(".sancho");
    if (input == "-") standard();
    else if (sancho || input.ends_with(".sql")) {
      const auto path = detail::PathFromText(input);
      inputs.push_back({input, ReadFile(path, input), sancho});
      if (sancho) FindUsed(inputs.back().text, path.parent_path(), files);
    } else inputs.push_back({"", input, options.sancho});
  }

  auto settings = RuntimeOptions::HostDefaults();
  if (options.threads) settings.cpu_threads = *options.threads, settings.io_threads = RuntimeOptions::DefaultIoThreads(*options.threads);
  if (options.memory_limit) settings.memory_limit = *options.memory_limit;
  if (!options.temp_directory.empty()) {
    settings.spill_directory = detail::PathFromText(options.temp_directory);
    settings.max_spill_bytes = std::numeric_limits<int64_t>::max();
  }
  const auto runtime = Runtime::Make(settings);
  Session session(runtime);
#ifdef QUIXOTE_COMMAND_PARQUET
  EnableParquetSql(session);
#endif
#ifdef QUIXOTE_COMMAND_VORTEX
  EnableVortexSql(session);
#endif
  Runner runner(*runtime, session, options.format);
  for (const auto& input : inputs) {
    try {
      if (input.sancho) runner.Sancho(input.text, files);
      else runner.Sql(input.text);
    } catch (const std::exception& error) {
      // Whatever it says, it was the Ctrl-C.
      runner.Check();
      const auto* const engine = dynamic_cast<const EngineError*>(&error);
      throw std::runtime_error((input.name.empty() ? "" : input.name + ": ") + (engine ? Advice(*engine, !options.temp_directory.empty()) : error.what()));
    }
  }
  runner.Check();
  return 0;
}
}  // namespace

int Main(int count, const char* const* arguments) noexcept {
#ifdef _WIN32
  SetConsoleOutputCP(CP_UTF8);
  _setmode(_fileno(stdin), _O_BINARY);
  _setmode(_fileno(stdout), _O_BINARY);
#endif
  const auto fail = [](const char* message, int code) {
    std::fprintf(stderr, "%s\n", Visible(message, true).c_str());
    return code;
  };
  try {
    return Run(count, arguments);
  } catch (const UsageError& error) {
    return fail((std::string(error.what()) + "\nSee quixote --help").c_str(), 2);
  } catch (const OutputClosed&) {
    return 1;
  } catch (const Interrupted&) {
    return kInterrupted;
  } catch (const std::exception& error) {
    return fail(error.what(), 1);
  } catch (...) {
    return fail("the program ended for an unknown reason", 1);
  }
}
}  // namespace quixote::command
