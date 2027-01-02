// SPDX-License-Identifier: MIT
#include "program.h"

#include <algorithm>
#include <atomic>
#include <charconv>
#include <cstdio>
#include <exception>
#include <filesystem>
#include <iterator>
#include <map>
#include <mutex>
#include <optional>
#include <set>
#include <thread>

#include "core.h"
#include "run.h"
#include "running.h"
#include "show.h"

namespace sqltest {
namespace {
namespace fs = std::filesystem;

constexpr const char* kUsage = R"(usage: sqltest [options] FILE[:LINE] or FOLDER ...

With a line, only the test on this line runs, after all statements before it.

  --stress          divide even a few rows among all threads, once with 2 and once with 3 of them, and once as with --order 1
  --order N         only with --stress: one thread runs all steps, in an order that N decides. Whoever wakes the others can
                    stand still then until they have gone as far as they can
  --little-memory   run each query with 256, 64, 32 and 16 KiB: it gives the right answer or says that it needs more.
                    A query below `answers with N KiB` has to answer with that, on one thread
  --threads N       threads of the engine (4)
  --memory N        only this limit, in KiB
  --small-start N   begin each query with so many KiB, and again if it needs more
  -j N              files at a time (one for each core)
  --complete        write a patch with the answers that are still missing in a file
  --list            write the tests as JSON, one in each line, and run none

tests/sql/README.md says how to write a test.
)";
constexpr std::size_t kBlocks = 10;  // Failures of a file that are shown.

struct Usage : std::runtime_error {
  using runtime_error::runtime_error;
};

struct Target {
  std::string path;
  std::size_t line = 0;
};

std::string Count(std::size_t number, const std::string& what, const std::string& more) {
  return std::to_string(number) + " " + (number == 1 ? what : more);
}

struct Command {
  std::vector<Settings> runs{};  // Of each file, one after the other.
  std::size_t jobs = std::clamp<std::size_t>(std::thread::hardware_concurrency(), 1, kMostRunning);
  bool complete = false, list = false, help = false;
  bool limits = false;  // Also run each query that has to answer with so much memory with just that.
  std::vector<Target> targets{};
  std::string name{}, mode{};  // The program, and what `runs` came from.

  Command(const std::string& program, const std::vector<std::string>& arguments) : name(program) {
    Settings settings;
    std::size_t threads = 0, order = 0;
    bool little = false;
    for (std::size_t i = 0; i < arguments.size(); ++i) {
      const auto& word = arguments[i];
      const auto number = [&] {
        const auto value = i + 1 < arguments.size() ? Number(arguments[++i]) : 0;
        if (!value) throw Usage(word + " needs a number");
        return value;
      };
      if (word == "--help" || word == "-h") help = true;
      else if (word == "--complete") complete = true;
      else if (word == "--list") list = true;
      else if (word == "-j") jobs = std::min(number(), kMostRunning);
      else if (word == "--stress") settings.stress = true;
      else if (word == "--little-memory") little = true;
      else if (word == "--threads") threads = number();
      else if (word == "--memory") settings.memory = number();
      else if (word == "--small-start") settings.small_start = number();
      else if (word == "--order") order = number();
      else if (word.starts_with("-")) throw Usage("no such option: " + word);
      else Add(word);
    }
    if (help) return;
    if (targets.empty()) throw Usage("which files?");
    if (complete && targets.size() != 1) throw Usage("--complete needs one file");
    if (list && (complete || std::ranges::any_of(targets, [](const Target& target) { return target.line; }))) throw Usage("--list needs whole files");
    if (little && settings.memory) throw Usage("--little-memory has its own limits");
    if (order && !settings.stress) throw Usage("--order needs --stress");
    if (complete && (settings.stress || little || settings.memory || settings.small_start)) throw Usage("--complete takes the answers of an ordinary run");
    for (const std::size_t memory : little ? std::vector<std::size_t>{256, 64, 32, 16} : std::vector{settings.memory})
      for (const std::size_t count : threads ? std::vector{threads} : settings.stress ? std::vector<std::size_t>{2, 3} : std::vector<std::size_t>{4}) {
        settings.memory = memory, settings.threads = count, settings.order = order;
        runs.push_back(settings);
        if (!settings.stress || threads || order || count < 3 || !ContextsCanStand()) continue;
        settings.order = 1;
        runs.push_back(settings);
      }
    limits = little && !settings.stress;
    mode = std::string(settings.stress ? " --stress" : "") + (little ? " --little-memory" : "");
  }

  // What repeats one of the runs.
  static std::string Options(const Settings& run) {
    return std::string(run.stress ? " --stress" : "") + (run.threads != 4 ? " --threads " + std::to_string(run.threads) : "") +
           (run.order ? " --order " + std::to_string(run.order) : "") +
           (run.memory ? " --memory " + std::to_string(run.memory) : "") +
           (run.small_start ? " --small-start " + std::to_string(run.small_start) : "");
  }

 private:
  void Add(const std::string& word) {
    if (fs::is_directory(word)) {
      const auto before = targets.size();
      std::set<fs::path> files;
      for (const auto& entry : fs::recursive_directory_iterator(word))
        if (entry.is_regular_file() && entry.path().filename() != "README.md") files.insert(entry.path());
      for (const auto& file : files) {
        if (file.extension() == ".parquet") continue;  // A test beside it reads it.
        if (file.extension() != ".test") throw Usage(file.generic_string() + " would never run: the name of a test ends in .test");
        targets.push_back({file.generic_string()});
      }
      if (targets.size() == before) throw Usage("no tests in " + word);
      return;
    }
    const auto colon = word.rfind(':');
    const auto line = colon == word.npos ? 0 : Number(word.substr(colon + 1));
    targets.push_back({fs::path(line ? word.substr(0, colon) : word).generic_string(), line});
    if (!fs::is_regular_file(targets.back().path)) throw Usage("no such file: " + targets.back().path);
  }
};

// For programs that compare the same tests with another engine.
std::string List(const std::string& path, const std::vector<Record>& records) {
  std::string out;
  for (const auto& record : records) {
    out += "{\"file\": " + Json(path) + ", \"line\": " + std::to_string(record.line) + ", \"loop\": " + Json(record.loop) + ", \"sql\": " + Json(record.sql) +
           ", \"duckdb_differs\": " + Json(record.duckdb_differs);
    if (!record.error_kind.empty()) out += ", \"kind\": " + Json(record.error_kind) + ", \"error\": " + Json(record.error_text);
    if (record.program) {
      out += ", \"program\": true, " + CoreAsJson(record) + ", \"files\": {";
      if (record.files)
        for (const auto& [name, text] : *record.files) out += (&name == &record.files->begin()->first ? "" : ", ") + Json(name) + ": " + Json(text);
      out += "}";
    }
    if (record.count) out += ", \"count\": " + std::to_string(*record.count);
    if (record.query) {
      if (record.same) out += ", \"same\": true";
      out += std::string(", \"rowsort\": ") + (record.rowsort ? "true" : "false") + ", \"answer\": [";
      for (const auto& row : record.expected) {
        out += (&row == record.expected.data() ? "[" : ", [");
        for (const auto& value : row) out += (&value == row.data() ? "" : ", ") + Json(value);
        out += "]";
      }
      out += "]";
    }
    out += "}\n";
  }
  return out;
}

// A patch that adds the missing answers, or a failure if a loop has several for one place.
std::string Patch(const std::string& path, const Lines& lines, const std::vector<Record>& unanswered, std::vector<Failure>& failures) {
  std::map<std::size_t, const Record*> places;
  for (const auto& record : unanswered)
    if (const auto [place, added] = places.emplace(record.answer, &record); !added && place->second->expected != record.expected)
      failures.push_back({.line = record.line, .message = "the values of the loop have different answers. Write a query for each of them",
                          .sql = record.sql, .loop = record.loop, .expected = place->second->expected, .actual = record.expected});
  auto patch = "--- a/" + path + "\n+++ b/" + path + "\n";
  std::size_t added = 0;
  for (const auto& [before, record] : places) {
    const auto answer = AlignRows(record->expected);
    const bool more = before < lines.size();
    patch += "@@ -" + std::to_string(before) + "," + std::to_string(1 + more) + " +" + std::to_string(before + added) + "," +
             std::to_string(1 + more + answer.size()) + " @@\n " + lines[before - 1] + "\n";
    for (const auto& line : answer) patch += "+" + line + "\n";
    if (more) patch += " " + lines[before] + "\n";
    added += answer.size();
  }
  return patch;
}

class Run {
 public:
  Run(const Command& command, std::ostream& out, std::ostream& errors, bool terminal)
      : command_(command), out_(out), errors_(errors), terminal_(terminal), alone_(command.targets.size() == 1) {}

  int All() {
    std::vector<std::thread> threads;
    for (std::size_t i = 1; i < std::min(command_.jobs, command_.targets.size()); ++i) threads.emplace_back([&] { Files(); });
    Files();
    for (auto& thread : threads) thread.join();
    Clear();
    if (command_.complete && !failed_) return 0;
    out_ << Count(queries_, "query", "queries") << " and " << Count(statements_, "statement", "statements") << " in "
         << Count(command_.targets.size(), "file", "files");
    if (failed_) out_ << ": " << failed_ << " failed in " << Count(failed_files_, "file", "files");
    else out_ << " passed";
    if (!command_.mode.empty()) out_ << ", with" << command_.mode;
    if (command_.runs.front().memory) out_ << ". In " << Count(command_.runs.size(), "run", "runs") << ", " << Count(spilled_, "query", "queries") << " wrote to disk and " << limited_ << " needed more memory";
    out_ << std::endl;
    return failed_ ? 1 : 0;
  }

 private:
  void Files() {
    for (std::size_t i; (i = next_++) < command_.targets.size();) File(command_.targets[i]);
  }

  void File(const Target& target) {
    Result result;
    std::string patch, options;
    std::optional<Running> running(std::in_place, target.path.c_str());
    if (alone_ && !terminal_ && !command_.complete) out_ << target.path << ":" << std::flush;
    try {
      const auto lines = ReadLines(target.path);
      auto records = Choose(lines, target.line);
      const auto at = [&](std::size_t line) {
        running->At(line);
        At(line);
      };
      result.failures = AnswerPlainly(records, at);
      std::set<std::size_t> limits;
      if (command_.limits && result.failures.empty())
        for (const auto& record : records)
          if (record.limit) limits.insert(record.limit);
      for (const auto limit : limits) {
        auto chosen = records;
        std::erase_if(chosen, [&](const Record& record) { return record.query && record.limit != limit; });
        const Settings run{.threads = 1, .memory = limit};
        result = RunTests(std::move(chosen), lines.size(), run, at);
        options = Command::Options(run);
        if (!result.failures.empty()) break;
        result = {};  // The numbers at the end are those of the other runs.
      }
      for (const auto& run : command_.runs) {
        if (!result.failures.empty()) break;
        const auto spilled = result.spilled, limited = result.limited;
        result = RunTests(records, lines.size(), run, at);
        result.spilled += spilled, result.limited += limited;
        options = Command::Options(run);  // After a failure, the other runs would mostly show the same.
      }
      if (command_.complete && result.failures.size() == result.unanswered.size()) {
        if (result.unanswered.empty()) throw FormatError(1, "no answer is missing");
        result.failures.clear();
        patch = Patch(target.path, lines, result.unanswered, result.failures);
      }
    } catch (const FormatError& error) {
      result.failures.push_back({.line = error.line, .message = error.what()});
    } catch (const std::exception& error) {
      result.failures.push_back({.line = target.line ? target.line : 1, .message = std::string("the test program failed: ") + error.what()});
    }
    running.reset();
    const std::lock_guard lock(mutex_);
    ++ended_;
    Clear();
    if (alone_ && !terminal_ && !command_.complete) out_ << "\n";
    queries_ += result.queries, statements_ += result.statements, failed_ += result.failures.size(), failed_files_ += !result.failures.empty();
    spilled_ += result.spilled, limited_ += result.limited;
    for (std::size_t i = 0; i < std::min(result.failures.size(), kBlocks); ++i) {
      const auto place = target.path + ":" + std::to_string(result.failures[i].line);
      if (!options.empty()) result.failures[i].message += " (with" + options + ")";
      out_ << (i ? "" : "\n") << Show(place, result.failures[i], command_.name + options + " " + place, terminal_);
    }
    if (result.failures.size() > kBlocks) out_ << "... and " << result.failures.size() - kBlocks << " more in " << target.path << "\n\n";
    if (!patch.empty() && result.failures.empty()) {
      out_ << patch;
      errors_ << "This is what the engine answers, right or wrong. Check each row before you apply the patch with `git apply`.\n";
    }
    if (terminal_ && !command_.complete) Status();
    out_ << std::flush;
  }

  void At(std::size_t line) {
    if (command_.complete || (!terminal_ && !alone_)) return;
    const std::lock_guard lock(mutex_);
    if (terminal_) Status();
    else out_ << " " << line;
    out_ << std::flush;
  }
  // The test that takes the longest is the one that hangs, if one does.
  void Status() {
    if (NamedRunning()) return;
    Clear();
    if (!alone_) out_ << ended_ << " of " << command_.targets.size() << " files";
    if (const auto longest = LongestRunning(); !longest.empty()) out_ << (alone_ ? "" : ", ") << longest;
  }
  void Clear() {
    if (terminal_) out_ << "\r\x1b[K";
  }

  const Command& command_;
  std::ostream &out_, &errors_;
  const bool terminal_, alone_;
  std::mutex mutex_;
  std::atomic<std::size_t> next_ = 0;
  std::size_t ended_ = 0, queries_ = 0, statements_ = 0, failed_ = 0, failed_files_ = 0, spilled_ = 0, limited_ = 0;
};
}  // namespace

int Program(const std::string& name, const std::vector<std::string>& arguments, std::ostream& out, std::ostream& errors, bool terminal) {
  try {
    const Command command(name, arguments);
    if (command.help) {
      out << kUsage;
      return 0;
    }
    if (command.list) {
      for (const auto& target : command.targets) {
        try {
          out << List(target.path, Parse(ReadLines(target.path)));
        } catch (const FormatError& error) {
          errors << target.path << ":" << error.line << "  " << error.what() << "\n";
          return 1;
        }
      }
      return 0;
    }
    return Run(command, out, errors, terminal).All();
  } catch (const Usage& error) {
    errors << "sqltest: " << error.what() << "\n\n" << kUsage;
    return 2;
  }
}
}  // namespace sqltest
