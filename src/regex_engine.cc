// SPDX-License-Identifier: MIT
#include "regex_engine.h"
#include "quixote/error.h"
#include "memory.h"
#include "string_ops.h"
#include "utf8_check.h"
#include <algorithm>
#include <bit>
#include <cstring>
#if defined(__SSE2__)
#include <emmintrin.h>
#endif

namespace quixote::detail {
namespace {
constexpr int end_rune = 0x110000;
constexpr size_t missing = std::string_view::npos;
constexpr int max_program = 4096, max_repeat = 1000, max_depth = 64;

[[noreturn]] void Invalid(std::string_view reason) {
  throw EngineError(ErrorCode::Invalid, "invalid regular expression: " + std::string(reason));
}

struct Rune { int value; size_t width; };
Rune Decode(std::string_view s, size_t pos) {
  if (pos == s.size()) return {end_rune, 0};
  const auto c = static_cast<unsigned char>(s[pos]);
  if (c < 128) return {c, 1};
  const unsigned n = c >= 0xf0 ? 4 : c >= 0xe0 ? 3 : 2;
  int value = c & (0x7f >> n);
  if (c < 0xc2 || c > 0xf4 || n > s.size() - pos) return {-1, 1};
  for (unsigned i = 1; i < n; ++i) {
    const auto byte = static_cast<unsigned char>(s[pos + i]);
    if ((byte & 0xc0) != 0x80) return {-1, 1};
    value = (value << 6) | (byte & 63);
  }
  if ((n == 3 && value < 0x800) || (n == 4 && value < 0x10000) ||
      (value >= 0xd800 && value <= 0xdfff) || value >= end_rune) return {-1, 1};
  return {value, n};
}

struct Range { int lo, hi; };
using Ranges = std::vector<Range>;
void Normalize(Ranges& ranges) {
  std::ranges::sort(ranges, {}, &Range::lo);
  size_t kept = 0;
  for (auto r : ranges) {
    if (kept && r.lo <= ranges[kept-1].hi + 1)
      ranges[kept-1].hi = std::max(ranges[kept-1].hi, r.hi);
    else ranges[kept++] = r;
  }
  ranges.resize(kept);
}
bool Contains(const Ranges& ranges, int c) {
  auto it = std::ranges::lower_bound(ranges, c, {}, &Range::hi);
  return it != ranges.end() && c >= it->lo;
}
Ranges Complement(const Ranges& ranges) {
  Ranges result;
  int start = 0;
  for (auto [lo, hi] : ranges) {
    if (lo > start) result.push_back({start, lo-1});
    start = hi + 1;
  }
  if (start < end_rune) result.push_back({start, end_rune-1});
  return result;
}
void Fold(Ranges& set) {
  static constexpr struct { int first, last, step, delta; } folds[] = {
#include "regex_casefold.inc"
  };
  // Close the set over simple folds, including classes with three or four members.
  for (bool inverse : {false, true}) {
    Ranges added;
    for (auto [first, last, step, delta] : folds) {
      for (int c = first; c <= last; c += step) {
        const int from = inverse ? c+delta : c, to = inverse ? c : c+delta;
        if (Contains(set, from)) added.push_back({to, to});
      }
    }
    set.insert(set.end(), added.begin(), added.end());
    Normalize(set);
  }
}

enum class Code { Consume, Split, Save, Begin, End, Word, Accept };
struct Inst { Code code; int out, arg; bool disjoint = false; };
struct Piece { int group; std::string literal; };
enum class Kind { Symbol, Begin, End, Word, Seq, Alt, Group, Repeat };
struct Node {
  Kind kind;
  int arg = 0, min = 0, max = 0;
  bool lazy = false, nullable = false;
  std::vector<int> children;
};
// The characters of \w. All others end a word, also letters that are not ASCII.
bool IsWordCharacter(int c) {
  return (c >= '0' && c <= '9') || (c >= 'A' && c <= 'Z') || c == '_' || (c >= 'a' && c <= 'z');
}
struct Flags { bool fold = false, dotall = false, multiline = false; };
struct SymbolSet {
  std::array<uint64_t, 2> ascii{0, 0};
  Ranges ranges;
  int excluded_ascii = -1;
  bool all_non_ascii = false;
  bool matches(int c) const noexcept {
    if (static_cast<unsigned>(c) < 128)
      return (ascii[c >> 6] >> (c & 63)) & 1;
    return Contains(ranges, c);
  }
  bool matches_ascii(unsigned char c) const noexcept {
    return (ascii[c >> 6] >> (c & 63)) & 1;
  }
  [[gnu::always_inline]] bool Consume(std::string_view text, size_t& pos) const {
    if (pos == text.size()) return false;
    const auto byte = static_cast<unsigned char>(text[pos]);
    if (byte < 128) {
      if (!matches_ascii(byte)) return false;
      ++pos;
    } else if (all_non_ascii && byte >= 0xc2 && byte <= 0xdf) {
      // A two-byte rune needs only a valid lead and one continuation.
      if (pos + 1 == text.size() || (text[pos + 1] & 0xc0) != 0x80) return false;
      pos += 2;
    } else {
      const auto [c, width] = Decode(text, pos);
      if (c < 0 || (!all_non_ascii && !Contains(ranges, c))) return false;
      pos += width;
    }
    return true;
  }
  size_t ConsumeRun(std::string_view text, size_t pos) const { return Run<false>(text, pos); }
  // Whether a run from here on ends with the text.
  bool ConsumesRest(std::string_view text, size_t pos, int blocks_from) const {
    return Run<true>(text, pos, blocks_from) == text.size();
  }

 private:
  // The end of the run. If only a run up to the end of the text is of use, `rest`, it may return any other place.
  template <bool rest>
  size_t Run(std::string_view text, size_t pos, [[maybe_unused]] int blocks_from = 0) const {
    // The first few characters that are not ASCII are decoded one by one. For more of them it pays to look at whole
    // blocks, but these cannot tell one such character from another. Zero stands for never.
    [[maybe_unused]] int until_blocks = rest && all_non_ascii && excluded_ascii > 0 ? blocks_from : 0;
    [[maybe_unused]] const auto blocks_begin = [&] { return until_blocks && !--until_blocks; };
    [[maybe_unused]] const auto check_blocks = [&] {
      return ValidUtf8Without(static_cast<uint8_t>(excluded_ascii), reinterpret_cast<const uint8_t*>(text.data()), pos, text.size())
          ? text.size() : pos;
    };
    if (excluded_ascii >= 0 && std::endian::native == std::endian::little) {
      // For a class like [^/] or dot, skip whole words until a delimiter
      // or a high bit. Decode non-ASCII input normally, including bad UTF-8.
#if defined(__SSE2__)
      if (text.size() >= 16) {
        const auto needle = _mm_set1_epi8(static_cast<char>(excluded_ascii));
        const auto stops = [&](size_t at) {
          const auto block = _mm_loadu_si128(reinterpret_cast<const __m128i*>(text.data() + at));
          return static_cast<unsigned>(_mm_movemask_epi8(_mm_or_si128(block, _mm_cmpeq_epi8(block, needle))));
        };
        const size_t last = text.size() - 16;
        while (pos < text.size()) {
          unsigned mask;
          if (pos <= last) {
            mask = stops(pos);
            if (!mask) { pos += 16; continue; }
          } else {
            // The last load can overlap a prior match or the prefix.
            // Ignore all bytes before the current rune.
            mask = stops(last) >> (pos - last);
            if (!mask) return text.size();
          }
          pos += std::countr_zero(mask);
          if (text[pos] == excluded_ascii) return pos;
          do {
            if constexpr (rest) if (blocks_begin()) return check_blocks();
            if (!Consume(text, pos)) return pos;
          } while (pos < text.size() && static_cast<unsigned char>(text[pos]) >= 128);
        }
        return pos;
      }
#endif
      constexpr uint64_t ones = 0x0101010101010101;
      const uint64_t delimiter = ones * excluded_ascii;
      while (text.size() - pos >= 8) {
        uint64_t word;
        std::memcpy(&word, text.data() + pos, sizeof(word));
        const auto diff = word ^ delimiter;
        // Subtracting one flags the first zero byte in the XOR. A borrow
        // can set later bits, so use only the first stop in memory order.
        const auto stops = (word | ((diff - ones) & ~diff)) & (ones << 7);
        pos += std::countr_zero(stops) / 8;
        if (!stops) continue;
        if constexpr (rest) if (static_cast<unsigned char>(text[pos]) >= 128 && blocks_begin()) return check_blocks();
        if (!Consume(text, pos)) return pos;
      }
    }
    while (Consume(text, pos)) {}
    return pos;
  }
};
SymbolSet MakeSymbolSet(Ranges ranges) {
  SymbolSet set;
  set.ranges = std::move(ranges);
  set.all_non_ascii = !set.ranges.empty() && set.ranges.back().lo <= 128 &&
                      set.ranges.back().hi == end_rune - 1;
  for (auto [lo, hi] : set.ranges) {
    if (lo >= 128) break;
    const int stop = std::min(hi, 127);
    for (int c = lo; c <= stop; ++c) set.ascii[c >> 6] |= uint64_t{1} << (c & 63);
  }
  if (std::popcount(set.ascii[0]) + std::popcount(set.ascii[1]) == 127)
    set.excluded_ascii = set.ascii[0] == UINT64_MAX ? 64 + std::countr_one(set.ascii[1])
                                                   : std::countr_one(set.ascii[0]);
  return set;
}

// An anchored sequence of literals, one nonempty delimited field and a
// repeated character class up to the end of the input.
struct DelimitedCapture {
  struct Prefix { std::string optional, required; };
  std::vector<Prefix> prefixes;
  std::string field_prefix;
  int field, tail;
  char delimiter;
};
}

// Characters that no part of the pattern tells apart are one class.
struct CharacterClasses {
  int count = 0, newline = 0, invalid = 0;
  std::array<uint8_t, 256> bytes;  // From 128 on, one class that no character has.
  std::vector<int> starts;  // Where the runs of other characters begin, with the class of each.
  std::vector<uint8_t> classes;
  std::vector<int> example;  // One character of each class.
  int Of(int c) const {
    if (c < 0) return invalid;
    return c < 128 ? bytes[c] : classes[std::ranges::upper_bound(starts, c) - starts.begin() - 1];
  }
};

struct RegexProgram {
  // Unset if there would be too many. RegexStates needs them.
  std::optional<CharacterClasses> classes;
  // All matches begin with this. Only set if the pattern has no anchor for a beginning.
  std::string search_prefix;
  bool has_begin = false, has_line_begin = false, has_word = false;
  int start = 0;
  int prefix_pc = 0;
  size_t num_slots = 2;
  bool anchored_begin = false;
  std::string anchored_prefix;
  MatchBeginning beginning;
  std::optional<unsigned char> first_byte;
  // The bytes that can begin a match. Unset if a match can be empty.
  std::optional<std::array<bool, 256>> first_bytes;
  std::optional<DelimitedCapture> delimited;
  // The first character that is not ASCII from which on whole blocks are checked, counted from one, or zero for never.
  int blocks_from = 0;
  std::vector<Inst> code;
  std::vector<SymbolSet> symbols;
  // >= 0: disjoint ASCII exit Consume pc; -1: End(0) tail loop; -2: not a fast loop.
  std::vector<int> ascii_loop_exit;
  std::vector<Piece> rewrite;
  std::vector<std::vector<int>> epsilon_parents;
};

namespace {
class Compiler {
 public:
  Compiler(std::string_view pattern, RegexProgram& program) : s_(pattern), program_(program) {}
  void Run(std::optional<std::string_view> replacement) {
    if (s_.size() > 16384) Invalid("pattern exceeds 16384 bytes");
    Flags flags;
    int root = Alternation(flags, 0);
    if (!s_.empty()) Invalid("unexpected closing parenthesis");
    int accept = Emit(Code::Accept, -1);
    program_.start = Compile(root, accept);
    program_.num_slots = std::min<size_t>(20, 2 * static_cast<size_t>(groups_ + 1));
    int pc = program_.start;
    while (program_.code[pc].code == Code::Save) pc = program_.code[pc].out;
    if (program_.code[pc].code == Code::Begin && program_.code[pc].arg == 0) {
      program_.anchored_begin = true;
      int p = program_.code[pc].out;
      program_.anchored_prefix = LiteralRun(p);
      if (!program_.anchored_prefix.empty()) program_.prefix_pc = p;
    }
    while (program_.code[pc].code == Code::Save || program_.code[pc].code == Code::Begin || program_.code[pc].code == Code::Word)
      pc = program_.code[pc].out;
    auto inst = program_.code[pc];
    if (inst.code == Code::Consume) {
      const auto& ranges = program_.symbols[inst.arg].ranges;
      if (ranges.size() == 1 && ranges[0].lo == ranges[0].hi) {
        const auto c = ranges[0].lo;
        program_.first_byte = c < 128 ? c : c < 0x800 ? 0xc0 | (c >> 6) :
                              c < 0x10000 ? 0xe0 | (c >> 12) : 0xf0 | (c >> 18);
      }
    }
    if (!program_.first_byte) program_.first_bytes = FirstBytes();
    for (const auto& inst : program_.code) {
      program_.has_word |= inst.code == Code::Word;
      if (inst.code != Code::Begin) continue;
      program_.has_begin = true;
      program_.has_line_begin |= inst.arg != 0;
    }
    if (!program_.has_begin) program_.search_prefix = LiteralRun(pc);
    program_.classes = Classes();
    // A preferred branch can commit when the alternative cannot consume
    // the same character. The ordered matcher can also skip ASCII-only
    // runs when the alternatives overlap outside ASCII.
    program_.ascii_loop_exit.assign(program_.code.size(), -2);
    for (int i = 0; i < static_cast<int>(program_.code.size()); ++i) {
      auto& split = program_.code[i];
      if (split.code != Code::Split) continue;
      const auto take = program_.code[split.out];
      if (take.code != Code::Consume) continue;
      int exit = split.arg;
      while (program_.code[exit].code == Code::Save)
        exit = program_.code[exit].out;
      const auto exit_inst = program_.code[exit];
      if (exit_inst.code == Code::End && exit_inst.arg == 0) {
        split.disjoint = true;
        if (take.out == i) program_.ascii_loop_exit[split.out] = -1;
      } else if (exit_inst.code == Code::Consume) {
        const auto& a = program_.symbols[take.arg];
        const auto& b = program_.symbols[exit_inst.arg];
        if ((a.ascii[0] & b.ascii[0]) || (a.ascii[1] & b.ascii[1])) continue;
        if (take.out == i) program_.ascii_loop_exit[split.out] = exit;
        split.disjoint = a.ranges.empty() || a.ranges.back().hi < 128 ||
                         b.ranges.empty() || b.ranges.back().hi < 128;
      }
    }
    if (!program_.anchored_prefix.empty() && program_.code[program_.start].code == Code::Begin)
      program_.delimited = CompileDelimited();
    if (replacement) {
      Rewrite(*replacement);
      program_.epsilon_parents.resize(program_.code.size());
      for (int i = 0; i < static_cast<int>(program_.code.size()); ++i) {
        const auto inst = program_.code[i];
        if (inst.code == Code::Consume || inst.code == Code::Accept) continue;
        program_.epsilon_parents[inst.out].push_back(i);
        if (inst.code == Code::Split) program_.epsilon_parents[inst.arg].push_back(i);
      }
    }
  }
 private:
  std::optional<CharacterClasses> Classes() const {
    const auto& symbols = program_.symbols;
    std::vector<int> starts{0, '\n', '\n' + 1, 128};
    if (program_.has_word) {
      for (int c = 1; c < 128; ++c)
        if (IsWordCharacter(c) != IsWordCharacter(c - 1)) starts.push_back(c);
    }
    for (const auto& symbol : symbols) {
      for (auto [lo, hi] : symbol.ranges) {
        starts.push_back(lo);
        if (hi + 1 < end_rune) starts.push_back(hi + 1);
      }
    }
    std::ranges::sort(starts);
    starts.erase(std::unique(starts.begin(), starts.end()), starts.end());
    if (starts.size() * (symbols.size() + 1) > 65536) return {};
    CharacterClasses result;
    std::map<std::vector<bool>, int> classes;
    for (size_t i = 0; i < starts.size(); ++i) {
      const int c = starts[i];
      std::vector<bool> matches(symbols.size() + 2);
      for (size_t s = 0; s < symbols.size(); ++s) matches[s] = symbols[s].matches(c);
      matches[symbols.size()] = c == '\n';
      matches.back() = program_.has_word && IsWordCharacter(c);
      const auto [found, added] = classes.emplace(std::move(matches), static_cast<int>(classes.size()));
      if (added) result.example.push_back(c);
      if (classes.size() > 250) return {};
      if (c == '\n') result.newline = found->second;
      if (c >= 128) {
        result.starts.push_back(c);
        result.classes.push_back(static_cast<uint8_t>(found->second));
        continue;
      }
      for (int end = starts[i + 1], b = c; b < end; ++b) result.bytes[b] = static_cast<uint8_t>(found->second);
    }
    result.invalid = static_cast<int>(result.example.size());
    result.example.push_back(-1);
    result.count = result.invalid + 1;
    std::fill(result.bytes.begin() + 128, result.bytes.end(), static_cast<uint8_t>(result.count + 1));
    return result;
  }

  std::optional<std::array<bool, 256>> FirstBytes() const {
    std::array<bool, 256> bytes{};
    std::vector<bool> seen(program_.code.size());
    std::vector<int> stack{program_.start};
    while (!stack.empty()) {
      const int pc = stack.back();
      stack.pop_back();
      if (seen[pc]) continue;
      seen[pc] = true;
      const auto& inst = program_.code[pc];
      if (inst.code == Code::Accept) return {};
      if (inst.code == Code::Consume) {
        const auto& symbol = program_.symbols[inst.arg];
        for (int c = 0; c < 128; ++c) bytes[c] |= symbol.matches_ascii(static_cast<unsigned char>(c));
        // Any other character starts with a byte that is not ASCII.
        if (!symbol.ranges.empty() && symbol.ranges.back().hi >= 128) std::fill(bytes.begin() + 128, bytes.end(), true);
        continue;
      }
      stack.push_back(inst.out);
      if (inst.code == Code::Split) stack.push_back(inst.arg);
    }
    return bytes;
  }

  std::string LiteralRun(int& pc, int stop = -1) const {
    std::string text;
    while (pc != stop && program_.code[pc].code == Code::Consume) {
      const auto& ranges = program_.symbols[program_.code[pc].arg].ranges;
      if (ranges.size() != 1 || ranges[0].lo != ranges[0].hi || ranges[0].lo >= 128) break;
      text.push_back(static_cast<char>(ranges[0].lo));
      pc = program_.code[pc].out;
    }
    return text;
  }

  std::optional<DelimitedCapture> CompileDelimited() const {
    const auto& code = program_.code;
    const auto& symbols = program_.symbols;
    DelimitedCapture plan;
    int pc = program_.prefix_pc;
    while (code[pc].code == Code::Split) {
      const auto split = code[pc];
      int take = split.out;
      auto optional = LiteralRun(take, split.arg);
      if (optional.empty() || take != split.arg || split.arg >= pc) return {};
      pc = split.arg;
      if (code[pc].code == Code::Save) {
        plan.field_prefix = std::move(optional);
        break;
      }
      // A following literal must rule out taking and skipping at the same byte.
      if (!split.disjoint) return {};
      auto required = LiteralRun(pc);
      if (required.empty()) return {};
      plan.prefixes.push_back({std::move(optional), std::move(required)});
    }
    // ([^d]+)d: the capture ends at the first delimiter. A final optional
    // literal cannot change that boundary, only the start of the capture.
    if (code[pc].code != Code::Save || code[pc].arg != 2) return {};
    const int field = code[pc].out;
    if (code[field].code != Code::Consume) return {};
    const auto loop = code[code[field].out];
    if (loop.code != Code::Split || loop.out != field) return {};
    const auto close = code[loop.arg];
    if (close.code != Code::Save || close.arg != 3) return {};
    pc = close.out;
    auto delimiter = LiteralRun(pc);
    plan.field = code[field].arg;
    if (delimiter.size() != 1 || symbols[plan.field].excluded_ascii != delimiter[0] ||
        plan.field_prefix.find(delimiter[0]) != missing) return {};
    plan.delimiter = delimiter[0];
    // A single symbol repeated zero or more times, then a strict end anchor.
    const auto tail = code[pc];
    if (tail.code != Code::Split || code[tail.out].code != Code::Consume ||
        code[tail.out].out != pc) return {};
    const auto end = code[tail.arg];
    if (end.code != Code::End || end.arg || code[end.out].code != Code::Accept) return {};
    plan.tail = code[tail.out].arg;
    return plan;
  }

  bool Eat(char c) {
    if (!s_.starts_with(c)) return false;
    s_.remove_prefix(1);
    return true;
  }
  int TakeRune() {
    auto [c, n] = Decode(s_, 0);
    if (c == end_rune) Invalid("unexpected end of pattern");
    if (c < 0) Invalid("invalid UTF-8 character");
    s_.remove_prefix(n);
    return c;
  }
  int Add(Node node) {
    if (nodes_.size() == max_program) Invalid("pattern is too large");
    nodes_.push_back(std::move(node));
    return static_cast<int>(nodes_.size()-1);
  }
  int Sequence(Flags& flags, int depth) {
    Node seq{Kind::Seq};
    seq.nullable = true;
    while (!s_.empty() && s_.front() != ')' && s_.front() != '|') {
      int child = Atom(flags, depth);
      if (child < 0) continue;  // An unscoped flag changes the following atoms.
      child = Quantify(child);
      seq.children.push_back(child);
      seq.nullable &= nodes_[child].nullable;
    }
    return seq.children.size() == 1 ? seq.children.front() : Add(std::move(seq));
  }
  int Alternation(Flags& flags, int depth) {
    Node alt{Kind::Alt};
    do {
      auto child = Sequence(flags, depth);
      alt.children.push_back(child);
      alt.nullable |= nodes_[child].nullable;
    } while (Eat('|'));
    return alt.children.size() == 1 ? alt.children.front() : Add(std::move(alt));
  }
  static bool Digit(char c) { return c >= '0' && c <= '9'; }
  int Number() {
    if (s_.empty() || !Digit(s_.front())) Invalid("expected a repeat count");
    int n = 0;
    do {
      n = 10*n + s_.front()-'0';
      if (n > max_repeat) Invalid("repeat count exceeds 1000");
      s_.remove_prefix(1);
    } while (!s_.empty() && Digit(s_.front()));
    return n;
  }
  int Quantify(int child) {
    Node repeat{Kind::Repeat};
    if (Eat('*')) repeat.max = -1;
    else if (Eat('+')) { repeat.min = 1; repeat.max = -1; }
    else if (Eat('?')) repeat.max = 1;
    else if (Eat('{')) {
      repeat.min = Number();
      repeat.max = repeat.min;
      if (Eat(',')) repeat.max = s_.starts_with('}') ? -1 : Number();
      if (!Eat('}') || (repeat.max >= 0 && repeat.max < repeat.min)) Invalid("invalid repeat range");
    } else return child;
    repeat.lazy = Eat('?');
    repeat.nullable = !repeat.min || nodes_[child].nullable;
    repeat.children.push_back(child);
    return Add(std::move(repeat));
  }
  int Symbol(Ranges set) {
    program_.symbols.push_back(MakeSymbolSet(std::move(set)));
    return Add({Kind::Symbol, static_cast<int>(program_.symbols.size()-1)});
  }
  // A shorthand can denote several ranges and cannot be a range endpoint.
  Ranges ClassAtom(bool fold, int& literal) {
    literal = -1;
    if (!Eat('\\')) literal = TakeRune();
    else {
      int c = TakeRune();
      Ranges ranges;
      switch (c) {
        case 'd': case 'D': ranges = {{'0','9'}}; break;
        case 's': case 'S': ranges = {{9,10},{12,13},{32,32}}; break;
        case 'w': case 'W': ranges = {{'0','9'},{'A','Z'},{'_','_'},{'a','z'}}; break;
        case 'n': literal = '\n'; break;
        case 'r': literal = '\r'; break;
        case 't': literal = '\t'; break;
        case 'f': literal = '\f'; break;
        case 'a': literal = '\a'; break;
        case 'v': literal = '\v'; break;
        default:
          if (c >= '0' && c <= '9') Invalid("pattern backreferences are unsupported");
          if (c >= 128 || (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z'))
            Invalid("unsupported escape");
          literal = c;
      }
      if (literal < 0) {
        if (fold) Fold(ranges);
        return c < 'a' ? Complement(ranges) : ranges;
      }
    }
    return {{literal,literal}};
  }
  int CharacterClass(bool fold) {
    bool negated = Eat('^');
    Ranges ranges;
    do {
      if (s_.starts_with("[:")) Invalid("POSIX character classes are unsupported");
      int first, last;
      auto part = ClassAtom(fold, first);
      if (first >= 0 && s_.starts_with('-') && !s_.starts_with("-]")) {
        s_.remove_prefix(1);
        ClassAtom(fold, last);
        if (last < first) Invalid("invalid character class range");
        part = {{first,last}};
      }
      ranges.insert(ranges.end(), part.begin(), part.end());
    } while (!Eat(']'));
    Normalize(ranges);
    if (fold) Fold(ranges);
    return Symbol(negated ? Complement(ranges) : std::move(ranges));
  }
  int Atom(Flags& flags, int depth) {
    if (Eat('(')) {
      if (depth >= max_depth) Invalid("nesting exceeds 64 groups");
      auto nested = flags;
      int group = 0;
      if (Eat('?')) {
        bool changed = false;
        while (!s_.empty()) {
          if (Eat('i')) nested.fold = true;
          else if (Eat('s')) nested.dotall = true;
          else if (Eat('m')) nested.multiline = true;
          else break;
          changed = true;
        }
        if (changed && Eat(')')) { flags = nested; return -1; }
        if (!Eat(':')) Invalid("unsupported group, flag or lookaround");
      } else group = ++groups_;
      auto child = Alternation(nested, depth+1);
      if (!Eat(')')) Invalid("unclosed group");
      if (!group || group > 9) return child;
      return Add({Kind::Group, group, 0, 0, false, nodes_[child].nullable, {child}});
    }
    if (Eat('^')) return Add({Kind::Begin, flags.multiline, 0, 0, false, true});
    if (Eat('$')) return Add({Kind::End, flags.multiline, 0, 0, false, true});
    if (s_.starts_with("\\b")) {
      s_.remove_prefix(2);
      return Add({Kind::Word, 0, 0, 0, false, true});
    }
    if (Eat('.')) return Symbol(flags.dotall ? Ranges{{0,end_rune-1}} : Ranges{{0,9},{11,end_rune-1}});
    if (Eat('[')) return CharacterClass(flags.fold);
    if (std::string_view("*+?{").find(s_.front()) != missing) Invalid("nothing to repeat");
    int c;
    auto set = ClassAtom(flags.fold, c);
    if (c >= 0 && flags.fold) Fold(set);
    return Symbol(std::move(set));
  }
  int Emit(Code op, int out, int arg = 0) {
    auto& code = program_.code;
    if (code.size() == max_program) Invalid("pattern is too complex. Try a shorter pattern or smaller repeat counts");
    code.push_back({op, out, arg});
    return static_cast<int>(code.size()-1);
  }
  int Split(int take, int skip, bool lazy) {
    return lazy ? Emit(Code::Split, skip, take) : Emit(Code::Split, take, skip);
  }
  int Compile(int id, int next) {
    // Also charge visits that emit nothing, e.g. nested counted empty groups.
    if (++visits_ > 8*max_program) Invalid("repeat counts make the pattern too large");
    const auto& n = nodes_[id];
    switch (n.kind) {
      case Kind::Symbol: return Emit(Code::Consume, next, n.arg);
      case Kind::Begin: return Emit(Code::Begin, next, n.arg);
      case Kind::End: return Emit(Code::End, next, n.arg);
      case Kind::Word: return Emit(Code::Word, next);
      case Kind::Seq:
        for (auto it = n.children.rbegin(); it != n.children.rend(); ++it) next = Compile(*it, next);
        return next;
      case Kind::Alt: {
        auto it = n.children.rbegin();
        int branch = Compile(*it++, next);
        while (it != n.children.rend()) branch = Split(Compile(*it++, next), branch, false);
        return branch;
      }
      case Kind::Group:
        return Emit(Code::Save, Compile(n.children[0], Emit(Code::Save, next, 2*n.arg+1)), 2*n.arg);
      case Kind::Repeat: {
        const int child = n.children[0];
        int required = n.min;
        if (n.max < 0) {
          const int loop = Split(-1, next, n.lazy);
          const int body = Compile(child, loop);
          (n.lazy ? program_.code[loop].arg : program_.code[loop].out) = body;
          if (required) { --required; next = body; }
          // A nullable star is (x+)? so a preferred empty iteration can save captures.
          else next = nodes_[child].nullable ? Split(body, next, n.lazy) : loop;
        } else {
          const int end = next;
          for (int i = n.min; i < n.max; ++i) next = Split(Compile(child, next), end, n.lazy);
        }
        while (required--) next = Compile(child, next);
        return next;
      }
    }
    Invalid("could not process this pattern");
  }
  void Rewrite(std::string_view text) {
    auto& pieces = program_.rewrite;
    std::string literal;
    for (size_t i = 0; i < text.size(); ++i) {
      if (text[i] != '\\') { literal += text[i]; continue; }
      if (++i == text.size()) Invalid("trailing backslash in replacement");
      char c = text[i];
      if (c == '\\') { literal += c; continue; }
      if (!Digit(c)) Invalid("in a replacement, follow a backslash with a digit or another backslash");
      if (c-'0' > groups_) Invalid("replacement refers to a group that does not exist");
      if (!literal.empty()) { pieces.push_back({-1, std::move(literal)}); literal.clear(); }
      pieces.push_back({c-'0', {}});
    }
    if (!literal.empty()) pieces.push_back({-1, std::move(literal)});
  }

  std::string_view s_;
  RegexProgram& program_;
  std::vector<Node> nodes_;
  int groups_ = 0, visits_ = 0;
};

// Not inline, because the loops around it are the same for patterns without it then.
[[gnu::noinline]] bool AtWordBoundary(std::string_view text, size_t pos) {
  const auto word = [&](size_t at) { return IsWordCharacter(static_cast<unsigned char>(text[at])); };
  return (pos > 0 && word(pos - 1)) != (pos < text.size() && word(pos));
}
bool AtAnchor(Inst inst, std::string_view text, size_t pos) {
  if (inst.code == Code::Begin) return pos == 0 || (inst.arg && text[pos-1] == '\n');
  if (inst.code == Code::End) return pos == text.size() || (inst.arg && text[pos] == '\n');
  if (inst.code == Code::Word) return AtWordBoundary(text, pos);
  return true;
}
std::string_view Capture(std::string_view text, const std::array<size_t,20>& slots, int group) {
  auto lo = slots[2*group], hi = slots[2*group+1];
  return lo == missing || hi == missing ? std::string_view{} : text.substr(lo, hi-lo);
}

// Compare short literal runs in registers. The overlapping loads for
// lengths between word sizes stay inside both views.
inline bool StartsWithLiteral(std::string_view text, std::string_view literal) {
  const auto n = literal.size();
  if (text.size() < n) return false;
  if (n >= 8) return text.starts_with(literal);
  if (n >= 4) {
    return std::memcmp(text.data(), literal.data(), 4) == 0 &&
           std::memcmp(text.data() + n - 4, literal.data() + n - 4, 4) == 0;
  }
  if (n >= 2) return std::memcmp(text.data(), literal.data(), 2) == 0 && text[n - 1] == literal[n - 1];
  return !n || text.front() == literal.front();
}

// The field must be nonempty, so an empty view unambiguously signals a miss.
std::string_view MatchDelimited(const RegexProgram& program, std::string_view text) {
  const auto& plan = *program.delimited;
  if (!StartsWithLiteral(text, program.anchored_prefix)) return {};
  size_t pos = program.anchored_prefix.size();
  for (const auto& part : plan.prefixes) {
    if (StartsWithLiteral(text.substr(pos), part.optional)) pos += part.optional.size();
    if (!StartsWithLiteral(text.substr(pos), part.required)) return {};
    pos += part.required.size();
  }
  size_t begin = pos;
  pos = program.symbols[plan.field].ConsumeRun(text, pos);
  if (pos == begin || pos == text.size() || text[pos] != plan.delimiter) return {};
  const size_t end = pos;
  if (!program.symbols[plan.tail].ConsumesRest(text, end + 1, program.blocks_from)) return {};
  // A greedy optional prefix must leave at least one character for the field.
  if (end - begin > plan.field_prefix.size() && StartsWithLiteral(text.substr(begin), plan.field_prefix))
    begin += plan.field_prefix.size();
  return text.substr(begin, end - begin);
}

// A failure is final unless a split left another possible match. Only
// then does the ordered NFA need to reconsider the alternatives.
enum class Preferred { Match, Miss, Retry };
Preferred MatchPreferred(const RegexProgram& program, std::string_view text,
                         std::array<size_t, 20>& slots) {
  size_t pos = program.anchored_prefix.size();
  int pc = program.prefix_pc;
  auto failure = Preferred::Miss;
  std::fill_n(slots.data(), program.num_slots, missing);
  slots[0] = 0;
  for (;;) {
    const auto inst = program.code[pc];
    switch (inst.code) {
      case Code::Accept:
        slots[1] = pos;
        return Preferred::Match;
      case Code::Save:
        slots[inst.arg] = pos;
        break;
      case Code::Begin:
      case Code::End:
      case Code::Word:
        if (!AtAnchor(inst, text, pos)) return failure;
        break;
      case Code::Consume:
        if (!program.symbols[inst.arg].Consume(text, pos)) return failure;
        break;
      case Code::Split: {
        const auto take = program.code[inst.out];
        // The compiler emits continuations first. Require every edge that
        // consumes nothing to move to a lower pc so nullable loops terminate.
        if (take.code != Code::Consume || inst.arg >= pc) return Preferred::Retry;
        const auto& symbol = program.symbols[take.arg];
        if (take.out == pc) {
          // Keep the captures in place across the entire repetition.
          pos = symbol.ConsumeRun(text, pos);
          if (!inst.disjoint) failure = Preferred::Retry;
          pc = inst.arg;
        } else if (symbol.Consume(text, pos)) {
          if (!inst.disjoint) failure = Preferred::Retry;
          pc = take.out;
        } else pc = inst.arg;
        continue;
      }
    }
    pc = inst.out;
  }
}
constexpr size_t stride = 128;
}

namespace {
// The text of an instruction that takes one certain character.
std::optional<std::string> OnlyText(const RegexProgram& program, const Inst& inst) {
  if (inst.code != Code::Consume) return {};
  const auto& ranges = program.symbols[inst.arg].ranges;
  if (ranges.size() != 1 || ranges[0].lo != ranges[0].hi) return {};
  char bytes[4];
  return std::string(bytes, EncodeUtf8(static_cast<uint32_t>(ranges[0].lo), bytes));
}

// Follows the program from the beginning of the text for as long as it has only one way to go.
MatchBeginning FindBeginning(const RegexProgram& program) {
  MatchBeginning result;
  const auto next = [&](int pc) {
    while (program.code[pc].code == Code::Save) pc = program.code[pc].out;
    return pc;
  };
  int pc = next(program.start);
  if (program.code[pc].code != Code::Begin || program.code[pc].arg) return result;  // With an argument, it is the beginning of any line.
  for (;;) {
    pc = next(program.code[pc].out);
    const auto text = OnlyText(program, program.code[pc]);
    if (!text) break;
    result.text += *text;
  }
  const auto& end = program.code[pc];
  result.whole = end.code == Code::End && !end.arg && program.code[next(end.out)].code == Code::Accept;
  return result;
}
}

std::shared_ptr<const RegexProgram> CompileRegex(std::string_view pattern,
                                                 std::optional<std::string_view> replacement, int decoded_first) {
  auto program = std::make_shared<RegexProgram>();
  program->blocks_from = Utf8BlocksAreFast() ? decoded_first + 1 : 0;
  Compiler(pattern, *program).Run(replacement);
  program->beginning = FindBeginning(*program);
  return program;
}

const MatchBeginning& BeginningOf(const RegexProgram& program) { return program.beginning; }

std::string LikeToRegex(std::string_view pattern, char esc, bool case_insensitive) {
  std::string out = case_insensitive ? "(?si)^" : "(?s)^";
  for (size_t i = 0; i < pattern.size(); ++i) {
    const char c = pattern[i];
    if (esc != '\0' && c == esc) {
      if (i + 1 >= pattern.size()) {
        throw EngineError(ErrorCode::Invalid, "LIKE pattern ends with incomplete ESCAPE sequence");
      }
      const char next = pattern[++i];
      if (std::string_view(".^$|()[]{}*+?\\").find(next) != std::string_view::npos) out.push_back('\\');
      out.push_back(next);
    } else if (c == '%') {
      out += ".*";
    } else if (c == '_') {
      out.push_back('.');
    } else {
      if (std::string_view(".^$|()[]{}*+?\\").find(c) != std::string_view::npos) out.push_back('\\');
      out.push_back(c);
    }
  }
  out.push_back('$');
  return out;
}

std::optional<PlainPattern> AsPlainText(const RegexProgram& program) {
  PlainPattern result;
  for (int pc = program.start;; pc = program.code[pc].out) {
    const auto inst = program.code[pc];
    if (inst.code == Code::Save) continue;
    if (inst.code == Code::Accept) break;
    if (inst.code == Code::Begin && !inst.arg && result.text.empty() && !result.end) {
      result.begin = true;
    } else if (inst.code == Code::End && !inst.arg) {
      result.end = true;
    } else {
      const auto text = OnlyText(program, inst);
      if (!text || result.end) return {};
      result.text += *text;
    }
  }
  if (result.begin && result.end) return {};
  return result;
}

RegexViewRewrite BorrowedRewrite(const RegexProgram& program) {
  if (!program.delimited || program.rewrite.size() != 1 || program.rewrite[0].group != 1)
    return nullptr;
  return [](const RegexProgram& regex, std::string_view text) {
    const auto field = MatchDelimited(regex, text);
    return field.empty() ? text : field;
  };
}

RegexMatcher::RegexMatcher(const RegexProgram& program, std::pmr::memory_resource* r, RegexTable* table)
    : program_(program), current_(r), next_(r), pending_(r), seen_(program.code.size(), 0, r),
      table_(table), checkpoints_(r), resource_(r) {}

// Ordered epsilon closure. The first path to an instruction at this position
// wins, including its captures. Save and Split never recurse on the C++ stack.
void RegexMatcher::Add(Queue& queue, int pc, const void* active,
                       std::string_view text, size_t pos, size_t nslots) {
  // Fast straight-line path avoids touching pending_ when no Split is hit.
  std::array<size_t, 20> local;
  bool copied = false;
  while (seen_[pc] != generation_) {
    seen_[pc] = generation_;
    const auto inst = program_.code[pc];
    if (inst.code == Code::Consume || inst.code == Code::Accept) {
      auto& dst = queue.emplace_back();
      dst.pc = pc;
      if (nslots) std::memcpy(dst.slots.data(), active, nslots * sizeof(size_t));
      return;
    }
    if (inst.code == Code::Split) {
      auto& branch = pending_.emplace_back();
      branch.pc = inst.arg;
      if (nslots) std::memcpy(branch.slots.data(), active, nslots * sizeof(size_t));
      pc = inst.out;
      break;
    }
    if (inst.code == Code::Save) {
      if (nslots) {
        if (!copied) {
          std::memcpy(local.data(), active, nslots * sizeof(size_t));
          active = local.data();
          copied = true;
        }
        local[inst.arg] = pos;
      }
    } else if (!AtAnchor(inst, text, pos)) {
      return;
    }
    pc = inst.out;
  }
  if (pending_.empty()) return;
  auto& first = pending_.emplace_back();
  first.pc = pc;
  if (nslots) std::memcpy(first.slots.data(), active, nslots * sizeof(size_t));
  while (!pending_.empty()) {
    int cur = pending_.back().pc;
    if (nslots) std::memcpy(local.data(), pending_.back().slots.data(), nslots * sizeof(size_t));
    pending_.pop_back();
    while (seen_[cur] != generation_) {
      seen_[cur] = generation_;
      const auto inst = program_.code[cur];
      if (inst.code == Code::Consume || inst.code == Code::Accept) {
        auto& dst = queue.emplace_back();
        dst.pc = cur;
        if (nslots) std::memcpy(dst.slots.data(), local.data(), nslots * sizeof(size_t));
        break;
      }
      if (inst.code == Code::Split) {
        auto& branch = pending_.emplace_back();
        branch.pc = inst.arg;
        if (nslots) std::memcpy(branch.slots.data(), local.data(), nslots * sizeof(size_t));
      } else if (inst.code == Code::Save) {
        if (nslots) local[inst.arg] = pos;
      } else if (!AtAnchor(inst, text, pos)) {
        break;
      }
      cur = inst.out;
    }
  }
}

bool RegexMatcher::Find(std::string_view text, size_t pos, bool existence_only) {
  if (program_.anchored_begin) {
    if (pos > 0) { scanned_ = pos; return false; }
    if (program_.delimited) {
      scanned_ = text.size();
      const auto field = MatchDelimited(program_, text);
      if (field.empty()) return false;
      match_[0] = 0;
      match_[1] = text.size();
      match_[2] = field.data() - text.data();
      match_[3] = match_[2] + field.size();
      return true;
    }
    if (!program_.anchored_prefix.empty()) {
      if (!StartsWithLiteral(text, program_.anchored_prefix)) {
        scanned_ = 0;
        return false;
      }
    } else if (program_.first_byte &&
        (text.empty() || static_cast<unsigned char>(text[0]) != *program_.first_byte)) {
      scanned_ = 0;
      return false;
    }
  }
  // The table is much faster, but does not say where the match is. It has to refuse some texts to be of use.
  if (!existence_only && !pos && !program_.anchored_begin && (answered_ < 64 || refused_ > answered_ / 8)) {
    const auto match = Exists(text);
    answered_ += match.has_value();
    if (match == false) {
      ++refused_;
      scanned_ = text.size();
      return false;
    }
  }
  const size_t nslots = existence_only ? 0 : program_.num_slots;
  current_.clear();
  ++generation_;
  bool found = false;
  std::array<size_t, 20> initial_slots;
  if (nslots) std::fill_n(initial_slots.data(), nslots, missing);
  bool seeded = false;
  if (program_.anchored_begin && !program_.anchored_prefix.empty()) {
    // Only jump past the literal prefix when no Save precedes Begin(0).
    if (program_.code[program_.start].code == Code::Begin) {
      // Existence checks can stop at any match, even before a greedy run ends.
      if (!existence_only) {
        switch (MatchPreferred(program_, text, match_)) {
          case Preferred::Match: scanned_ = match_[1]; return true;
          case Preferred::Miss: scanned_ = text.size(); return false;
          case Preferred::Retry: break;
        }
      }
      if (nslots) initial_slots[0] = 0;
      pos = program_.anchored_prefix.size();
      Add(current_, program_.prefix_pc, initial_slots.data(), text, pos, nslots);
      seeded = true;
    }
  }
  for (;;) {
    if (!found && (!program_.anchored_begin || !seeded)) {
      if (current_.empty() && (program_.first_byte || program_.first_bytes) && !program_.anchored_begin) {
        // A failed anchor may have visited instructions at the old position.
        // The scan can jump to a different line where that anchor holds.
        ++generation_;
        if (program_.search_prefix.size() > 1) {
          pos = std::min(NativeLiteralSearch()(text.substr(pos), program_.search_prefix), text.size() - pos) + pos;
        } else if (program_.first_byte) {
          pos = std::min(text.find(static_cast<char>(*program_.first_byte), pos), text.size());
        } else {
          while (pos < text.size() && !(*program_.first_bytes)[static_cast<unsigned char>(text[pos])]) ++pos;
        }
        if (pos == text.size()) { scanned_ = pos; return false; }
      }
      if (nslots) initial_slots[0] = pos;
      Add(current_, program_.start, initial_slots.data(), text, pos, nslots);
      seeded = true;
    }
    if (current_.empty() && program_.anchored_begin) {
      scanned_ = pos;
      return found;
    }
    // Accelerate deterministic greedy ASCII self-loops (e.g. [^/]+/ or .*$),
    // including when the disjoint exit Consume is already paired in current_.
    if (!current_.empty() && (found || program_.anchored_begin) && checkpoints_.empty()) {
      const int pc = current_[0].pc;
      const int loop_exit = program_.ascii_loop_exit[pc];
      const bool can_skip = (current_.size() == 1 && loop_exit >= -1) ||
                            (current_.size() == 2 && loop_exit >= 0 && current_[1].pc == loop_exit);
      if (can_skip) {
        const auto& sym = program_.symbols[program_.code[pc].arg];
        const char* data = text.data();
        const size_t n = text.size();
        size_t p = pos;
        while (p < n) {
          const auto b = static_cast<unsigned char>(data[p]);
          if (b >= 128 || !sym.matches_ascii(b)) break;
          ++p;
        }
        if (p > pos) {
          next_.clear();
          ++generation_;
          Add(next_, program_.code[pc].out, current_[0].slots.data(), text, p, nslots);
          current_.swap(next_);
          pos = p;
          continue;
        }
      }
    }
    auto [c, width] = Decode(text, pos);
    const uint64_t* viable = nullptr;
    if (!checkpoints_.empty() && pos/stride != (pos+width)/stride)
      viable = checkpoints_.data() + (pos/stride)*((seen_.size()+63)/64);
    next_.clear();
    ++generation_;
    for (const auto& thread : current_) {
      auto inst = program_.code[thread.pc];
      if (inst.code == Code::Accept) {
        if (nslots) std::memcpy(match_.data(), thread.slots.data(), nslots * sizeof(size_t));
        match_[1] = pos;
        found = true;
        if (existence_only) return true;
        break;  // Higher-priority consuming threads can still supersede this match.
      }
      if (viable && !(viable[thread.pc/64] & (uint64_t{1} << (thread.pc%64)))) continue;
      if (width && program_.symbols[inst.arg].matches(c)) {
        const int out = inst.out;
        if (program_.code[out].code == Code::Consume) {
          if (seen_[out] != generation_) {
            seen_[out] = generation_;
            auto& dst = next_.emplace_back();
            dst.pc = out;
            if (nslots) std::memcpy(dst.slots.data(), thread.slots.data(), nslots * sizeof(size_t));
          }
        } else {
          Add(next_, out, thread.slots.data(), text, pos+width, nslots);
        }
      }
    }
    if (!width || (found && next_.empty())) { scanned_ = pos; return found; }
    pos += width;
    current_.swap(next_);
  }
}

size_t RegexStates::Bytes(const RegexProgram& program) {
  const size_t width = program.classes->count + 2;
  return std::min<size_t>(1024 * width, 1 << 16) * sizeof(uint32_t);
}

RegexStates::RegexStates(const RegexProgram& program, std::pmr::memory_resource* r)
    : program_(program), width_(program.classes->count + 2), steps_(Bytes(program) / sizeof(uint32_t), r), states_(r),
      sets_(r), waiting_(r), next_(r), stack_(r), seen_(program.code.size(), 0, r) {
  ++generation_;
  next_.assign(1, 3);
  Close(program.start, true, true, {}, next_);
  initial_ = matched_ ? kMatch : Intern(next_);
  // Without an anchor for a beginning, the first state is that of all places without a partial match.
  // With an anchor for a word it also depends on the character before.
  can_skip_ = initial_ == kFirst && !program.has_begin && !program.has_word && (program.first_byte || program.first_bytes);
}

size_t RegexStates::Skip(std::string_view text, size_t pos) const {
  if (program_.search_prefix.size() > 1) {
    const auto found = NativeLiteralSearch()(text.substr(pos), program_.search_prefix);
    return found == missing ? missing : pos + found;
  }
  if (program_.first_byte) return text.find(static_cast<char>(*program_.first_byte), pos);
  while (pos < text.size() && !(*program_.first_bytes)[static_cast<unsigned char>(text[pos])]) ++pos;
  return pos < text.size() ? pos : missing;
}

// Adds what can wait for the next character from `pc` on. The caller says which anchors hold here. If it does
// not know the next character yet, the anchors that look at it wait as well. Sets matched_ at the end of the pattern.
void RegexStates::Close(int pc, bool begin, bool line_begin, std::optional<Ahead> ahead, Set& set) {
  stack_.assign(1, pc);
  while (!stack_.empty()) {
    ++work_;
    pc = stack_.back();
    stack_.pop_back();
    if (std::exchange(seen_[pc], generation_) == generation_) continue;
    const auto inst = program_.code[pc];
    switch (inst.code) {
      case Code::Accept: matched_ = true; return;
      case Code::Consume: set.push_back(pc); continue;
      case Code::Begin: if (!(inst.arg ? line_begin : begin)) continue; break;
      case Code::End:
        if (!ahead) set.push_back(pc);
        if (!ahead || !(inst.arg ? ahead->line_end : ahead->end)) continue;
        break;
      case Code::Word:
        if (!ahead) set.push_back(pc);
        if (!ahead || !ahead->word_boundary) continue;
        break;
      case Code::Split: stack_.push_back(inst.arg); break;
      case Code::Save: break;
    }
    stack_.push_back(inst.out);
  }
}

// The state of a set. Its first element says whether the text or a line begins here, and whether the last character
// was one of a word. Only an anchor that waits needs that, so that other sets are equal without it.
uint32_t RegexStates::Intern(Set& set) {
  // With nothing left, a match can only begin on a later line.
  if (set.size() == 1 && !program_.has_line_begin) return kDead;
  if (std::ranges::all_of(std::span(set).subspan(1), [&](int pc) { return program_.code[pc].code == Code::Consume; })) set[0] = 0;
  std::sort(set.begin() + 1, set.end());
  if (const auto found = states_.find(set); found != states_.end()) return found->second;
  if (steps_.size() - used_ < width_) return kUnknown;
  const auto state = static_cast<uint32_t>(used_) + kFirst;
  // Get the memory first. A state must not be known without its set.
  if (sets_.size() == sets_.capacity()) sets_.reserve(std::max<size_t>(16, 2 * sets_.size()));
  sets_.push_back(&states_.emplace(set, state).first->first);
  used_ += width_;
  return state;
}

uint32_t RegexStates::Step(uint32_t state, uint32_t symbol_class) {
  if (full()) return kUnknown;
  // Whoever finds another thread here matches this text without the table.
  std::unique_lock lock(adding_, std::try_to_lock);
  // The table can have become full since the look above.
  if (!lock || full()) return kUnknown;
  auto& step = steps_[state - kFirst + symbol_class];
  auto to = step.load(std::memory_order_relaxed);
  if (to != kUnknown) return to;
  // Patterns come from users. The work for all steps together stays below some tens of milliseconds.
  try {
    if (work_ < (size_t{1} << 22)) to = AddStep(state, symbol_class);
  } catch (const EngineError& error) {
    if (error.code() != ErrorCode::ResourceLimit) throw;
  }
  if (to == kUnknown) full_.store(true, std::memory_order_relaxed);
  // The steps of a new state are unknown to all until it is reached, so nothing else has to be seen before this.
  else step.store(to, std::memory_order_relaxed);
  return to;
}

uint32_t RegexStates::AddStep(uint32_t state, uint32_t symbol_class) {
  const auto& classes = *program_.classes;
  const auto& set = *sets_[(state - kFirst) / width_];
  const bool end = symbol_class == uint32_t(classes.count), newline = symbol_class == uint32_t(classes.newline);
  const int c = classes.example[std::min<size_t>(symbol_class, classes.example.size() - 1)];
  const bool word = program_.has_word && !end && IsWordCharacter(c);
  const Ahead ahead{end, end || newline, word != ((set[0] & 4) != 0)};
  // First the anchors that waited to see this character.
  ++generation_;
  matched_ = false;
  waiting_.clear();
  work_ += set.size();
  for (size_t i = 1; i < set.size(); ++i) {
    const auto inst = program_.code[set[i]];
    if (inst.code == Code::Consume) {
      if (std::exchange(seen_[set[i]], generation_) != generation_) waiting_.push_back(set[i]);
    } else if (inst.code == Code::Word ? ahead.word_boundary : end || (inst.arg && newline)) {
      Close(inst.out, set[0] & 1, set[0] & 2, ahead, waiting_);
    }
  }
  uint32_t to = kDead;
  if (!matched_ && !end) {
    ++generation_;
    next_.assign(1, (newline ? 2 : 0) | (word ? 4 : 0));
    for (const int pc : waiting_) {
      const auto inst = program_.code[pc];
      if (program_.symbols[inst.arg].matches(c)) Close(inst.out, false, newline, {}, next_);
    }
    Close(program_.start, false, newline, {}, next_);
    if (!matched_) to = Intern(next_);
  }
  return matched_ ? kMatch : to;
}

std::optional<bool> RegexStates::Matches(std::string_view text, Skipping& skipping) {
  const auto& classes = *program_.classes;
  const auto* steps = steps_.data();
  auto state = initial_;
  // The loop over the characters stops at this state and at those that are none.
  auto pause = can_skip_ && skipping.useful ? kFirst : kMatch;
  for (size_t pos = 0;;) {
    if (state < kFirst) {
      if (state == kUnknown) return {};
      return state == kMatch;
    }
    if (state == pause) {
      const auto next = Skip(text, pos);
      if (next == missing) return false;
      ++skipping.calls;
      skipping.bytes += next - pos;
      // If a match can begin nearly everywhere, a look at each character is faster.
      if (skipping.calls >= 64 && skipping.bytes < 4 * skipping.calls) {
        skipping.useful = false;
        pause = kMatch;
      }
      pos = next;
    }
    for (; pos < text.size(); ++pos) {
      const auto to = steps[state - kFirst + classes.bytes[static_cast<unsigned char>(text[pos])]].load(std::memory_order_relaxed);
      if (to <= pause) break;
      state = to;
    }
    // One step that is not known yet, or leads to a special state.
    uint32_t symbol_class = classes.count;
    if (pos < text.size()) {
      const auto [c, width] = Decode(text, pos);
      symbol_class = classes.Of(c);
      pos += width;
    }
    const auto to = steps[state - kFirst + symbol_class].load(std::memory_order_relaxed);
    state = to == kUnknown ? Step(state, symbol_class) : to;
  }
}

namespace {
// Memory of the query, but not more than an allowance. Only one thread at a time uses it.
class Allowance : public std::pmr::memory_resource {
 public:
  Allowance(const std::shared_ptr<QueryBudget>& budget, size_t bytes) : resource_(budget), left_(bytes) {}

 private:
  void* do_allocate(size_t bytes, size_t alignment) override {
    if (bytes > left_) throw EngineError(ErrorCode::ResourceLimit, "The table of a regular expression is full");
    auto* memory = resource_.allocate(bytes, alignment);
    left_ -= bytes;
    return memory;
  }
  void do_deallocate(void* memory, size_t bytes, size_t alignment) override {
    resource_.deallocate(memory, bytes, alignment);
    left_ += bytes;
  }
  bool do_is_equal(const std::pmr::memory_resource& other) const noexcept override { return this == &other; }
  BudgetResource resource_;
  size_t left_;
};
}  // namespace

RegexTable::RegexTable(std::shared_ptr<const RegexProgram> program, std::shared_ptr<QueryBudget> budget)
    : program_(std::move(program)), budget_(std::move(budget)) {}
RegexTable::~RegexTable() { delete states_.load(std::memory_order_relaxed); }

RegexStates* RegexTable::Get(size_t bytes) {
  if (auto* states = states_.load(std::memory_order_acquire)) return states;
  constexpr size_t enough = 4096;
  if (tried_.load(std::memory_order_relaxed) ||
      searched_.fetch_add(bytes, std::memory_order_relaxed) + bytes < enough ||
      tried_.exchange(true, std::memory_order_relaxed)) return nullptr;
  // It only saves time, so it must leave the memory to what the query needs later.
  const auto& state = *budget_->state();
  uint64_t room;
  {
    std::lock_guard lock(state.ledger->mutex);
    room = state.reservation - state.Used();
  }
  const auto allowance = std::min<uint64_t>(room / 32, 512 << 10);
  if (allowance < RegexStates::Bytes(*program_)) return nullptr;
  try {
    allowance_ = std::make_unique<Allowance>(budget_, allowance);
    states_.store(new RegexStates(*program_, allowance_.get()), std::memory_order_release);
  } catch (const EngineError& error) {
    if (error.code() != ErrorCode::ResourceLimit) throw;
  }
  return states_.load(std::memory_order_relaxed);
}

RegexTable* RegexTables::Find(const std::shared_ptr<const RegexProgram>& program,
                              const std::shared_ptr<QueryBudget>& budget) {
  if (!program->classes || !budget) return nullptr;
  std::unique_ptr<RegexTable> added;
  auto* first = first_.load(std::memory_order_acquire);
  for (RegexTable* searched = nullptr;;) {
    for (auto* table = first; table != searched; table = table->next_)
      if (table->program_ == program) return table;
    if (!added) added = std::make_unique<RegexTable>(program, budget);
    added->next_ = searched = first;
    // Another thread can have added one meanwhile. Then `first` is new, and only those before `searched` are.
    if (first_.compare_exchange_weak(first, added.get(), std::memory_order_acq_rel, std::memory_order_acquire)) return added.release();
  }
}

void RegexTables::Clear() noexcept {
  auto* table = first_.exchange(nullptr, std::memory_order_acquire);
  while (table) delete std::exchange(table, table->next_);
}

std::optional<bool> RegexMatcher::Exists(std::string_view text) {
  constexpr int give_up = 16;
  if (!table_ || misses_ == give_up) return {};
  if (!states_ && !(states_ = table_->Get(text.size() + 16))) return {};
  const auto match = states_->Matches(text, skipping_);
  misses_ += !match && states_->full();
  return match;
}

bool RegexMatcher::Like(std::string_view text) {
  if (const auto match = Exists(text)) return *match;
  return Find(text, 0, true);
}
std::string_view RegexMatcher::Extract(std::string_view text, int group) {
  return Find(text, 0, false) ? Capture(text, match_, group) : std::string_view{};
}

// A higher-priority alternative may scan far beyond the chosen match. Repeating
// that search for every replacement would be quadratic. A reverse Thompson pass
// records which instructions can reach Accept at each 128-byte boundary. Forward
// searches can then overrun a chosen match by at most one block. The table costs
// one bit per instruction per block and is built only after a long overrun.
void RegexMatcher::IndexSuffixes(std::string_view text) {
  const auto size = seen_.size(), words = (size+63)/64;
  const auto blocks = text.size()/stride;
  if (blocks > checkpoints_.max_size()/words)
    throw EngineError(ErrorCode::ResourceLimit, "Regular expression exceeds supported memory limits");
  checkpoints_.assign(blocks*words, 0);
  std::pmr::vector<uint8_t> here(size, 0, resource_), after(size, 0, resource_);
  std::pmr::vector<int> stack(resource_);
  for (size_t pos = text.size();;) {
    auto [c, width] = Decode(text, pos);
    std::ranges::fill(here, 0);
    for (size_t i = 0; i < size; ++i) {
      auto inst = program_.code[i];
      if (inst.code == Code::Accept ||
          (inst.code == Code::Consume && width && after[inst.out] && program_.symbols[inst.arg].matches(c))) {
        here[i] = 1;
        stack.push_back(static_cast<int>(i));
      }
    }
    while (!stack.empty()) {
      const auto pc = stack.back();
      stack.pop_back();
      for (int parent : program_.epsilon_parents[pc]) {
        if (here[parent] || !AtAnchor(program_.code[parent], text, pos)) continue;
        here[parent] = 1;
        stack.push_back(parent);
      }
    }
    if (pos/stride != (pos+width)/stride) {
      auto* bits = checkpoints_.data() + (pos/stride)*words;
      for (size_t i = 0; i < size; ++i) if (here[i]) bits[i/64] |= uint64_t{1} << (i%64);
    }
    if (!pos) break;
    after.swap(here);
    --pos;
    while (pos && (static_cast<unsigned char>(text[pos]) & 0xc0) == 0x80) --pos;
  }
}

bool RegexMatcher::ReplaceView(std::string_view text, bool all, size_t limit,
                               std::pmr::string& scratch, std::string_view& result) {
  checkpoints_.clear();
  if (!Find(text, 0, false)) {
    if (text.size() > limit) return false;
    result = text;
    return true;
  }
  const size_t lo = match_[0], hi = match_[1];
  if (!all || (lo == 0 && hi == text.size())) {
    if (lo == 0 && hi == text.size() &&
        program_.rewrite.size() == 1 && program_.rewrite[0].group >= 0) {
      const auto cap = Capture(text, match_, program_.rewrite[0].group);
      if (cap.size() > limit) return false;
      result = cap;
      return true;
    }
    size_t bytes = lo;
    if (bytes > limit) return false;
    const size_t tail = text.size() - hi;
    if (tail > limit - bytes) return false;
    bytes += tail;
    for (const auto& p : program_.rewrite) {
      const size_t piece_len = p.group < 0 ? p.literal.size() : Capture(text, match_, p.group).size();
      if (piece_len > limit - bytes) return false;
      bytes += piece_len;
    }
    scratch.clear();
    scratch.reserve(bytes);
    scratch.append(text.substr(0, lo));
    for (const auto& p : program_.rewrite)
      scratch.append(p.group < 0 ? std::string_view(p.literal) : Capture(text, match_, p.group));
    scratch.append(text.substr(hi));
    result = scratch;
    return true;
  }
  if (!Replace(text, true, limit, scratch)) return false;
  result = scratch;
  return true;
}

bool RegexMatcher::Replace(std::string_view text, bool all, size_t limit, std::pmr::string& output) {
  checkpoints_.clear();
  // Write into the storage that earlier rows left. If it is too small, only
  // size the row and match it again. Never allocate before the size is known: an
  // enclosing conditional can discard an overflowing lane even when the query
  // has a small memory budget.
  for (;;) {
    output.clear();
    bool write = true;
    size_t bytes = 0, copied = 0, previous_end = missing, start = 0;
    auto append = [&](std::string_view part) {
      if (part.size() > limit-bytes) return false;
      bytes += part.size();
      write &= bytes <= output.capacity();
      if (write) output.append(part);
      return true;
    };
    while (Find(text, start, false)) {
      const size_t lo = match_[0], hi = match_[1];
      if (lo != hi || lo != previous_end) {
        if (!append(text.substr(copied, lo-copied))) return false;
        for (const auto& p : program_.rewrite)
          if (!append(p.group < 0 ? std::string_view(p.literal) : Capture(text, match_, p.group))) return false;
        copied = previous_end = hi;
        if (!all) break;
      }
      start = hi;
      if (lo == hi) {
        if (hi == text.size()) break;
        start += Decode(text, hi).width;
      }
      if (checkpoints_.empty() && scanned_-hi > stride) IndexSuffixes(text);
    }
    if (!append(text.substr(copied))) return false;
    if (write) return true;
    output.reserve(bytes);
  }
}
}  // namespace quixote::detail
