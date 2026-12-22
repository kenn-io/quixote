// SPDX-License-Identifier: MIT
#include "regex_engine.h"
#include "quixote/error.h"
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

enum class Code { Consume, Split, Save, Begin, End, Accept };
struct Inst { Code code; int out, arg; bool disjoint = false; };
struct Piece { int group; std::string literal; };
enum class Kind { Symbol, Begin, End, Seq, Alt, Group, Repeat };
struct Node {
  Kind kind;
  int arg = 0, min = 0, max = 0;
  bool lazy = false, nullable = false;
  std::vector<int> children;
};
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
  bool Consume(std::string_view text, size_t& pos) const {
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
  size_t ConsumeRun(std::string_view text, size_t pos) const {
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
        if (stops && !Consume(text, pos)) return pos;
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

struct RegexProgram {
  int start = 0;
  int prefix_pc = 0;
  size_t num_slots = 2;
  bool anchored_begin = false;
  std::string anchored_prefix;
  std::optional<unsigned char> first_byte;
  // The bytes that can begin a match. Unset if a match can be empty.
  std::optional<std::array<bool, 256>> first_bytes;
  std::optional<DelimitedCapture> delimited;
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
    while (program_.code[pc].code == Code::Save || program_.code[pc].code == Code::Begin)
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

bool AtAnchor(Inst inst, std::string_view text, size_t pos) {
  if (inst.code == Code::Begin) return pos == 0 || (inst.arg && text[pos-1] == '\n');
  if (inst.code == Code::End) return pos == text.size() || (inst.arg && text[pos] == '\n');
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
  const size_t end = pos++;
  pos = program.symbols[plan.tail].ConsumeRun(text, pos);
  if (pos != text.size()) return {};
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

std::shared_ptr<const RegexProgram> CompileRegex(std::string_view pattern,
                                                 std::optional<std::string_view> replacement) {
  auto program = std::make_shared<RegexProgram>();
  Compiler(pattern, *program).Run(replacement);
  return program;
}

RegexViewRewrite BorrowedRewrite(const RegexProgram& program) {
  if (!program.delimited || program.rewrite.size() != 1 || program.rewrite[0].group != 1)
    return nullptr;
  return [](const RegexProgram& regex, std::string_view text) {
    const auto field = MatchDelimited(regex, text);
    return field.empty() ? text : field;
  };
}

RegexMatcher::RegexMatcher(const RegexProgram& program, std::pmr::memory_resource* r)
    : program_(program), current_(r), next_(r), pending_(r), seen_(program.code.size(), 0, r),
      checkpoints_(r), resource_(r) {}

// Ordered epsilon closure. The first path to an instruction at this position
// wins, including its captures. Save and Split never recurse on the C++ stack.
void RegexMatcher::Add(Queue& queue, int pc, const std::array<size_t, 20>& src_slots,
                       std::string_view text, size_t pos, size_t nslots) {
  // Fast straight-line path avoids touching pending_ when no Split is hit.
  const size_t* active = src_slots.data();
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
      Add(current_, program_.prefix_pc, initial_slots, text, pos, nslots);
      seeded = true;
    }
  }
  for (;;) {
    if (!found && (!program_.anchored_begin || !seeded)) {
      if (current_.empty() && (program_.first_byte || program_.first_bytes) && !program_.anchored_begin) {
        // A failed anchor may have visited instructions at the old position.
        // The scan can jump to a different line where that anchor holds.
        ++generation_;
        if (program_.first_byte) {
          pos = std::min(text.find(static_cast<char>(*program_.first_byte), pos), text.size());
        } else {
          while (pos < text.size() && !(*program_.first_bytes)[static_cast<unsigned char>(text[pos])]) ++pos;
        }
        if (pos == text.size()) { scanned_ = pos; return false; }
      }
      if (nslots) initial_slots[0] = pos;
      Add(current_, program_.start, initial_slots, text, pos, nslots);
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
          Add(next_, program_.code[pc].out, current_[0].slots, text, p, nslots);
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
          Add(next_, out, thread.slots, text, pos+width, nslots);
        }
      }
    }
    if (!width || (found && next_.empty())) { scanned_ = pos; return found; }
    pos += width;
    current_.swap(next_);
  }
}

bool RegexMatcher::Like(std::string_view text) { return Find(text, 0, true); }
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
