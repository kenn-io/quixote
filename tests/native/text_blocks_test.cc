// SPDX-License-Identifier: MIT
// Texts over blocks of rows: compared with constants in filters and in the arms of a CASE, and their lengths. The words that
// a comparison reads can overlap or end beyond the text, so there are texts of each length that differ in one byte only. The
// same program is built a second time with QUIXOTE_ROWS_FROM_PARQUET, where texts can come with a dictionary.
#include "block_rows.h"

namespace blocks {
namespace {
const std::string kLetters = "abcdefghijklmnopqrstuvwxyz";
const std::vector<Type> kTexts{Type::Utf8, Type::LargeUtf8(), Type::Binary(), Type::LargeBinary()};

// The text of this length, all that differ from it in one byte or by one byte at an end, and a null.
std::vector<Value> Around(size_t length) {
  const auto text = kLetters.substr(0, length);
  std::vector<Value> all{T(text), T(text + "x"), T(text.substr(0, length - (length > 0))), T("x" + text), null};
  for (size_t i = 0; i < length; ++i) all.push_back(T(text.substr(0, i) + "X" + text.substr(i + 1)));
  return all;
}
Case Concat(const Case& a, const Case& b) { return Both(" || ", a, b, [](auto& x, auto& y) { return T(x.text + y.text); }); }

void OneByte() {
  for (const auto& type : kTexts) {
    Rows rows(600);
    std::vector<Case> cases, conditions;
    const auto k = rows["k"];
    for (const size_t length : {0, 1, 2, 3, 4, 5, 7, 8, 9, 15, 16, 17, 20, 26}) {
      const auto name = "s" + std::to_string(length);
      const auto around = Around(length);
      rows.Add(name, type, [&](size_t r) { return around[r % around.size()]; });
      const auto s = rows[name];
      auto text = Text(kLetters.substr(0, length));
      if (type.is_binary()) text = {text.sql() + "::BLOB", text.value};
      for (const auto& condition : {s == text, text != s, !(s == text)})
        cases.push_back(condition), cases.push_back(When({{condition, 1}}, 0));
      for (const auto& condition : {s == text, text != s, k % 3 == 1 && s == text, k % 40 == 1 && s != text, s == text || k == 1,
                                    !(s == text || k < 9)})
        conditions.push_back(condition);
    }
    rows.Check(cases), rows.CheckWhere(conditions);
  }
}

void Lists() {
  std::vector<Value> pool{null};
  for (const auto* text : {"", "a", "b", "bc", "bd", "abcd", "abce", "abcdefgh", "abcdefgi", "abcdefghijklmnopq", "abcdefghijklmnopr"})
    pool.push_back(T(text));
  std::vector<Case> eight, nine;
  for (size_t i = 0; i < 10; ++i) {
    const auto two = kLetters.substr(i, 2);
    pool.push_back(T(two));
    if (i < 8) eight.push_back(Text(two));
    if (i < 9) nine.push_back(Text(two));
  }
  Rows rows(600);
  rows.Add("s", Type::Utf8, [&](size_t r) { return pool[r * 7 % pool.size()]; });
  const auto s = rows["s"], k = rows["k"];
  std::vector<Case> cases, conditions;
  for (auto list : {std::vector{Text("a")}, {Text("a"), Text("bc")}, {Text(""), Text("abcd"), Text("abcdefgh"), Text("abcdefghijklmnopq")},
                    eight, nine}) {
    const auto in = In(s, list);
    list.push_back(none);
    for (const auto& condition : {in, !in, In(s, list), !In(s, list), in && k > 40, in || k == 1})
      cases.push_back(condition), cases.push_back(When({{condition, 1}}, 0)), conditions.push_back(condition);
  }
  rows.Check(cases), rows.CheckWhere(conditions);
}

// The same words in all arms, in the order of `words`, so that those before the first arm and after the last one take none.
void Arms() {
  std::vector<std::string> words{"", "a", "ab", "abc", "abd"};
  for (int i = 0; i < 35; ++i) words.push_back("the same start " + std::to_string(10 + i) + " and end");
  Rows rows(1100);
  rows.Add("n", Type::Int32, [](size_t r) { return r % 3 ? N(static_cast<Int128>(r)) : null; });
  rows.Add("d", Type::Decimal128(8, 1), [](size_t r) { return N(static_cast<Int128>(r), 1); });
  rows.Add("t", Type::Utf8, [](size_t r) { return T("row " + std::to_string(r)); });
  const auto n = rows["n"], d = rows["d"], t = rows["t"], k = rows["k"];
  const Case upper("upper(t)", [](size_t r) { return T("ROW " + std::to_string(r)); });
  // Nearly always the first arm, all of them equally often, mostly none, and only one.
  const std::vector<std::function<Value(size_t)>> shares{
      [&](size_t r) { return T(words[r % 97 ? 1 : r % 40]); }, [&](size_t r) { return T(words[r * 7 % 40]); },
      [&](size_t r) { return r % 19 ? null : T(words[r % 40]); }, [&](size_t) { return T(words[1]); }};
  for (const auto& share : shares) {
    rows.Add("s", Type::Utf8, share);
    // No number in the rows of the first arm.
    rows.Add("one", Type::Utf8, [&](size_t r) { return T(share(r).text == words[1] ? "x" : "1"); });
    const auto s = rows["s"];
    const Case number("CAST(one AS INTEGER)", [&rows](size_t r) { return rows.At("one", r).text == "x" ? fails : N(1); }, "one");
    std::vector<Case> cases;
    for (const size_t arms : {2, 5, 16, 17, 38}) {
      Branches results[5];
      for (size_t i = 1; i <= arms; ++i) {
        const auto word = Text(words[i]);
        const auto id = static_cast<int64_t>(i);
        results[0].emplace_back(word, id), results[1].emplace_back(word, i % 2 ? n : k + 1);
        results[2].emplace_back(word, i % 2 ? t : Text("arm " + std::to_string(i)));
        results[3].emplace_back(word, i % 2 ? d : Dec(25, 2)), results[4].emplace_back(word, i == 1 ? Case(7) : number);
      }
      const std::vector<Case> others{-1, none, upper, d, number};
      for (size_t i = 0; i < others.size(); ++i) {
        cases.push_back(Switch(s, results[i], others[i]));
        for (auto& [when, then] : results[i]) when = s == when;
        cases.push_back(When(results[i], others[i]));
      }
    }
    rows.Check(cases);
  }
  // An operand can meet a constant twice, a null, and another column.
  const std::vector<std::string> modes{"AIR", "RAIL", "SHIP", "TRUCK", ""};
  rows.Add("s", Type::Utf8, [&](size_t r) { return r % 7 ? T(modes[r % 5]) : null; });
  rows.Add("o", Type::Utf8, [&](size_t r) { return r % 7 ? T(modes[r % 5].substr(0, 3)) : null; });
  rows.Add("w", Type::Utf8, [&](size_t r) { return r % 11 ? T(words[r % 6]) : null; });
  rows.Add("i", Type::Int32, [](size_t r) { return r % 5 ? N(static_cast<Int128>(r % 9)) : null; });
  const auto s = rows["s"], o = rows["o"], w = rows["w"], i = rows["i"];
  rows.Check({Switch(s, {{Text("AIR"), 1}, {Text("SHIP"), k}, {Text("AIR"), 3}, {Text(""), none}}, -1),
              Switch(s, {{Text("RAIL"), Concat(Text("by "), s)}, {none, Text("never")}}),
              Switch(s, {{o, Text("same")}, {Text("SHIP"), s}}, o),
              When({{In(w, {Text("a"), Text("ab")}) && i > 6, 0}, {!(w == Text("abc") || i < 8), 1},
                    {i == 3 || !In(w, {Text(""), Text("abd"), Text("a")}), 2}, {IsNull(i) && !IsNull(w), 3}, {k % 7 == 0, 4},
                    {w == Text(""), 5}, {IsNull(w), 6}, {Between(k, 500, 700), 7}})});
}

size_t Characters(const std::string& text) { return static_cast<size_t>(std::ranges::count_if(text,
    [](char c) { return (c & 0xc0) != 0x80; })); }

void Lengths() {
  constexpr size_t count = 1300;  // Five blocks and a part of one.
  std::mt19937_64 random(3);
  // Around the words and vectors that the bytes go into.
  std::vector<size_t> sizes{23, 24, 31, 32, 33, 40, 63, 64, 65, 130};
  for (size_t i = 0; i < 18; ++i) sizes.push_back(i);
  const std::vector<std::string> others{"ä", "ß", "é", "€", "漢", "😀", "\u0301"};  // Two to four bytes each.
  const auto text = [&](size_t r, unsigned share) {  // So many of 1,000 texts have a character that is not ASCII.
    const std::string ascii = "abc XYZ~\x7f";
    const auto size = sizes[r % sizes.size()], place = std::array{size_t{0}, size - 1, size / 2}[random() % 3];
    const bool other = size && random() % 1000 < share;
    std::string all;
    for (size_t i = 0; i < size; ++i)
      all += other && i == place ? others[random() % others.size()] : std::string(1, ascii[random() % ascii.size()]);
    return all;
  };
  Rows rows(count);
  rows.Add("ascii", Type::Utf8, [&](size_t r) { return T(text(r, 0)); });
  rows.Add("nulls", Type::Utf8, [&](size_t r) { return r % 5 == 2 ? null : T(text(r, 0)); });
  rows.Add("few", Type::Utf8, [&](size_t r) { return T(text(r, 2)); });
  rows.Add("many", Type::Utf8, [&](size_t r) { return r % 7 == 2 ? null : T(text(r, 700)); });
  rows.Add("large", Type::LargeUtf8(), [&](size_t r) { return r % 6 == 2 ? null : T(text(r, 50)); });
  // Neither the texts that a filter drops nor those under a null matter to the others.
  std::string x, e;
  for (int i = 0; i < 500; ++i) x += 'x', e += "é";
  rows.Add("between", Type::Utf8, [&](size_t r) { return T(r % 3 == 1 ? x : r % 3 == 2 ? e : "ß" + x.substr(0, r % 9)); });
  for (const size_t share : {1, 2, 7})
    rows.Hide("hidden" + std::to_string(share), "between", [share](size_t r) { return r % 3 != 0 || r % share == 0; });
  std::vector<Case> cases;
  for (const std::string name : {"ascii", "nulls", "few", "many", "large", "between", "hidden1", "hidden2", "hidden7"}) {
    const auto length = [&](const std::string& sql, const std::function<size_t(const std::string&)>& of) {
      cases.push_back({sql,
                       [&rows, name, of](size_t r) { const auto v = rows.At(name, r);
                                                    return v.kind ? N(static_cast<Int128>(of(v.text))) : null; }});
    };
    length("length(" + name + ")", Characters), length("octet_length(" + name + ")", &std::string::size);
    // Texts that the statement makes have no offsets.
    length("length(" + name + " || 'ä€')", [](auto& v) { return Characters(v) + 2; });
    length("octet_length(" + name + " || 'ä€')", [](auto& v) { return v.size() + 5; });
    length("length(substr(" + name + ", 2))", [](auto& v) { return std::max(Characters(v), size_t{1}) - 1; });
  }
  rows.Check(cases);
  std::vector<Case> conditions;
  for (const std::string name : {"ascii", "few", "many", "large", "hidden2"})
    for (const bool other : {true, false})
      conditions.push_back({"length(" + name + ")" + (other ? " < " : " = ") + "octet_length(" + name + ")",
                            [&rows, name, other](size_t r) {
        const auto v = rows.At(name, r);
        return v.kind ? N((Characters(v.text) < v.text.size()) == other) : null;
      }});
  rows.CheckWhere(conditions);
  int64_t sum = 0, bytes = 0, most = 0, rest = 0;
  for (size_t r = 0; r < count; ++r) {
    const auto v = rows.At("many", r).text;
    const auto length = static_cast<int64_t>(Characters(v));
    sum += length, bytes += static_cast<int64_t>(v.size()), most = std::max(most, length), rest += length < static_cast<int64_t>(v.size());
  }
  for (const auto& [sql, want] : std::map<std::string,
       int64_t>{{"sum(length(many))::BIGINT", sum}, {"sum(octet_length(many))::BIGINT", bytes}, {"max(length(many))", most},
                                                                {"count(*) FILTER (WHERE length(many) < octet_length(many))", rest}})
    CHECK(Values(rows.Query("SELECT " + sql + " AS x FROM t")) == std::vector<Cell>{want});
}
using Letters = std::vector<std::string>;  // The characters of a text.
Letters Split(const std::string& text) {
  Letters all;
  for (const char c : text) (c & 0xc0) == 0x80 ? all.back() += c : all.emplace_back(1, c);
  return all;
}
std::string Join(const Letters& letters, size_t first = 0, size_t count = SIZE_MAX) {
  std::string all;
  for (size_t i = first; i < letters.size() && i - first < count; ++i) all += letters[i];
  return all;
}
// Outside ASCII it knows the letters that this test has.
std::string Change(const std::string& text, int (*change)(int)) {
  static const std::map<std::string, std::string> upper{{"\u017f", "S"}, {"\u00e9", "\u00c9"}, {"\u044f", "\u042f"}, {"\u00ff", "\u0178"}},
      lower{{"\u212a", "k"}, {"\u00c9", "\u00e9"}, {"\u042f", "\u044f"}, {"\u0394", "\u03b4"}};
  const auto& others = change('a') == 'A' ? upper : lower;
  std::string all;
  for (const auto& letter : Split(text)) {
    const auto other = others.find(letter);
    all += other != others.end() ? other->second : letter.size() == 1 ? std::string(1, static_cast<char>(change(letter[0]))) : letter;
  }
  return all;
}
// U+017F matches s, and U+212A matches k. No other character outside ASCII matches an ASCII letter, but some match each other.
std::string Fold(const std::string& letter) {
  static const std::map<std::string, std::string> others{{"\u017f", "s"}, {"\u212a", "k"}, {"\u00c9", "\u00e9"}, {"\u042f", "\u044f"}};
  const auto other = others.find(letter);
  return other == others.end() ? Change(letter, std::tolower) : other->second;
}
// The rest after the escape character stands for itself.
bool Matches(const Letters& text, const Letters& pattern, bool fold, const std::string& escape = "") {
  std::vector<char> here(text.size() + 1);  // Whether the pattern so far matches so many letters.
  here[0] = 1;
  for (size_t k = 0; k < pattern.size(); ++k) {
    const bool plain = pattern[k] == escape;
    const auto& p = pattern[k += plain];
    if (p == "%" && !plain) {
      for (size_t i = 0; i < text.size(); ++i) here[i + 1] |= here[i];
      continue;
    }
    for (size_t i = text.size(); i; --i)
      here[i] = here[i - 1] && ((p == "_" && !plain) || p == text[i - 1] || (fold && Fold(p) == Fold(text[i - 1])));
    here[0] = 0;
  }
  return here.back();
}

void Patterns() {
  constexpr size_t count = 900;
  std::mt19937_64 random(7);
  const Letters ascii{"s", "S", "k", "K", "a", "A", "@", "`", "[", "{", " ", "\n"}, folds{"s", "k", "\u017f", "\u212a"};
  auto letters = ascii;
  for (const auto* letter : {"\u017f", "\u212a", "\u00e9", "\u00c9", "\u044f", "\U0001f600"}) letters.emplace_back(letter);
  // Neighbours of one kind, so that some blocks of values are ASCII and others are not.
  const auto text = [&](size_t r) {
    const auto& from = r / 150 % 3 == 0 ? letters : r / 150 % 3 == 1 ? ascii : folds;
    std::string all;
    for (size_t n = std::array{0, 1, 2, 3, 5, 15, 16, 17, 31, 33, 64, 90}[random() % 12]; n; --n) all += from[random() % from.size()];
    return all;
  };
  Rows rows(count);
  rows.Add("s", Type::Utf8, [&](size_t r) { return r >= 300 && r < 600 && r % 7 == 6 ? null : T(text(r)); });
  rows.Add("large", Type::LargeUtf8(), [&](size_t r) { return T(text(r)); });
  // A false candidate comes before the real match, which lies over the end of a block.
  const std::vector<std::string> pool{"", "A%", "a_b", "\u00e9abc", "\u96ea" + std::string(123, 'a') + "abcabc", "\U0001f600abc", "abc",
                                      "xabcxabcx", "ab", std::string(48, 'x') + "bc"};
  rows.Add("t", Type::Utf8, [&](size_t r) { return r % 11 ? T(pool[r * 7 % pool.size()]) : null; });
  std::vector<Case> cases, conditions;
  const auto add = [&](const std::string& column, const std::string& op, const std::string& pattern) {
    const auto split = Split(pattern);
    const auto like = [&rows, column, split, fold = op == " ILIKE "](size_t r) {
      const auto v = rows.At(column, r);
      return v.kind ? N(Matches(Split(v.text), split, fold)) : null;
    };
    const Case condition{column + op + "'" + pattern + "'", like};
    cases.insert(cases.end(), {condition, !condition}), conditions.insert(conditions.end(), {condition, !condition});
  };
  for (const auto* pattern : {"%S%", "%k%", "%a%", "%sK%", "%AsK%", "%@%", "%[%", "%s%K%", "%a%%a%s%", "sk%", "%KS", "ask", "%s_%", "_k%",
                              "%a%k", "s%a", "%_K_%", "a_%s%", "%", "", "_", "%%", "%\u00c9%", "%\u042f_%", "\u00e9%s"})
    for (const std::string op : {" ILIKE ", " LIKE "}) add("s", op, pattern), add("large", op, pattern);
  for (const auto* pattern : {"%abc%", "a%", "%abc", "%abc%%abc%", "_abc", "%abc%abc%", "abc%", "%bc", "abc"})
    add("t", " LIKE ", pattern), add("t", " ILIKE ", pattern);
  // A pattern of its own for each row, and an escape character.
  const Letters patterns{"%abc%", "a!_b", "A!%", "%", "_", "", "%\u00e9%", "ab%", "%!_%", "!!", "%K%", "_%s_%", "a_b", "%\u017f"};
  rows.Add("p", Type::Utf8, [&](size_t r) { return r % 13 ? T(patterns[r % patterns.size()]) : null; });
  std::vector<Case> calls;
  for (const std::string column : {"s", "large", "t"})
    for (const bool fold : {false, true})
      for (const std::string escape : {"", "!"}) {
        const auto text = rows[column], pattern = rows["p"];
        const auto like = [=](const std::optional<std::string>& fixed) {
          return [=](size_t r) {
            const auto x = text.value(r), y = fixed ? T(*fixed) : pattern.value(r);
            return x.kind && y.kind ? N(Matches(Split(x.text), Split(y.text), fold, escape)) : null;
          };
        };
        const auto call = [&](const Expr& from) { return fold ? Col(column).ILike(from, escape) : Col(column).Like(from, escape); };
        calls.push_back({call(Col("p")), like({})});
        for (const auto* fixed : {"a!_b", "a!%", "%b_"}) calls.push_back({call(Lit(fixed)), like(fixed)});
      }
  rows.Check(cases), rows.Check(calls), rows.CheckWhere(conditions);
}

void Functions() {
  const std::string shifted = "\u96ea" + std::string(60, 'x'), nul(1, '\0'), smile = "\U0001f600";
  std::string wide;
  for (int i = 0; i < 3; ++i) wide += "@AZ[az`{\u00ff" + smile;
  const std::vector<std::string> pool{"", smile, "abababa", shifted + "abac", shifted + "abaaba", "a" + nul + "b", "/", "/\u00e9//\u96ea/",
                                      "abc", "a/b/c", "foo" + nul + "bar", "hi" + smile, smile + "hi", "x" + smile + "y",
                                      "ABCDEFGH" + smile + "i", "abcdefg\u96eahiJklmnoP",
                                      "\u00e9\u00e9\u00e9\u00e9\u00e9\u00e9\u00e9\u00e9\u00e9tail", "a" + nul + "Bc\u0394", wide + "aZ",
                                      wide.substr(1) + "aZ", "ab", "a" + nul, "zz", "xy", std::string(125, 'b') + "abaXyZ", " two  words "};
  Rows rows(1100);
  const std::vector<std::string> names{"s", "large"};
  for (const auto& name : names)
    rows.Add(name, name == "s" ? Type::Utf8 : Type::LargeUtf8(),
             [&](size_t r) { return r % 9 == 4 ? null : T(pool[(r * 7 + name.size()) % pool.size()]); });
  std::vector<Case> cases;
  for (const auto& name : names) {
    const auto s = Col(name);
    const auto add = [&](const Expr& expression, const std::function<Value(const std::string&)>& of) {
      cases.push_back({expression, [&rows, name, of](size_t r) { const auto v = rows.At(name, r); return v.kind ? of(v.text) : null; }});
    };
    const auto replace = [](std::string text, const std::string& from, const std::string& to) {
      for (size_t at = 0; !from.empty() && (at = text.find(from, at)) != std::string::npos; at += to.size())
        text.replace(at, from.size(), to);
      return text;
    };
    for (const auto& [from, to] : std::vector<std::pair<std::string,
         std::string>>{{"aba", smile}, {"aba", ""}, {"", "!"}, {nul, "\u00e9"}, {smile, ""}, {smile, "\u00e9"}, {"x", "xx"}})
      add(s.Replace(from, to), [=](auto& v) { return T(replace(v, from, to)); });
    // The second Upper can use the storage of the first one again.
    add(s.Upper().Replace("/", "\u2026").Concat(s.Upper()),
        [=](auto& v) { return T(replace(Change(v, std::toupper), "/", "\u2026") + Change(v, std::toupper)); });
    add(s.Upper().Replace("", "-").Concat(s.Lower()), [](auto& v) { return T(Change(v, std::toupper) + Change(v, std::tolower)); });
    add(Lit("abc").Replace("missing", "x").Concat(s), [](auto& v) { return T("abc" + v); });
    for (const auto& [by, part] : std::vector<std::pair<std::string,
         int64_t>>{{"/", -1}, {"/", -2}, {"/", -4}, {"/", INT64_MIN}, {"aba", -1}, {nul, -1}, {"/", 2}, {"/", 1}, {"aba", 2}})
      add(s.SplitPart(by, part), [=](const std::string& v) {
        std::vector<std::string> fields{v};
        for (size_t at = 0, next; (next = v.find(by, at)) != std::string::npos; at = next + by.size()) fields.back()
          = v.substr(at, next - at), fields.push_back(v.substr(next + by.size()));
        const auto index = part > 0 ? static_cast<Int128>(part) - 1 : static_cast<Int128>(fields.size()) + part;
        return T(index >= 0 && index < static_cast<Int128>(fields.size()) ? fields[static_cast<size_t>(index)] : "");
      });
    add(s.Lower(), [](auto& v) { return T(Change(v, std::tolower)); }), add(s.Upper(), [](auto& v) { return T(Change(v, std::toupper)); });
    for (const auto& [first, length] : {std::pair<size_t, size_t>{9, 8}, {1, 3}, {3, 1}, {64, 70}})
      add(s.Substr(static_cast<int64_t>(first), static_cast<int64_t>(length)),
          [=, first = first, length = length](auto& v) { return T(Join(Split(v), first - 1, length)); });
    add(s.Substr(0, 9), [](auto& v) { return T(Join(Split(v), 0, 8)); });
    for (const std::string needle : {std::string("aba"), std::string(), smile, "a" + nul + "b", std::string("abc")}) {
      const auto place = [=](const std::string& v) { const auto at = v.find(needle);
                                                    return N(at == std::string::npos ? 0
                                                             : static_cast<Int128>(Characters(v.substr(0, at)) + 1)); };
      add(s.Strpos(Lit(needle)), place), add(s.Contains(needle), [=](auto& v) { return N(place(v).number > 0); });
      add(s.StartsWith(needle), [=](auto& v) { return N(v.starts_with(needle)); }),
          add(s.EndsWith(needle), [=](auto& v) { return N(v.ends_with(needle)); });
    }
    // Lists of short texts, of which some begin like others or have a zero byte, and one with a null.
    const std::vector<std::string> keys{"ab", "a" + nul, "zz", "\u00e9", "cd", "ef", "ab", "xy"};
    std::vector<InValue> list(keys.begin(), keys.end());
    const auto in = [=](const std::string& v) { return std::ranges::count(keys, v) > 0; };
    add(s.IsIn(list), [=](auto& v) { return N(in(v)); });
    list.emplace_back(std::monostate{});
    add(s.IsIn(list), [=](auto& v) { return in(v) ? N(1) : null; });
    add(s.IsIn({"", "a" + nul + "b", "abc"}), [=](auto& v) { return N(v.empty() || v == "a" + nul + "b" || v == "abc"); });
  }
  rows.Check(cases);
}
}  // namespace
}  // namespace blocks

int main(int argc, char** argv) {
  using namespace blocks;
  const std::vector<std::pair<std::string_view,
      void (*)()>> parts{{"OneByte", OneByte}, {"Lists", Lists}, {"Arms", Arms}, {"Lengths", Lengths}, {"Patterns", Patterns},
                                                                      {"Functions", Functions}};
  int failed = 0;
  for (const auto& [name, test] : parts) {
    if (argc > 1 && argv[1] != name) continue;
    try { test(); }
    catch (const std::exception& error) { ++failed, std::cerr << name << ": " << error.what() << '\n'; }
  }
  if (!failed) std::cout << "text block tests passed\n";
  return failed != 0;
}
