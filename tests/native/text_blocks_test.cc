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
}  // namespace
}  // namespace blocks

int main(int argc, char** argv) {
  using namespace blocks;
  const std::vector<std::pair<std::string_view,
      void (*)()>> parts{{"OneByte", OneByte}, {"Lists", Lists}, {"Arms", Arms}, {"Lengths", Lengths}};
  int failed = 0;
  for (const auto& [name, test] : parts) {
    if (argc > 1 && argv[1] != name) continue;
    try { test(); }
    catch (const std::exception& error) { ++failed, std::cerr << name << ": " << error.what() << '\n'; }
  }
  if (!failed) std::cout << "text block tests passed\n";
  return failed != 0;
}
