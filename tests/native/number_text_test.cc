// SPDX-License-Identifier: MIT
// What the engine leaves to the C++ library of the platform: to write a DOUBLE or a FLOAT as text and to read one, to round to
// decimal places, and mathematical functions. The generated SQL tests have many more numbers, but run on Linux only.
#include "array_fixture.h"
#include "check.h"
#include "quixote/sql.h"
#include "run_test.h"
#include "runtime_factory.h"
#include "show_row.h"
#include <bit>
#include <cmath>
#include <cstdint>
#include <iostream>
#include <limits>
#include <string>
#include <tuple>
#include <utility>
#include <vector>

using namespace quixote;

namespace {
int wrong = 0;

// One number for each expression. They read columns, because a constant takes another way.
std::vector<double> Numbers(Session& session, const std::string& expressions, const std::string& source) {
  const auto table = session.Sql("SELECT " + expressions + " FROM " + source).Collect();
  std::vector<double> numbers;
  for (size_t c = 0; c < table.schema().fields.size(); ++c) numbers.push_back(std::bit_cast<double>(Values(table, c)[0].value()));
  return numbers;
}

void Expect(const std::string& what, const std::string& got, const std::string& want) {
  if (got == want) return;
  ++wrong;
  std::cerr << what << " gives " << got << ", not " << want << '\n';
}

// A text becomes the nearest number, and a number the shortest text that gives it back.
void TextsOfNumbers(Session& session) {
  for (const auto& [type, texts] : std::vector<std::pair<std::string, std::vector<std::pair<std::string, std::string>>>>{
           {"DOUBLE", {{"0.1", "0.1"}, {"-0.0", "-0.0"}, {"100000", "100000.0"}, {"1e15", "1000000000000000.0"}, {"1e16", "1e+16"}, {"0.0001", "0.0001"}, {"0.00001", "1e-05"},
                       {"0.30000000000000004", "0.30000000000000004"}, {"9007199254740993", "9007199254740992.0"}, {"123456789012345678", "1.2345678901234568e+17"},
                       {"1.7976931348623157e308", "1.7976931348623157e+308"}, {"2.2250738585072014e-308", "2.2250738585072014e-308"}, {"5e-324", "5e-324"}, {"2.47e-324", "0.0"},
                       {"2.4703282292062328e-324", "5e-324"}, {"nan", "nan"}, {"-inf", "-inf"}}},
           {"FLOAT", {{"0.1", "0.1"}, {"16777217", "16777216.0"}, {"0.3", "0.3"}, {"3.4028235e38", "3.4028235e+38"}, {"1e-45", "1e-45"}, {"1.17549435e-38", "1.1754944e-38"}}}}) {
    for (const auto& [text, shortest] : texts) {
      const auto table = session.Sql("SELECT s::" + type + "::VARCHAR AS a FROM (SELECT '" + text + "' AS s FROM one)").Collect();
      Expect("'" + text + "' as " + type, detail::ShowRow(FirstBatch(table), 0), "'" + shortest + "'");
    }
  }
}

void RoundedNumbers(Session& session) {
  constexpr double infinity = std::numeric_limits<double>::infinity();
  for (const auto& [x, digits, want] : std::vector<std::tuple<double, int, double>>{
           {2.675, 2, 2.67}, {std::nextafter(1.25, 0.0), 1, 1.2}, {1.25, 1, 1.3}, {450359962737049.25, 1, 450359962737049.3}, {9007199254740991.0, 22, 9007199254740991.0}, {125.5, -2, 100},
           {1e308, -308, 1e308}, {std::nextafter(infinity, 0.0), -308, infinity}, {1.6044497325619615e-294, 309, 1.604449732561961e-294}, {8e-310, 309, 1e-309}, {8e-315, 314, 1e-314},
           {4.3052648789141413e-308, 323, 4.305264878914141e-308}, {8e-324, 323, 1e-323}, {5e-324, 308, 0}}) {
    // The bits of the number, because a text would have to be read first.
    Schema schema{{{"x", Type::Float64, false, {}}}, {}};
    session.RegisterQuery("numbers", session.FromTable(Table::FromBatches(schema, {FixtureBatch(schema, {{std::bit_cast<int64_t>(x), std::bit_cast<int64_t>(-x)}})})));
    const auto rounded = Values(session.Sql("SELECT round(x, " + std::to_string(digits) + ") AS r FROM numbers").Collect());
    if (rounded == std::vector<Cell>{std::bit_cast<int64_t>(want), std::bit_cast<int64_t>(-want)}) continue;
    ++wrong;
    std::cerr << "round(" << x << ", " << digits << ") gives " << std::bit_cast<double>(*rounded[0]) << " and " << std::bit_cast<double>(*rounded[1]) << '\n';
  }
}

// The last digit can differ between platforms.
void Functions(Session& session) {
  const std::vector<std::pair<std::string, double>> functions{
      {"sin(x)", 0.47942553860420301}, {"cos(x)", 0.87758256189037276}, {"tan(x)", 0.54630248984379048}, {"cot(x)", 1.8304877217124520}, {"asin(x)", 0.52359877559829893},
      {"acos(x)", 1.0471975511965979}, {"atan(x)", 0.46364760900080609}, {"sinh(x)", 0.52109530549374738}, {"cosh(x)", 1.1276259652063807}, {"tanh(x)", 0.46211715726000973},
      {"asinh(x)", 0.48121182505960347}, {"acosh(x + 1)", 0.96242365011920694}, {"atanh(x)", 0.54930614433405489}, {"cbrt(x)", 0.79370052598409979}, {"exp(x)", 1.6487212707001282},
      {"ln(x)", -0.69314718055994529}, {"log10(x)", -0.30102999566398120}, {"sqrt(x)", 0.70710678118654757}, {"x ^ 0.5", 0.70710678118654757}, {"degrees(x)", 28.647889756541161},
      {"radians(x)", 0.0087266462599716477}, {"atan2(x, 2)", 0.24497866312686414}};
  std::string expressions;
  for (const auto& [sql, want] : functions) expressions += (expressions.empty() ? "" : ", ") + sql;
  const auto numbers = Numbers(session, expressions, "(SELECT nr * 0.5::DOUBLE AS x FROM one)");
  for (size_t i = 0; i < functions.size(); ++i) {
    if (std::abs(numbers[i] - functions[i].second) <= 1e-14 * std::abs(functions[i].second)) continue;
    ++wrong;
    std::cerr << functions[i].first << " gives " << numbers[i] << ", not " << functions[i].second << '\n';
  }
}
}  // namespace

int main() {
  Session session(MakeTestRuntime({1, 1, 256 << 20}), 64 << 20);
  session.Execute("CREATE TABLE one AS SELECT 1::BIGINT AS nr");
  RUN(TextsOfNumbers(session));
  RUN(RoundedNumbers(session));
  RUN(Functions(session));
  CHECK(wrong == 0);
}
