// SPDX-License-Identifier: MIT
#include "sancho/known.h"

#include <algorithm>
#include <array>
#include <map>
#include <optional>
#include <string>
#include <utility>
#include <vector>

#include "decimal.h"
#include "sancho/days.h"
#include "sancho/values.h"
#include "stack_guard.h"

namespace quixote::sancho {
namespace {
using Op = Value::Op;
using Status = TableCore::Status;
// Nanoseconds after the end of the time that is measured from. A moment is its own end, and a day ends with the first moment from
// which on every date in its time zone is later. A day without a zone has no end. If the time begins a period (TableCore::period), it is measured from the
// end of the last day of that. Never and Always are far outside of what 64 bits can add up to.
using Span = detail::Int128;
constexpr Span kAlways = Span{1} << 100, kNever = -kAlways;
Span Plus(Span a, Span b) { return a <= kNever || b <= kNever ? kNever : a >= kAlways || b >= kAlways ? kAlways : a + b; }

std::string Shown(Span span) {
  constexpr std::array<std::pair<const char*, int64_t>, 6> units{{{"h", 3'600'000'000'000}, {"min", 60'000'000'000}, {"s", 1'000'000'000}, {"ms", 1'000'000}, {"us", 1'000}, {"ns", 1}}};
  if (span == 0) return "0 s";
  std::string out;
  auto rest = span < 0 ? -span : span;
  for (const auto& [name, size] : units) {
    if (const auto count = static_cast<int64_t>(rest / size)) out += (out.empty() ? "" : " ") + std::to_string(count) + " " + name;
    rest %= size;
  }
  return (span < 0 ? "-" : "") + out;
}

// What to say about a value that is not known yet.
struct Reason {
  Place place;  // Line 0 if it is that of the column.
  std::string text, advice;
};

class Known {
 public:
  // What a value is measured from: the time of the row, or for what makes the groups the time of a row of the source.
  enum Mode : uint8_t { kRow, kSource };

  Known(const TableCore& table, const Core& above) : table_(table), above_(above), source_(above[table.source]) {
    // In their order, as each step reads those above it. So a long chain of them does not nest calls.
    for (const auto& step : table.steps) {
      const auto* value = std::get_if<ValuePtr>(&step);
      multiples_.push_back(value ? Multiple(**value) : 0);
      for (const auto mode : {kRow, kSource}) {
        ends_[mode].push_back(value ? Of(**value, mode) : kAlways);
        until_[mode].push_back(value ? Until(**value, mode) : OfLookup(std::get<Lookup>(step), mode));
        if (const auto* lookup = std::get_if<Lookup>(&step); lookup && lookup->where) until_[mode].back() = std::max(until_[mode].back(), Until(*lookup->where, mode));
      }
    }
  }

  // Whether it is `floor(at, 5 min)`, and not that of a number or in a time zone.
  static bool FloorsBy(const Value& value) { return value.text == "floor" && value.parts.size() == 2 && value.parts[1]->type.kind == Kind::Duration; }

  // How long after that the value can still depend on new data.
  Span Until(const Value& value, Mode mode) const {
    detail::CheckStack();
    switch (value.op) {
      case Op::Source:
        if (source_.status != Status::Timed) return Foreign(source_, value.index);
        if (source_.columns[value.index].hindsight) return kAlways;
        return mode == kSource ? source_.delay : table_.delay;
      case Op::Key: return table_.delay;
      case Op::Own: return until_[mode][value.step];
      case Op::Found: return std::max(until_[mode][value.step], Foreign(above_[std::get<Lookup>(table_.steps[value.step]).table], value.index));
      default: {
        Span out = LooksAlong(value) ? Rows(value) : OfOther(value) ? until_[mode][value.step] : kNever;
        for (const auto& part : value.parts) out = std::max(out, Until(*part, mode));
        return out;
      }
    }
  }

  // The most that the end of a moment, or of a day in a time zone, lies after the one that is measured from.
  Span Of(const Value& value, Mode mode) const {
    detail::CheckStack();
    const bool day = value.type.kind == Kind::Date;
    if (value.type.kind != Kind::Instant && !(day && !value.type.zone.empty())) return kAlways;
    switch (value.op) {
      case Op::Source: case Op::Key: {
        const auto* timed = TableOfTime(value);
        if (!timed) return kAlways;
        return Plus(OfTime(*timed, mode), timed->period ? -Span{LeastRestOfPeriod(*timed->period, !day)} : 0);
      }
      case Op::Own: return ends_[mode][value.step];
      case Op::Found: {
        const auto& lookup = std::get<Lookup>(table_.steps[value.step]);
        if (value.index != above_[lookup.table].time || !lookup.upper) return kAlways;
        return day && !lookup.through ? BeforeDay(*lookup.upper, mode) : Of(*lookup.upper, mode);
      }
      case Op::Add: case Op::Subtract: {
        if (day) {
          const auto [months, days] = MonthsAndDays(value.parts[1]->text);
          if (value.op == Op::Subtract && (months || days)) return BeforeDay(*value.parts[0], mode);
          if (months) return kAlways;
          const auto added = Plus(Of(*value.parts[0], mode), Span{days} * Lengths(value.type.zone).step);
          const auto* timed = TableOfPeriod(*value.parts[0]);
          return timed && days <= LeastDaysAfterFirst(timed->period->length) ? std::min(added, OfTime(*timed, mode)) : added;  // A day of the same period.
        }
        const bool turned = value.parts[0]->type.kind == Kind::Duration;
        const auto &time = *value.parts[turned], &length = *value.parts[!turned];
        if (length.op != Op::Literal && length.op != Op::Given) return kAlways;
        const Span step{std::stoll(length.text)};
        return Plus(Of(time, mode), value.op == Op::Add ? step : -step);
      }
      case Op::Function: {
        const auto& of = *value.parts[0];
        // A moment comes no later than the end of its day, and no earlier than the beginning.
        if (IsDayOf(value)) return Plus(Of(of, mode), Lengths(value.type.zone).longest);
        if (FloorsToPeriod(value) || FloorsBy(value)) return Of(of, mode);  // The beginning of a period that has begun by then.
        // A day ends no later than the next one begins, and a time in it comes no later than its end.
        if (value.text == "midnight") return BeforeDay(of, mode);
        if (value.text == "instant") return Of(of, mode);
        if (value.text != "least" && value.text != "greatest") return kAlways;
        return OfSome(value.parts, mode, value.text == "least");
      }
      case Op::If: return OfSome({value.parts[1], value.parts[2]}, mode, false);
      case Op::Prior: return IsTime(*value.parts[0]) ? Of(*value.parts[0], mode) : kAlways;  // No row before has a later time.
      case Op::Otherwise: return OfSome(value.parts, mode, false);
      default: return kAlways;
    }
  }

  // The value without the names that it has in this table.
  const Value& Named(const Value& value) const {
    const auto* at = &value;
    while (at->op == Op::Own) at = std::get<ValuePtr>(table_.steps[at->step]).get();
    return *at;
  }
  // The table of which the value is the time: this one, or its source.
  const TableCore* TableOfTime(const Value& value) const {
    return value.op == Op::Source && value.index == source_.time ? &source_ : value.op == Op::Key && value.index == table_.time ? &table_ : nullptr;
  }
  // The moment of which the value is the day in this time zone, or the value itself.
  const Value& MomentOf(const Value& value, const std::string& zone) const {
    const auto& at = Named(value);
    return IsDayOf(at) && at.type.zone == zone ? Named(*at.parts[0]) : at;
  }
  // The table whose time begins a period with the value, or with a moment of that day.
  const TableCore* TableOfPeriod(const Value& value) const {
    const auto* timed = TableOfTime(MomentOf(value, value.type.zone));
    return timed && timed->period && (value.type.kind == Kind::Instant || value.type.zone == timed->period->zone) ? timed : nullptr;
  }
  // The same as Of() for the end of the time of such a table, or of its period.
  Span OfTime(const TableCore& timed, Mode mode) const {
    if (&timed == &table_ || mode == kSource || table_.kind == TableCore::Kind::Rows) return 0;
    return table_.time ? Span{table_.delay} - source_.delay : kAlways;  // A member of a group comes so much later at most.
  }
  // Whether it is certainly the beginning of such a period. Before and after one there are others, a whole number of them away.
  bool Begins(const Value& value, const Period& period) const {
    for (const auto* at = &value;; at = at->parts[0].get()) {
      at = &MomentOf(*at, period.zone);
      if (FloorsToPeriod(*at)) return Divides(period, PeriodOf(*at));
      if (const auto* timed = TableOfPeriod(*at)) return Divides(period, *timed->period);
      if ((at->op != Op::Add && at->op != Op::Subtract) || at->type.kind != Kind::Date || !Divides(period, {at->parts[1]->text, period.zone})) return false;
    }
  }
  // The most that the last of these periods before the one that begins with the value ends after the one that is measured from.
  Span BeforePeriod(const Value& beginning, const Period& period, Mode mode) const {
    return beginning.type.kind == Kind::Date ? BeforeDay(beginning, mode) : Plus(Of(beginning, mode), Lengths(period.zone).back);
  }
  // The same for the period in which the time lies.
  Span InPeriod(const Value& time, const Period& period, Mode mode) const {
    const auto& at = Named(time);
    if (const auto* timed = TableOfPeriod(at); timed && Divides(period, *timed->period)) return OfTime(*timed, mode);
    // Each day before the beginning of a period lies in an earlier one.
    if (at.op == Op::Subtract && at.type.kind == Kind::Date && MonthsAndDays(at.parts[1]->text) != std::pair<int64_t, int64_t>{} && Begins(*at.parts[0], period)) return BeforePeriod(*at.parts[0], period, mode);
    return Plus(Of(at, mode), RestOfPeriod(period, at.type.kind == Kind::Instant));
  }

  // The most that the end of the day before this one lies after the one that is measured from. Those of earlier days come no later.
  Span BeforeDay(const Value& day, Mode mode) const {
    const auto* at = &day;
    while (true) {
      if (at->type.zone.empty()) return kAlways;
      if (at->op == Op::Own) at = std::get<ValuePtr>(table_.steps[at->step]).get();
      else if (FloorsToPeriod(*at)) at = at->parts[0].get();  // The first day of a period is no later than any day in it.
      else break;
    }
    // The day before the next period is the last one of this period.
    if (at->op == Op::Add)
      if (const auto* timed = TableOfPeriod(*at->parts[0]); timed && at->parts[1]->text == timed->period->length) return OfTime(*timed, mode);
    // Any moment of a day comes after the end of the day before, but for so much where a date can come back.
    if (IsDayOf(*at)) return Plus(Of(*at->parts[0], mode), Lengths(at->type.zone).back);
    return Of(*at, mode);
  }

  // A length of time of which the moment is a whole multiple since 1970, or 0 if none is known.
  int64_t Multiple(const Value& value) const {
    detail::CheckStack();
    switch (value.op) {
      case Op::Source: return value.index == source_.time ? source_.multiple : 0;
      case Op::Key: return Multiple(*table_.columns[value.index].value);
      case Op::Own: return multiples_[value.step];
      case Op::Function: return FloorsBy(value) ? std::stoll(value.parts[1]->text) : 0;
      case Op::Add: case Op::Subtract: {
        const auto& length = *value.parts[1];
        if (value.type.kind != Kind::Instant || (length.op != Op::Literal && length.op != Op::Given) || length.type.kind != Kind::Duration) return 0;
        const auto multiple = Multiple(*value.parts[0]);
        return multiple && std::stoll(length.text) % multiple == 0 ? multiple : 0;
      }
      default: return 0;
    }
  }

  // In words, what makes a value depend on data that come more than `limit` later.
  Reason Why(const Value& value, Mode mode, Span limit) const {
    for (const auto* at = &value;;) {
      const auto late = [&](const std::vector<ValuePtr>& parts) {
        const auto part = std::ranges::find_if(parts, [&](const auto& p) { return Until(*p, mode) > limit; });
        return part == parts.end() ? nullptr : part->get();
      };
      if (at->op == Op::Source) return Late(source_, at->index);
      if (at->op == Op::Own) {
        at = std::get<ValuePtr>(table_.steps[at->step]).get();
        continue;
      }
      if (LooksAlong(*at) && Rows(*at) > limit) return Forward(*at);
      if (at->op != Op::Found) {
        if (const auto* part = late(at->parts)) {
          at = part;
          continue;
        }
        if (!OfOther(*at)) return {{0, 0}, "it depends on later data", ""};
      }
      const auto& lookup = std::get<Lookup>(table_.steps[at->step]);
      const auto& other = above_[lookup.table];
      if (at->op == Op::Found && Foreign(other, at->index) > limit) return Late(other, at->index);
      if (const auto* part = late(Parts(lookup))) {
        at = part;
        continue;
      }
      // A constant table has no row that comes later, whatever its cut is, and maybe no time.
      if (other.status == Status::Constant || (other.status == Status::Timed && Cut(lookup, mode) <= limit)) return {lookup.place, "the condition for the rows of '" + other.name + "' depends on later data", ""};
      return Beyond(lookup, mode, limit);
    }
  }

  std::string TimeName() const { return table_.columns[*table_.time].name; }
  // In words, when a row of a table is known: so long after its time, or at the end of its period, or so long after that.
  static std::string WhenKnown(const TableCore& table, const std::string& time) {
    const auto after = table.delay ? Shown(table.delay) + " after " : "at ";
    return after + (table.period ? "the end of its " + InWords(*table.period) : time);
  }

 private:
  static std::string InWords(const Period& period) {
    const auto [months, days] = MonthsAndDays(period.length);
    return months == 12 ? "year" : months == 3 ? "quarter" : months ? "month" : days == 7 ? "week" : "day";
  }
  // As a program writes it: the first day after the day or the period of a row.
  static std::string DayAfter(const TableCore& table) {
    const auto& time = table.columns[*table.time];
    return (time.type.kind == Kind::Date ? time.name : "date(" + time.name + ", \"" + table.period->zone + "\")") + " + 1 " + (table.period ? InWords(*table.period) : "day");
  }
  // The moment from which on a row is known, but for the delay of its table.
  static std::string EndOf(const TableCore& table) {
    const auto& time = table.columns[*table.time];
    if (time.type.kind == Kind::Instant && !table.period) return time.name;
    return "midnight(" + DayAfter(table) + ", \"" + (table.period ? table.period->zone : time.type.zone) + "\")";
  }
  // The table whose time begins a period, if the value is so much later than that time.
  const TableCore* AfterBeginning(const Value& value) const {
    bool later = false;
    for (const auto* at = &Named(value);; at = &Named(*at->parts[0])) {
      if (const auto* timed = TableOfTime(*at)) return later && timed->period ? timed : nullptr;
      later |= at->op == Op::Add;
      if (at->op != Op::Add && !IsDayOf(*at) && !FloorsToPeriod(*at) && !(at->op == Op::Function && (at->text == "midnight" || at->text == "instant"))) return nullptr;
    }
  }
  const TableCore* AfterBeginning(const Lookup& lookup) const {
    const auto& other = above_[lookup.table];
    if (lookup.known) return AfterBeginning(*lookup.known);
    if (lookup.upper) return AfterBeginning(*lookup.upper);
    for (std::size_t k = 0; lookup.by_key && k < lookup.keys.size(); ++k)
      if (other.keys[k] == other.time) return AfterBeginning(*lookup.keys[k]);
    return nullptr;
  }

  // Why the cut of a lookup into a table that is not constant lets through what is not known yet.
  Reason Beyond(const Lookup& lookup, Mode mode, Span limit) const {
    const auto& other = above_[lookup.table];
    if (other.status == Status::Open) return {lookup.place, "'" + other.name + "' is complete only at the end of the data", ""};
    const auto end = Cut(lookup, mode);
    auto example = "write `" + lookup.example + "`";
    const auto& type = other.columns[*other.time].type;
    const auto* begun = AfterBeginning(lookup);
    const bool whole = begun && (type.kind == Kind::Instant ? !other.period : type.zone == begun->period->zone && (!other.period || Divides(*other.period, *begun->period)));
    if (whole && Plus(OfTime(*begun, mode), other.delay) <= limit) {
      const auto period = InWords(*begun->period);
      const auto& zone = begun->period->zone;
      example = "a " + period + " can end before that: write `before " + (type.kind == Kind::Date ? DayAfter(*begun) : EndOf(*begun)) + "` for ";
      const auto back = type.kind == Kind::Instant ? Lengths(zone).back : 0;
      example += back ? "what comes before that midnight, after which a day in " + zone + " can come back for " + Shown(back) : "the whole " + period;
    } else {
      begun = nullptr;
    }
    if (end >= kAlways) return {lookup.place, "the rows of '" + other.name + "' have no end in time that can be compared with this row", example};
    const auto text = "it uses rows of '" + other.name + "' that can become known up to " + Shown(limit <= kNever ? end : end - limit) + " after this row";
    if (begun) return {lookup.place, text, example};
    const auto by = "write `known by " + EndOf(mode == kSource ? source_ : table_) + "`";
    const auto& period = other.period;
    if (const auto& zone = period ? period->zone : type.zone;
        !zone.empty() && !lookup.through && !other.delay && Lengths(zone).back && (!period || (lookup.upper && Begins(*lookup.upper, *period))))
      return {lookup.place, text, "a day in " + zone + " can come back for " + Shown(Lengths(zone).back) + " after it seemed over: " + by};
    if (!other.delay && !period) return {lookup.place, text, example};
    return {lookup.place, text, "a row of '" + other.name + "' is known " + WhenKnown(other, "its time") + ": " + by + " at the end of the cut"};
  }

  // Whether it is the time of the row itself.
  bool IsTime(const Value& value) const {
    const auto* at = &value;
    while (at->op == Op::Own) at = std::get<ValuePtr>(table_.steps[at->step]).get();
    return at->op == Op::Source ? table_.kind == TableCore::Kind::Rows && at->index == source_.time : at->op == Op::Key && at->index == table_.time;
  }

  // When the rows that a value looks along are known. In a series no row before another one has a later time.
  Span Rows(const Value& value) const {
    using Rows = Window::Kind;
    if (value.op == Op::Prior) return table_.delay;
    if (value.op == Op::Next) return kAlways;
    switch (value.window.kind) {
      case Rows::LastRows: case Rows::LastTime: case Rows::History: return table_.delay;
      case Rows::Within: {
        const auto peers = value.parts.begin() + static_cast<std::ptrdiff_t>(Arguments(value));
        return std::any_of(peers, peers + static_cast<std::ptrdiff_t>(value.window.peers), [&](const auto& peer) { return IsTime(*peer); }) ? table_.delay : kAlways;
      }
      default: return kAlways;
    }
  }
  Reason Forward(const Value& value) const {
    if (value.op != Op::Next && value.window.kind == Window::Kind::Within)
      return {{0, 0}, "`within` takes rows of all times", "write `history of` for the rows up to this one, or put `" + TimeName() + "` among the values of `within` for those of the same time"};
    return {{0, 0}, "`next` looks at rows that come after this one", ""};
  }

  // A column of a row of another table, apart from when that row is known.
  static Span Foreign(const TableCore& table, std::size_t column) { return table.status == Status::Open || table.columns[column].hindsight ? kAlways : kNever; }

  static Reason Late(const TableCore& table, std::size_t column) {
    if (table.status == Status::Open) return {{0, 0}, "'" + table.name + "' is complete only at the end of the data", ""};
    return {{0, 0}, "'" + table.columns[column].name + "' of '" + table.name + "' is marked `hindsight`", ""};
  }

  static std::vector<ValuePtr> Parts(const Lookup& lookup) {
    auto parts = lookup.keys;
    for (const auto& bound : {lookup.lower, lookup.upper, lookup.known})
      if (bound) parts.push_back(bound);
    return parts;
  }

  Span OfLookup(const Lookup& lookup, Mode mode) const {
    Span out = kNever;
    for (const auto& part : Parts(lookup)) out = std::max(out, Until(*part, mode));
    const auto status = above_[lookup.table].status;
    return status == Status::Constant ? out : status == Status::Open ? kAlways : std::max(out, Cut(lookup, mode));
  }

  // When all rows that a cut lets through are known.
  Span Cut(const Lookup& lookup, Mode mode) const {
    const auto& other = above_[lookup.table];
    auto out = kAlways;
    if (lookup.known) out = Of(*lookup.known, mode);
    // A time in the key is a cut, too.
    for (std::size_t k = 0; lookup.by_key && k < lookup.keys.size(); ++k)
      if (other.keys[k] == other.time) out = std::min(out, Plus(other.period ? InPeriod(*lookup.keys[k], *other.period, mode) : Of(*lookup.keys[k], mode), other.delay));
    if (!lookup.upper) return out;
    if (const auto& period = other.period) {
      const auto& upper = *lookup.upper;
      if (lookup.through) return std::min(out, Plus(InPeriod(upper, *period, mode), other.delay));
      if (Begins(upper, *period)) return std::min(out, Plus(BeforePeriod(upper, *period, mode), other.delay));
      const bool day = upper.type.kind == Kind::Date;
      return std::min(out, Plus(Plus(day ? BeforeDay(upper, mode) : Of(upper, mode), RestOfPeriod(*period, !day)), other.delay));
    }
    if (other.columns[*other.time].type.kind == Kind::Date)
      return std::min(out, Plus(lookup.through ? Of(*lookup.upper, mode) : BeforeDay(*lookup.upper, mode), other.delay));
    // On a grid the row before a point is a whole step before it.
    const auto multiple = lookup.through || !other.multiple ? 0 : Multiple(*lookup.upper);
    const Span step = multiple && multiple % other.multiple == 0 ? other.multiple : 0;
    return std::min(out, Plus(Of(*lookup.upper, mode), other.delay - step));
  }

  // One of several moments, or the least of them.
  Span OfSome(const std::vector<ValuePtr>& parts, Mode mode, bool least) const {
    Span out = kNever;
    std::optional<Span> present;
    for (const auto& part : parts) {
      const auto end = Of(*part, mode);
      out = std::max(out, end);
      if (!part->type.optional) present = present ? std::min(*present, end) : end;
    }
    return least && present ? *present : out;  // The least is at most each of those that are there.
  }

  const DayLengths& Lengths(const std::string& zone) const {
    const auto [at, added] = lengths_.try_emplace(zone);
    if (added) at->second = LengthsOfDays(zone);
    return at->second;
  }

  const TableCore& table_;
  const Core& above_;
  const TableCore& source_;
  mutable std::map<std::string, DayLengths> lengths_;
  // Of the steps, for each mode.
  std::array<std::vector<Span>, 2> until_;
  std::array<std::vector<Span>, 2> ends_;
  std::vector<int64_t> multiples_;
};
}  // namespace

void Settle(TableCore& table, const Core& above, std::vector<Place>* needless) {
  if (table.kind == TableCore::Kind::Input) {
    table.status = table.clock ? Status::Timed : Status::Constant;
    return;
  }
  const auto& source = above[table.source];
  const auto whole = "write `hindsight table " + table.name + "` if that is meant";
  if (needless && !table.clock) {
    for (auto& column : table.columns)
      if (std::exchange(column.hindsight, false) && !column.from_all) needless->push_back(column.place);
    table.hindsight = false;
  }
  const auto marked = std::ranges::find(table.columns, true, &Column::hindsight);
  if (table.hindsight) {
    if (!table.clock) Refuse(table.place, "'" + table.name + "' has no time, so nothing in it can be too early", "leave out `hindsight`");
    if (marked != table.columns.end()) Refuse(marked->place, "all of '" + table.name + "' is marked already", "leave out this `hindsight`");
    table.status = Status::Open;
    return;
  }
  if (!table.clock) {
    if (marked != table.columns.end()) Refuse(marked->place, "'" + table.name + "' has no time, so nothing in it can be too early", "leave out `hindsight`");
    const auto constant = [&](const Step& step) { return !std::holds_alternative<Lookup>(step) || above[std::get<Lookup>(step).table].status == Status::Constant; };
    table.status = source.status == Status::Constant && std::ranges::all_of(table.steps, constant) ? Status::Constant : Status::Open;
    return;
  }
  if (source.status == Status::Open) Refuse(table.place, "'" + table.name + "' has a time, but '" + source.name + "' is complete only at the end of the data", whole);
  table.status = Status::Timed;
  Known known(table, above);
  const bool rows = table.kind == TableCore::Kind::Rows;
  const auto after = [](const Reason& reason) { return reason.advice.empty() ? "" : reason.advice + ", or "; };
  // What decides which rows there are.
  const auto check = [&](const Value& value, const std::string& what, Place place) {
    const auto mode = rows ? Known::kRow : Known::kSource;
    const Span limit = rows ? table.delay : source.delay;
    if (known.Until(value, mode) <= limit) return;
    const auto reason = known.Why(value, mode, limit);
    Refuse(reason.place.line ? reason.place : place, what + " looks ahead: " + reason.text, after(reason) + whole);
  };
  for (const auto& condition : table.where) check(*condition, "`where`", table.place);
  const auto end = [&](const Value& value, const std::string& what, Place place) {
    if (known.Until(value, Known::kRow) <= table.delay) return;
    const auto reason = known.Why(value, Known::kRow, table.delay);
    Refuse(reason.place.line ? reason.place : place, what + " looks ahead: " + reason.text, after(reason) + whole);
  };
  for (const auto& condition : table.having) end(*condition.value, "`having`", condition.place);
  for (const auto& key : table.sort) end(*key.value, "`sort by`", key.place);
  if (table.first) {
    const auto time = known.TimeName();
    if (std::ranges::find(table.for_each, *table.time) == table.for_each.end())
      Refuse(table.first_place, "which rows are the first is settled only at the end of the data", "write `first " + std::to_string(*table.first) + " rows for each " + time + "`, or " + whole);
    for (const auto column : table.for_each) end(*table.columns[column].value, "`for each " + table.columns[column].name + "`", table.first_place);
  }
  for (const auto key : table.keys)
    if (!rows) check(*table.columns[key].value, "the group key '" + table.columns[key].name + "'", table.columns[key].place);
  for (std::size_t c = rows ? 0 : table.keys.size(); c < table.columns.size(); ++c) {
    auto& column = table.columns[c];
    const bool late = known.Until(*column.value, Known::kRow) > table.delay;
    if (late && !column.hindsight) {
      const auto reason = known.Why(*column.value, Known::kRow, table.delay);
      const auto time = known.TimeName();
      Refuse(reason.place.line ? reason.place : column.place,
             "'" + column.name + "' is not known yet when its row is (" + Known::WhenKnown(table, time) + "): " + reason.text,
             after(reason) + "write `hindsight " + column.name + " = …` if that is meant");
    }
    if (!late && column.hindsight) {
      if (needless && !column.from_all) needless->push_back(column.place);
      else if (!column.from_all) Refuse(column.place, "'" + column.name + "' is known with its row and needs no `hindsight`", "leave out the mark");
      column.hindsight = false;
    }
  }
  if (table.time) table.multiple = known.Multiple(*table.columns[*table.time].value);
}
}  // namespace quixote::sancho
