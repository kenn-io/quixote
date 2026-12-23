// SPDX-License-Identifier: MIT
#include "expression_reuse.h"

#include <algorithm>
#include <functional>
#include <string>
#include <utility>

namespace quixote::detail {
namespace {
bool IsLeaf(const BoundExpr& e) { return e.op == Op::Column || e.op == Op::Literal || e.op == Op::TypedNull; }

// The work of one operator, without its operands. A plain addition or comparison of whole numbers
// is one tight loop, and its consumer often takes it into its own. Reading such a result back from
// memory is no faster. Everything else looks at one row after the other.
uint64_t Work(const BoundExpr& e) {
  if (IsLeaf(e)) return 0;
  return e.op >= Op::IfElse || e.type.is_nested() || ExtendedOp(e) ? 4 : 1;
}
constexpr uint64_t kWorthKeeping = 4;

// Gives equal expressions one number, and their parts smaller ones.
class Numbering {
 public:
  struct Kind {
    const BoundExpr* node;
    std::vector<uint32_t> parts;
    uint64_t work;
  };
  std::vector<Kind> kinds;
  std::unordered_map<const BoundExpr*, uint32_t> numbers;

  uint32_t Of(const BoundExpr& e) {
    CheckStack();
    if (const auto known = numbers.find(&e); known != numbers.end()) return known->second;
    std::vector<uint32_t> parts;
    for (const auto* part : {&e.left, &e.right, &e.otherwise}) parts.push_back(*part ? Of(**part) : RepeatedParts::kNone);
    for (const auto& field : e.fields) parts.push_back(Of(*field));
    size_t hash = std::hash<std::string>{}(e.text);
    const auto mix = [&](uint64_t value) { hash = (hash ^ value) * 0x9e3779b97f4a7c15ULL; hash ^= hash >> 29; };
    mix(static_cast<uint64_t>(e.op)); mix(e.column); mix(static_cast<uint64_t>(e.value));
    mix(static_cast<uint64_t>(e.decimal)); mix(static_cast<uint64_t>(e.length));
    if (e.membership) mix(HashOf(*e.membership));
    for (const auto part : parts) mix(part);
    auto& same_hash = by_hash_[hash];
    for (const auto known : same_hash)
      if (kinds[known].parts == parts && SameOperator(*kinds[known].node, e)) return numbers[&e] = known;
    uint64_t work = Work(e);
    for (const auto part : parts)
      if (part != RepeatedParts::kNone) work = std::min(work + kinds[part].work, uint64_t{1} << 32);
    const auto number = static_cast<uint32_t>(kinds.size());
    kinds.push_back({&e, std::move(parts), work});
    same_hash.push_back(number);
    return numbers[&e] = number;
  }

 private:
  // Without what is below the nodes. A compiled pattern or time format follows from the text and,
  // for a replacement, from the operand on the right.
  static bool SameOperator(const BoundExpr& a, const BoundExpr& b) {
    return a.op == b.op && a.type == b.type && a.nullable == b.nullable && a.column == b.column &&
           a.value == b.value && a.decimal == b.decimal && a.text == b.text && a.length == b.length &&
           (a.membership == b.membership || (a.membership && b.membership && *a.membership == *b.membership));
  }
  // Of the ends of the sorted list, as it can be very long.
  static uint64_t HashOf(const InList& list) {
    uint64_t hash = list.integers.size() * 31 + list.strings.size();
    if (!list.integers.empty())
      hash = hash * 31 + static_cast<uint64_t>(list.integers.front()) * 7 + static_cast<uint64_t>(list.integers.back());
    if (!list.strings.empty())
      hash = hash * 31 + std::hash<std::string>{}(list.strings.front()) * 7 + std::hash<std::string>{}(list.strings.back());
    return hash;
  }
  std::unordered_map<size_t, std::vector<uint32_t>> by_hash_;
};
}  // namespace

std::unique_ptr<const RepeatedParts> RepeatedParts::Find(const BoundPlan& plan) {
  Numbering numbering;
  std::vector<uint32_t> outputs, predicates;
  std::vector<std::shared_ptr<const BoundExpr>> roots;
  const auto add = [&](const std::shared_ptr<const BoundExpr>& root, std::vector<uint32_t>& to) {
    if (!root) return;
    to.push_back(numbering.Of(*root));
    roots.push_back(root);
  };
  for (const auto& key : plan.keys) add(key, outputs);
  for (const auto& value : plan.values)
    if (!plan.aggregate) add(value, outputs);
    else if (!IsDistinctAggregate(value->op)) add(value->left, outputs);
  for (const auto& predicate : plan.predicates) add(predicate, predicates);

  auto result = std::make_unique<RepeatedParts>();
  std::unordered_map<uint32_t, uint32_t> kept;  // From numbers to ids.
  const auto count = [&](std::span<const uint32_t> of) {
    std::vector<uint64_t> readers(numbering.kinds.size());
    for (const auto root : of) ++readers[root];
    std::vector<std::pair<uint32_t, uint32_t>> found;
    // Readers have larger numbers than what they read.
    for (auto n = static_cast<uint32_t>(readers.size()); n-- > 0;) {
      const auto& kind = numbering.kinds[n];
      if (!readers[n] || IsLeaf(*kind.node)) continue;
      const bool keep = readers[n] > 1 && kind.work >= kWorthKeeping && !kind.node->type.is_nested();
      if (keep) found.emplace_back(n, static_cast<uint32_t>(std::min<uint64_t>(readers[n], kNone)));
      for (const auto part : kind.parts)
        if (part != kNone) readers[part] = std::min(readers[part] + (keep ? 1 : readers[n]), uint64_t{1} << 32);
    }
    return found;
  };
  const auto shared_outputs = count(outputs);
  std::vector<std::vector<std::pair<uint32_t, uint32_t>>> shared_predicates;
  for (const auto& predicate : predicates) shared_predicates.push_back(count({&predicate, 1}));
  const auto number = [&](const auto& found) {
    for (const auto& [n, reads] : found) kept.try_emplace(n, static_cast<uint32_t>(kept.size()));
  };
  number(shared_outputs);
  for (const auto& found : shared_predicates) number(found);
  if (kept.empty()) return {};

  const auto reads = [&](const auto& found) {
    Reads all(kept.size());
    for (const auto& [n, times] : found) all[kept.at(n)] = times;
    return all;
  };
  if (!shared_outputs.empty()) result->outputs_ = reads(shared_outputs);
  for (size_t i = 0; i < predicates.size(); ++i)
    if (!shared_predicates[i].empty()) result->predicates_.emplace(plan.predicates[i].get(), reads(shared_predicates[i]));
  for (const auto& [node, n] : numbering.numbers)
    if (const auto id = kept.find(n); id != kept.end()) result->ids_.emplace(node, id->second);
  // Parts have smaller numbers than what they are in.
  std::vector<bool> with(numbering.kinds.size());
  for (uint32_t n = 0; n < with.size(); ++n)
    with[n] = std::ranges::any_of(shared_outputs, [&](const auto& found) { return found.first == n; }) ||
              std::ranges::any_of(numbering.kinds[n].parts, [&](uint32_t part) { return part != kNone && with[part]; });
  for (const auto& root : roots) if (with[numbering.numbers.at(root.get())]) result->with_parts_.insert(root.get());
  result->count_ = kept.size();
  result->alive_ = std::move(roots);
  return result;
}

void DeleteKeptResults::operator()(KeptResults* results) const noexcept { delete results; }

KeptResults::KeptResults(const RepeatedParts& parts, std::pmr::memory_resource* resource,
                         std::shared_ptr<const BudgetState> budget, uint64_t most_bytes)
    : parts_(parts), resource_(resource), budget_(std::move(budget)), most_bytes_(most_bytes), entries_(parts.size()) {}

void KeptResults::Begin(const RepeatedParts::Reads& reads, const Rows& rows) {
  for (size_t id = 0; id < entries_.size(); ++id) {
    entries_[id].held.reset();
    entries_[id].left = reads[id];
  }
  reads_ = &reads;
  rows_ = rows;
}

void KeptResults::End() noexcept {
  reads_ = nullptr;
  for (auto& entry : entries_) entry.held.reset();
}

// Views into the slots stay valid: the vectors only change their owner.
void KeptResults::Held::Swap(KernelScratch& scratch, size_t first, size_t count) {
  while (slots.size() < count) slots.emplace_back(slots.get_allocator().resource());
  while (scratch.slots.size() < first + count) scratch.slots.emplace_back(scratch.slots.get_allocator().resource());
  for (size_t i = 0; i < count; ++i) std::swap(slots[i], scratch.slots[first + i]);
  bytes = 0;
  for (const auto& slot : slots) bytes += slot.Bytes();
}

void KeptResults::LendBuffers(KernelScratch& scratch) {
  // What lies above is no longer read.
  for (size_t i = scratch.next; i < scratch.slots.size(); ++i) scratch.slots[i].keeps.reset();
  if (const auto* unused = Unused()) (*unused)->Swap(scratch, scratch.next, (*unused)->slots.size());
}

bool KeptResults::Keep(KernelScratch& scratch, size_t first, Entry& entry) {
  const auto left = std::exchange(entry.left, 0);
  uint64_t all = 0;
  for (size_t i = first; i < scratch.next; ++i) {
    // A nested value does not say how large it is.
    if (scratch.slots[i].nested) return false;
    all += scratch.slots[i].Bytes();
  }
  if (MemoryIsShort()) {
    DropUnused();
    return false;
  }
  for (const auto& held : pool_) all += held->bytes;
  auto* to = Unused();
  if (to) all -= (*to)->bytes;
  if (all > most_bytes_) return false;
  if (!to) to = &pool_.emplace_back(std::allocate_shared<Held>(std::pmr::polymorphic_allocator<Held>(resource_), resource_));
  (*to)->Swap(scratch, first, scratch.next - first);
  scratch.next = first;
  entry.held = *to;
  entry.left = left;
  return true;
}

Vector KeptResults::Read(KernelScratch& scratch, Entry& entry) {
  const auto result = entry.result;
  // The reader's slot holds the result as long as the reader uses it, or a text that borrows from it.
  const auto slot = scratch.next++;
  if (slot == scratch.slots.size()) scratch.slots.emplace_back(resource_);
  scratch.slots[slot].keeps = entry.held;
  if (!--entry.left) {
    // The slot is now the only owner.
    if (MemoryIsShort()) std::erase(pool_, entry.held);
    entry.held.reset();
  }
  return result;
}
}  // namespace quixote::detail
