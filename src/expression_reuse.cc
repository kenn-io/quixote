// SPDX-License-Identifier: MIT
#include "expression_reuse.h"

#include <algorithm>
#include <array>
#include <functional>
#include <string>
#include <utility>

namespace quixote::detail {
namespace {
bool IsLeaf(const BoundExpr& e) { return IsLeaf(e.op); }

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
    std::array<uint32_t, 3> operands;
    std::vector<uint32_t> fields;
    uint64_t work;
    uint32_t same_hash;  // Another kind with the same hash, or kNone.

    void ForEachPart(auto&& visit) const {
      for (const auto part : operands) if (part != RepeatedParts::kNone) visit(part);
      for (const auto part : fields) visit(part);
    }
  };
  std::vector<Kind> kinds;
  std::unordered_map<const BoundExpr*, uint32_t> numbers;

  uint32_t Of(const BoundExpr& e) {
    CheckStack();
    if (const auto known = numbers.find(&e); known != numbers.end()) return known->second;
    const auto operand = [&](const auto& part) { return part ? Of(*part) : RepeatedParts::kNone; };
    Kind kind{&e, {operand(e.left), operand(e.right), operand(e.otherwise)}, {}, Work(e), RepeatedParts::kNone};
    // Not the casts of the parts of a nested value: they read another value in each cast.
    for (const auto& field : e.fields) kind.fields.push_back(Of(*field));
    size_t hash = std::hash<std::string>{}(e.text);
    const auto mix = [&](uint64_t value) { hash = (hash ^ value) * 0x9e3779b97f4a7c15ULL; hash ^= hash >> 29; };
    mix(static_cast<uint64_t>(e.op)); mix(e.column); mix(static_cast<uint64_t>(e.value));
    mix(static_cast<uint64_t>(e.decimal)); mix(static_cast<uint64_t>(e.length));
    if (e.membership) mix(HashOf(*e.membership));
    kind.ForEachPart([&](uint32_t part) {
      mix(part);
      kind.work = std::min(kind.work + kinds[part].work, uint64_t{1} << 32);
    });
    auto& first = by_hash_.try_emplace(hash, RepeatedParts::kNone).first->second;
    for (auto known = first; known != RepeatedParts::kNone; known = kinds[known].same_hash)
      if (kinds[known].operands == kind.operands && kinds[known].fields == kind.fields && SameOperator(*kinds[known].node, e))
        return numbers[&e] = known;
    kind.same_hash = std::exchange(first, static_cast<uint32_t>(kinds.size()));
    kinds.push_back(std::move(kind));
    return numbers[&e] = first;
  }

 private:
  // Without what is below the nodes. A compiled pattern or time format follows from the text and,
  // for a replacement, from the operand on the right.
  static bool SameOperator(const BoundExpr& a, const BoundExpr& b) {
    return a.op == b.op && a.type == b.type && a.nullable == b.nullable && a.column == b.column &&
           a.value == b.value && a.decimal == b.decimal && a.text == b.text && a.length == b.length &&
           (a.membership == b.membership || (a.membership && b.membership && *a.membership == *b.membership)) &&
           // For a cast, those of the parts follow from the types.
           (a.op != Op::ListApply || std::ranges::equal(a.part_casts, b.part_casts, [](const auto& x, const auto& y) { return BoundExprEqual(x, y); }));
  }
  // Of all values, or lists that differ in one value would all be compared with each other. The copies of an
  // expression share a list, which can be very long, so it is read once.
  uint64_t HashOf(const InList& list) {
    const auto [known, added] = list_hashes_.try_emplace(&list, list.integers.size() * 31 + list.strings.size());
    auto& hash = known->second;
    if (!added) return hash;
    const auto mix = [&](uint64_t value) { hash = (hash ^ value) * 0x9e3779b97f4a7c15ULL; hash ^= hash >> 29; };
    for (const auto value : list.integers) {
      mix(static_cast<uint64_t>(value));
      mix(static_cast<uint64_t>(value >> 64));
    }
    for (const auto& value : list.strings) mix(std::hash<std::string>{}(value));
    return hash;
  }
  std::unordered_map<size_t, uint32_t> by_hash_;
  std::unordered_map<const InList*, uint64_t> list_hashes_;
};

bool IsWorthKeeping(const Numbering::Kind& kind) {
  return !IsLeaf(*kind.node) && kind.work >= kWorthKeeping && !kind.node->type.is_nested() && !MakesSeries(*kind.node);
}

// Most stages have so few operators that none can stand there twice. This looks at no more than two of them.
bool CanRepeat(const BoundPlan& plan) {
  size_t operators = 0;
  const auto count = [&](const auto& self, const auto& e) -> void {
    if (!e || operators > 1 || IsLeaf(*e)) return;
    ++operators;
    self(self, e->left);
    self(self, e->right);
    self(self, e->otherwise);
    for (const auto& field : e->fields) self(self, field);
  };
  for (const auto& key : plan.keys) count(count, key);
  for (const auto& value : plan.values) {
    if (plan.aggregate) count(count, value->left);
    else count(count, value);
  }
  for (const auto& predicate : plan.predicates) count(count, predicate);
  return operators > 1;
}
}  // namespace

std::unique_ptr<const RepeatedParts> RepeatedParts::Find(const BoundPlan& plan) {
  if (!CanRepeat(plan)) return {};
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

  const auto& kinds = numbering.kinds;
  std::unordered_map<uint32_t, uint32_t> kept;  // From numbers to ids.
  std::vector<uint64_t> readers(kinds.size());
  std::vector<uint32_t> reached;
  // The parts of the predicates, what the outputs read, and what they can take from a predicate. Of such a part they
  // need no smaller ones.
  std::vector<bool> tested(kinds.size()), needed(kinds.size()), carried(kinds.size());
  for (const auto root : predicates) tested[root] = true;
  for (const auto root : outputs) needed[root] = true;
  for (size_t n = kinds.size(); n-- > 0;) {
    const auto& kind = kinds[n];
    carried[n] = tested[n] && needed[n] && IsWorthKeeping(kind);
    kind.ForEachPart([&](uint32_t part) {
      if (tested[n]) tested[part] = true;
      if (needed[n] && !carried[n]) needed[part] = true;
    });
  }
  const auto count = [&](std::span<const uint32_t> of) {
    const auto reach = [&](uint32_t n) { if (!std::exchange(readers[n], 1)) reached.push_back(n); };
    for (const auto root : of) reach(root);
    for (size_t i = 0; i < reached.size(); ++i) kinds[reached[i]].ForEachPart(reach);
    // Readers have larger numbers than what they read.
    std::ranges::sort(reached, std::greater{});
    for (const auto n : reached) readers[n] = 0;
    for (const auto root : of) ++readers[root];
    Reads found;
    for (const auto n : reached) {
      const auto& kind = kinds[n];
      const auto reads = std::exchange(readers[n], 0);
      if (IsLeaf(*kind.node)) continue;
      const bool keep = carried[n] || (reads > 1 && IsWorthKeeping(kind));
      if (keep)
        found.emplace_back(kept.try_emplace(n, static_cast<uint32_t>(kept.size())).first->second,
                           static_cast<uint32_t>(std::min<uint64_t>(reads, kNone)));
      kind.ForEachPart([&](uint32_t part) {
        readers[part] = std::min(readers[part] + (keep ? 1 : reads), uint64_t{1} << 32);
      });
    }
    reached.clear();
    return found;
  };
  auto shared_outputs = count(outputs);
  std::unordered_map<const BoundExpr*, Reads> shared_predicates;
  for (size_t i = 0; i < predicates.size(); ++i)
    if (auto found = count({&predicates[i], 1}); !found.empty()) shared_predicates.emplace(plan.predicates[i].get(), std::move(found));
  if (kept.empty()) return {};

  auto result = std::make_unique<RepeatedParts>();
  result->outputs_ = std::move(shared_outputs);
  result->predicates_ = std::move(shared_predicates);
  for (const auto& [node, n] : numbering.numbers)
    if (const auto id = kept.find(n); id != kept.end()) result->ids_.emplace(node, id->second);
  result->count_ = kept.size();
  result->carried_.resize(kept.size());
  for (const auto& [n, id] : kept) result->carried_[id] = carried[n];
  result->alive_ = std::move(roots);
  return result;
}

void DeleteKeptResults::operator()(KeptResults* results) const noexcept { delete results; }

KeptResults::KeptResults(const RepeatedParts& parts, std::pmr::memory_resource* resource,
                         std::shared_ptr<const BudgetState> budget, uint64_t most_bytes)
    : parts_(parts), resource_(resource), budget_(std::move(budget)), most_bytes_(most_bytes),
      entries_(parts.size(), resource), pool_(resource) {}

void KeptResults::Attach(KernelScratch& scratch, const RepeatedParts& parts, std::pmr::memory_resource* resource,
                         const std::shared_ptr<BudgetState>& budget, size_t contexts) {
  const auto most = KeptResultBytes(budget->limit, contexts);
  const auto list = CheckedSize(parts.size(), sizeof(Entry));
  if (list > most / 4 || budget->Used() > budget->limit / 2) return;
  scratch.reuse.reset(new KeptResults(parts, resource, budget, most - list));
}

void KeptResults::Begin(const RepeatedParts::Reads& reads, const Rows& rows) {
  End();
  for (const auto& [id, times] : reads) entries_[id].left = times;
  reads_ = &reads;
  rows_ = rows;
  if (!carries_) return;
  if (&reads != &parts_.outputs()) {
    // The outputs are one more reader.
    for (const auto& [id, times] : reads) entries_[id].left += parts_.Carried(id);
  } else if (rows.begin == carried_rows_.begin && rows.count == carried_rows_.count && rows.narrow_decimals == carried_rows_.narrow_decimals) {
    for (const auto& [id, times] : reads) if (auto& entry = entries_[id]; entry.carried) {
      entry.held = entry.carried;
      entry.result = entry.carried_result;
    }
  }
}

void KeptResults::DropCarried() noexcept {
  if (!std::exchange(carries_, false)) return;
  for (auto& entry : entries_) entry.carried.reset();
  DropIfLarge();
}

void KeptResults::DropIfLarge() noexcept {
  uint64_t bytes = 0;
  for (const auto& held : pool_) bytes += held->bytes;
  if (bytes > most_bytes_ / 4) DropUnused();
}

void KeptResults::End() noexcept {
  if (!reads_) return;
  const auto& reads = *std::exchange(reads_, nullptr);
  const bool carry = carries_ && &reads != &parts_.outputs();
  for (const auto& [id, times] : reads) {
    auto& entry = entries_[id];
    if (carry && entry.held) {
      entry.carried = std::move(entry.held);
      entry.carried_result = entry.result;
      carried_rows_ = rows_;
    }
    entry.held.reset();
    entry.left = 0;
  }
}

void KeptResults::Trim(KernelScratch& scratch) noexcept {
  for (auto& slot : scratch.slots) slot.keeps.reset();
  DropIfLarge();
}

void KeptResults::Release() {
  for (auto& entry : entries_) {
    entry.held.reset();
    entry.carried.reset();
  }
  DropUnused();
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
  // Not into slots that the scratch does not have. No evaluation may ever come there, and then the buffers would
  // stay for nothing.
  const auto* unused = Unused();
  if (unused && scratch.next + (*unused)->slots.size() <= scratch.slots.size())
    (*unused)->Swap(scratch, scratch.next, (*unused)->slots.size());
}

bool KeptResults::Keep(KernelScratch& scratch, size_t first, Entry& entry) {
  const auto left = std::exchange(entry.left, 0);
  uint64_t all = 0;
  for (size_t i = first; i < scratch.next; ++i) {
    // A nested value does not say how large it is.
    if (scratch.slots[i].nested) return false;
    all += scratch.slots[i].Bytes();
  }
  if (MemoryIsShort()) return false;
  for (const auto& held : pool_) all += held->bytes;
  auto* to = Unused();
  if (to) all -= (*to)->bytes;
  if (all > most_bytes_ || (!to && pool_.size() == kMostResults)) return false;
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
