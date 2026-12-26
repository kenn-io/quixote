// SPDX-License-Identifier: MIT
#include "host_aggregate.h"
#include "grouping.h"
#include "kernels.h"
#include "profile.h"
#include "quixote/error.h"
#include <algorithm>
#include <array>
#include <atomic>
#include <deque>
#include <mutex>
#include <numeric>
#include <optional>
#include <utility>

namespace quixote::detail {
namespace {
using States = std::pmr::vector<void*>;

// Everything that the states and the groups allocate. When the query's limit is reached, the message says
// why this query did not go on with temporary files.
class StateMemory final : public std::pmr::memory_resource {
 public:
  StateMemory(const std::shared_ptr<QueryBudget>& budget, const HostGroupPlan& step) : resource_(budget), step_(step) {}

 private:
  void* do_allocate(size_t bytes, size_t alignment) override {
    try {
      return resource_.allocate(bytes, alignment);
    } catch (const EngineError& error) {
      if (error.code() != ErrorCode::ResourceLimit) throw;
      std::string names;
      for (const auto& call : step_.calls) {
        const auto name = "'" + call.aggregate->name + "'";
        if (names.find(name) == std::string::npos) names += (names.empty() ? "" : ", ") + name;
      }
      throw EngineError(error.code(), std::string(error.what()) + "; a GROUP BY with an aggregate function of the host (" +
                                          names + ") cannot use temporary files");
    }
  }
  void do_deallocate(void* p, size_t bytes, size_t alignment) override { resource_.deallocate(p, bytes, alignment); }
  bool do_is_equal(const memory_resource& other) const noexcept override { return this == &other; }
  BudgetResource resource_;
  const HostGroupPlan& step_;
};

// The places where one context makes the states of one call. The states can go to other contexts, so the
// places stay until the end of the step.
class StatePlaces {
 public:
  StatePlaces(std::pmr::memory_resource* memory, const AnyAggregate& function)
      : function_(function), blocks_(memory) {}
  StatePlaces(StatePlaces&&) = default;
  ~StatePlaces() {
    for (const auto& block : blocks_)
      blocks_.get_allocator().resource()->deallocate(block.data(), block.size(), function_.state_alignment);
  }
  // Adds this many new states, or fewer if the query ends meanwhile.
  void Make(QueryState& query, size_t count, States& states) {
    auto* memory = blocks_.get_allocator().resource();
    const auto size = function_.state_size;
    if (states.capacity() < states.size() + count) states.reserve(std::max(2 * states.capacity(), states.size() + count));
    while (count && !query.IsTerminal()) {
      if (blocks_.empty() || used_ == blocks_.back().size()) {
        const auto fit = std::min(blocks_.empty() ? 8 * size : 2 * blocks_.back().size(), kBlockBytes) / size;
        const auto bytes = CheckedSize(std::max<size_t>(fit, 1), size);
        blocks_.emplace_back();  // So that nothing can fail once there is a block.
        try {
          blocks_.back() = {static_cast<std::byte*>(memory->allocate(bytes, function_.state_alignment)), bytes};
        } catch (...) {
          blocks_.pop_back();
          throw;
        }
        used_ = 0;
      }
      auto* place = blocks_.back().data() + used_;
      const auto made = std::min({count, (blocks_.back().size() - used_) / size, kAtOnce});
      function_.create({.memory = memory}, place, made);
      used_ += made * size;
      count -= made;
      for (size_t i = 0; i < made; ++i) states.push_back(place + i * size);
    }
  }

 private:
  static constexpr size_t kBlockBytes = 256 << 10, kAtOnce = 256;
  const AnyAggregate& function_;
  std::pmr::vector<std::span<std::byte>> blocks_;
  size_t used_ = 0;  // bytes of the last block
};

// Groups with a state for each call. Destroys the states that it still has.
struct Groups {
  Groups(StateMemory& memory, const HostGroupPlan& step)
      : step(step), key_storage(&memory), groups(&memory, step.groups, &key_storage) {
    states.reserve(step.calls.size());
    for (size_t c = 0; c < step.calls.size(); ++c) states.emplace_back(&memory);
  }
  Groups(const Groups&) = delete;
  Groups& operator=(const Groups&) = delete;
  ~Groups() { Destroy(0, SIZE_MAX); }
  size_t size() const { return groups.size(); }
  const AnyAggregate& Function(size_t call) const { return step.calls[call].aggregate->function; }
  void Destroy(size_t begin, size_t count) noexcept {
    for (size_t c = 0; c < states.size(); ++c) {
      if (!Function(c).destroy) continue;
      const auto end = std::min(states[c].size(), count > SIZE_MAX - begin ? SIZE_MAX : begin + count);
      for (size_t g = begin; g < end; ++g)
        if (void* state = std::exchange(states[c][g], nullptr)) Function(c).destroy(state);
    }
  }
  const HostGroupPlan& step;
  GroupKeyStorage key_storage;
  GroupState groups;
  std::vector<States> states;  // For each call, one for each group. Null once another place has it.
};

uint64_t ColumnBytes(const Column& column) {
  uint64_t bytes = column.values.size() + column.validity.size() + column.offsets.size();
  if (column.children)
    for (const auto& child : column.children->columns) bytes += ColumnBytes(child);
  return bytes;
}

// Cuts groups by the hash of all their keys. GroupState::Partition can choose a part by the bits that also choose
// a key's place in the table. Then the keys of one part crowd into a few places, and finding them takes many steps.
void SplitGroups(const GroupState& groups, GroupState::Buckets& parts) {
  const auto mean = groups.size() / parts.size();
  for (auto& part : parts) part.reserve(mean + mean / 8);
  for (size_t i = 0; i < groups.size(); ++i) {
    const uint32_t mixed = groups.PartitionHash(groups.Key(i), groups.Valid(i)) * 0x9e3779b1U;
    parts[(uint64_t{mixed} * parts.size()) >> 32].push_back(static_cast<uint32_t>(i));
  }
}

// Each context first groups the rows it gets, with states of its own. Then the states of equal groups are
// merged, and the results leave in ranges of groups. No lock is held in a call to the host.
class HostGroupStep {
 public:
  HostGroupStep(std::shared_ptr<Input> input, std::shared_ptr<const BoundPlan> plan, std::shared_ptr<OutputState> output,
                size_t contexts)
      : input_(std::move(input)), plan_(std::move(plan)), step_(*plan_->host_groups), output_(std::move(output)),
        settings_(host_group_settings), contexts_(contexts) {
    if (!input_->channel) throw EngineError(ErrorCode::Internal, "a host grouping requires an upstream channel");
  }
  ~HostGroupStep() { Release(); }

  // Called when nobody needs more results.
  void Stop() {
    if (settings_.on_visit) (*settings_.on_visit)("stopped");
    const Visit visit(*this);
  }

  InvokeResult Invoke(QueryState& query, size_t index) {
    const Visit visit(*this);
    if (query.IsTerminal()) return InvokeResult::Cancelled;
    if (Ended()) return InvokeResult::Finished;
    if (settings_.on_visit) (*settings_.on_visit)(input_->channel->finished ? "last" : "in");
    std::call_once(started_, [&] { memory_.emplace(query.budget(), step_); });
    auto& context = contexts_[index];
    switch (phase_.load(std::memory_order_acquire)) {
      case Phase::Read: return Read(query, context);
      case Phase::Divide: return Divide(query);
      case Phase::Merge: break;
    }
    if (!context.part) {
      if (const auto result = Claim(query, context)) return *result;
    }
    return context.next_source < context.sources ? MergeSource(query, context) : Publish(query, context);
  }

 private:
  bool Ended() const { return output_->stopped || output_->finished; }
  // The query can go on for long after the last result, or after a LIMIT has enough of them. So the last context
  // that leaves the step after that gives back its memory. It closes the count for that. If another one has come in
  // since the count was zero, that fails, and the other one tries when it leaves. Who comes in later finds that the
  // step has ended, which it stays, and does not bring a closed count to zero again.
  class Visit {
   public:
    explicit Visit(HostGroupStep& step) : step_(step) { ++step_.visits_; }
    Visit(const Visit&) = delete;
    Visit& operator=(const Visit&) = delete;
    ~Visit() {
      const auto* const tell = step_.settings_.on_visit;
      if (!--step_.visits_) {
        if (tell) (*tell)("empty");
        size_t none = 0;
        if (step_.Ended() && step_.visits_.compare_exchange_strong(none, kClosed)) step_.Release();
      }
      if (tell) (*tell)("out");
    }

   private:
    static constexpr size_t kClosed = SIZE_MAX / 2;
    HostGroupStep& step_;
  };
  // Destroys the states that are left, and only then frees their places. A state can be in a place of any context.
  void Release() noexcept {
    for (auto& context : contexts_) {
      for (void*& state : context.pair)
        if (state) Destroy((*piles_)[context.pile], std::exchange(state, nullptr));
      context.part.reset();
      context.groups.reset();
    }
    if (piles_)
      for (const auto& pile : *piles_)
        for (void* state : std::span(pile.states).subspan(pile.next)) Destroy(pile, state);
    piles_.reset();
    pairs_.reset();
    whole_.reset();
    sources_.clear();
    for (auto& context : contexts_) {
      context.places.reset();
      context.reader.reset();
      context.ready.reset();
    }
  }

  struct Reader {
    explicit Reader(const std::shared_ptr<QueryBudget>& budget)
        : resource(budget), scratch(&resource), selected(&resource), states(&resource) {}
    BudgetResource resource;
    KernelScratch scratch;
    std::pmr::vector<uint32_t> selected;
    States states;
  };

  // Only the thread that runs the context uses this.
  struct Context {
    std::unique_ptr<Reader> reader;  // once it has rows
    std::optional<std::pmr::vector<StatePlaces>> places;  // for each call
    std::unique_ptr<Groups> groups;  // that it finds while it reads
    // Two states from a pile that it merges, the first into the second.
    std::array<void*, 2> pair{};
    size_t pile = 0;
    // The part of all groups that it puts together and hands out.
    std::unique_ptr<Groups> part;
    size_t number = 0, next_source = 0, sources = 0, merged = 0;
    size_t published = 0, range = 0;
    std::optional<Batch> ready;
  };

  // What one context has found, once all rows are read, and which of its groups go to each part. Contexts
  // that put different parts together use different groups of it.
  struct Source {
    std::unique_ptr<Groups> groups;
    std::optional<GroupState::Buckets> parts;
    std::atomic<size_t> parts_left{0};
  };

  // The states of one group and call, for a merge in pairs.
  struct Pile {
    const AnyAggregate* function;
    void** result;    // where the last one goes
    // There is room for all states that ever come here, so that putting one back cannot fail.
    States states;
    size_t next = 0;  // the first that is still here
    size_t left = 0;  // how many there are, with those that are being merged
    size_t Waiting() const { return states.size() - next; }
  };

  static void Destroy(const Pile& pile, void* state) noexcept {
    if (state && pile.function->destroy) pile.function->destroy(state);
  }

  [[noreturn]] static void Reject(const HostGroupPlan::Call& call, ErrorCode code, const std::string& what) {
    throw EngineError(code, "aggregate function '" + call.aggregate->name + "' returned " + what);
  }

  InvokeResult Read(QueryState& query, Context& context) {
    auto& channel = *input_->channel;
    std::optional<Batch> batch;
    uint64_t place = 0;  // Of the first row, see KernelScratch.
    bool wake = false, all_read = false;
    {
      std::lock_guard lock(channel.mutex);
      batch = channel.TakeBatch(&wake, &place);
      if (batch && !channel.has_places) place = std::exchange(taken_rows_, taken_rows_ + batch->num_rows());
      if (batch) ++reading_;
      else if (channel.finished && !reading_ && !planned_) all_read = planned_ = true;
    }
    if (wake) query.Wake();
    if (all_read) {
      // A context that leaves its batch because the query ends can leave groups without states. It has seen that
      // before it stopped reading, so this context sees it too.
      if (query.IsTerminal()) return InvokeResult::Cancelled;
      PlanMerge(query);
      query.Wake();
      return InvokeResult::Ready;
    }
    if (!batch) return InvokeResult::Waiting;
    if (output_->op) output_->op->Input(batch->num_rows());
    if (batch->num_rows()) Update(query, context, *batch, place);
    batch.reset();
    std::lock_guard lock(channel.mutex);
    --reading_;  // If that was the last batch, this context finds out when it comes back.
    return InvokeResult::Ready;
  }

  std::unique_ptr<Groups> MakeGroups() { return std::make_unique<Groups>(*memory_, step_); }

  // Makes the states of new groups.
  void AddStates(QueryState& query, Context& context) {
    auto& found = *context.groups;
    if (!context.places) {
      context.places.emplace(&*memory_);
      context.places->reserve(step_.calls.size());
      for (const auto& call : step_.calls) context.places->emplace_back(&*memory_, call.aggregate->function);
    }
    for (size_t c = 0; c < step_.calls.size(); ++c)
      (*context.places)[c].Make(query, found.size() - found.states[c].size(), found.states[c]);
  }

  void Update(QueryState& query, Context& context, const Batch& batch, uint64_t place) {
    const auto budget = query.budget();
    if (!context.groups) {
      context.reader = std::make_unique<Reader>(budget);
      context.groups = MakeGroups();
    }
    auto& found = *context.groups;
    auto& reader = *context.reader;
    reader.scratch.place = place;
    const auto columns = Columns(batch);
    const uint64_t most = settings_.batch_rows ? settings_.batch_rows : 32768;
    for (uint64_t begin = 0; begin < batch.num_rows(); begin += most) {
      const auto count = std::min(most, batch.num_rows() - begin);
      AccumulateGroups(reader.scratch, step_.groups, columns, begin, count, {}, found.groups);
      AddStates(query, context);
      const auto& ids = found.groups.scratch.ids;
      for (size_t c = 0; c < step_.calls.size(); ++c) {
        if (query.IsTerminal()) return;
        const auto& arguments = step_.calls[c].arguments;
        const auto& states = found.states[c];
        Selection selection;
        if (arguments.predicates.empty()) {
          reader.states.resize(count);
          for (size_t i = 0; i < count; ++i) reader.states[i] = states[ids[i]];
        } else {
          selection = SelectRows(reader.scratch, arguments, columns, begin, count, reader.selected, nullptr);
          if (selection->empty()) continue;
          reader.states.resize(selection->size());
          for (size_t i = 0; i < selection->size(); ++i) reader.states[i] = states[ids[(*selection)[i]]];
        }
        const auto values = Project(budget, &reader.resource, reader.scratch, arguments, columns, begin, count, selection);
        found.Function(c).update(values, reader.states);
      }
    }
  }

  // Runs once, while all other contexts wait. With many groups, each context then puts a part of them together
  // from all sources. With a few, a part could be a single group, and one thread would merge one state after
  // the other. So the states of each group go on a pile, and any thread takes two of them at a time.
  void PlanMerge(QueryState& query) {
    size_t most = 0;
    for (auto& context : contexts_) {
      context.reader.reset();
      if (!context.groups) continue;
      most = std::max(most, context.groups->size());
      sources_.emplace_back().groups = std::move(context.groups);
    }
    if (sources_.empty() && !step_.has_keys) {
      auto& context = contexts_.front();
      context.groups = MakeGroups();
      context.groups->groups.FindOne(0, 1);
      AddStates(query, context);
      sources_.emplace_back().groups = std::move(context.groups);
    }
    if (sources_.size() > 1 && (settings_.merge_in_pairs ? settings_.merge_in_pairs < 0 : most > contexts_.size())) {
      parts_ = std::min(contexts_.size(), most);
      for (auto& source : sources_) source.parts_left = parts_;
      phase_.store(Phase::Divide, std::memory_order_release);
      return;
    }
    if (!sources_.empty()) MakePiles();
    parts_ = std::min<size_t>(sources_.size(), 1);
    if (!parts_) FinishOutput();
    phase_.store(Phase::Merge, std::memory_order_release);
  }

  void MakePiles() {
    whole_ = std::move(sources_.front().groups);
    if (sources_.size() == 1) return;
    std::pmr::vector<uint32_t> rows(&*memory_), ids(&*memory_);
    // First all groups, so that their number is known, and then what belongs to each.
    std::pmr::vector<std::pmr::vector<uint32_t>> places(sources_.size(), &*memory_);
    for (size_t s = 1; s < sources_.size(); ++s) {
      const auto& from = *sources_[s].groups;
      rows.resize(from.size());
      ids.resize(from.size());
      std::iota(rows.begin(), rows.end(), 0U);
      whole_->groups.MapGroups(from.groups, rows, ids);
      for (size_t g = 0; g < rows.size(); ++g) whole_->groups.MergeRow(ids[g], from.groups, g);
      places[s].assign(ids.begin(), ids.end());
    }
    const auto groups = whole_->size(), calls = step_.calls.size();
    piles_.emplace(&*memory_);
    piles_->reserve(CheckedSize(groups, calls));
    size_t merges = 0;
    for (size_t c = 0; c < calls; ++c) {
      whole_->states[c].resize(groups);
      for (size_t g = 0; g < groups; ++g) {
        piles_->push_back({&whole_->Function(c), &whole_->states[c][g], States(&*memory_)});
        auto& pile = piles_->back();
        pile.states.reserve(2 * sources_.size());
        if (void* first = std::exchange(*pile.result, nullptr)) pile.states.push_back(first);
      }
    }
    for (size_t s = 1; s < sources_.size(); ++s) {
      auto& from = *sources_[s].groups;
      for (size_t c = 0; c < calls; ++c)
        for (size_t g = 0; g < from.size(); ++g) {
          (*piles_)[c * groups + places[s][g]].states.push_back(from.states[c][g]);
          from.states[c][g] = nullptr;
        }
      sources_[s].groups.reset();
    }
    for (auto& pile : *piles_) {
      pile.left = pile.states.size();
      merges += pile.left - 1;
      if (pile.left > 1) ++piles_left_;
      else TakeResult(pile);
    }
    pairs_.emplace(&*memory_);
    pairs_->reserve(merges);
    for (uint32_t p = 0; p < piles_->size(); ++p) pairs_->insert(pairs_->end(), (*piles_)[p].Waiting() / 2, p);
  }

  static void TakeResult(Pile& pile) {
    *pile.result = pile.states[pile.next++];
  }

  // Finds out which groups of a source go to each part.
  InvokeResult Divide(QueryState& query) {
    const auto s = divided_.fetch_add(1, std::memory_order_relaxed);
    if (s >= sources_.size()) return InvokeResult::Waiting;
    auto& source = sources_[s];
    source.parts.emplace(parts_, &*memory_);
    SplitGroups(source.groups->groups, *source.parts);
    if (divided_done_.fetch_add(1, std::memory_order_acq_rel) + 1 == sources_.size()) {
      phase_.store(Phase::Merge, std::memory_order_release);
      query.Wake();
    }
    return InvokeResult::Ready;
  }

  // Merges two states of a pile, or gives the context a part. Returns nothing if it has one now.
  std::optional<InvokeResult> Claim(QueryState& query, Context& context) {
    {
      std::lock_guard lock(mutex_);
      if (!piles_left_) {
        if (parts_claimed_ == parts_) return InvokeResult::Waiting;
        context.number = parts_claimed_++;
      } else {
        if (next_pair_ == pairs_->size()) return InvokeResult::Waiting;
        context.pile = (*pairs_)[next_pair_++];
        auto& pile = (*piles_)[context.pile];
        for (void*& state : context.pair) state = pile.states[pile.next++];
      }
    }
    if (!context.pair[0]) {
      const bool whole = whole_ != nullptr;
      context.part = whole ? std::move(whole_) : MakeGroups();
      context.sources = whole ? 0 : sources_.size();
      context.range = settings_.first_groups ? settings_.first_groups : 64;
      return {};
    }
    auto& pile = (*piles_)[context.pile];
    {
      ProfileScope merge(output_->op, "GroupBy.Merge");
      pile.function->merge({&context.pair[0], 1}, {&context.pair[1], 1});
      Destroy(pile, std::exchange(context.pair[0], nullptr));
    }
    {
      std::lock_guard lock(mutex_);
      pile.states.push_back(std::exchange(context.pair[1], nullptr));
      if (--pile.left == 1) {
        TakeResult(pile);
        --piles_left_;
      } else if (pile.Waiting() % 2 == 0) {
        pairs_->push_back(static_cast<uint32_t>(context.pile));
      }
    }
    query.Wake();
    return InvokeResult::Ready;
  }

  // Adds the next groups of a source to this context's part. The first state of a group changes hands.
  InvokeResult MergeSource(QueryState& query, Context& context) {
    // Every part starts with another source, which spreads the reads.
    auto& source = sources_[(context.number + context.next_source) % sources_.size()];
    const auto& chosen = (*source.parts)[context.number];
    auto& into = *context.part;
    // Few in one call, because the states can be large, and a cancel has to wait for the call.
    std::array<uint32_t, 256> ids;
    std::array<void*, 256> twice, states;
    const auto rows = std::span(chosen).subspan(context.merged, std::min(ids.size(), chosen.size() - context.merged));
    if (!rows.empty()) {
      ProfileScope merge(output_->op, "GroupBy.Merge");
      auto& from = *source.groups;
      into.groups.MapGroups(from.groups, rows, std::span(ids).first(rows.size()));
      for (size_t i = 0; i < rows.size(); ++i) into.groups.MergeRow(ids[i], from.groups, rows[i]);
      for (size_t c = 0; c < into.states.size(); ++c) {
        if (query.IsTerminal()) return InvokeResult::Cancelled;
        auto& target = into.states[c];
        if (target.capacity() < into.size()) target.reserve(std::max(2 * target.capacity(), into.size()));
        size_t count = 0;
        for (size_t i = 0; i < rows.size(); ++i) {
          auto& state = from.states[c][rows[i]];
          if (ids[i] == target.size()) {
            target.push_back(std::exchange(state, nullptr));
          } else {
            twice[count] = state;
            states[count++] = target[ids[i]];
          }
        }
        if (!count) continue;
        into.Function(c).merge(std::span(twice).first(count), std::span(states).first(count));
        for (const auto row : rows)
          if (void* state = std::exchange(from.states[c][row], nullptr); state && into.Function(c).destroy)
            into.Function(c).destroy(state);
      }
      context.merged += rows.size();
      if (context.merged < chosen.size()) return InvokeResult::Ready;
    }
    context.merged = 0;
    ++context.next_source;
    // The last reader frees the groups. What the merge has not used has no state any more.
    if (source.parts_left.fetch_sub(1, std::memory_order_acq_rel) == 1) {
      source.groups.reset();
      source.parts.reset();
    }
    return InvokeResult::Ready;
  }

  // Hands on the results of the next range of this context's groups.
  InvokeResult Publish(QueryState& query, Context& context) {
    {
      std::lock_guard lock(output_->mutex);
      if (output_->failed) return InvokeResult::Cancelled;
      if (output_->stopped) return InvokeResult::Finished;
      const bool full = output_->max_buffered > 1 ? output_->Full() : output_->batch.has_value();
      if (full) return output_->BlockProducer();
      if (context.ready) {
        output_->CountOutput(context.ready->num_rows());
        output_->PushBatch(std::move(*context.ready));
        context.ready.reset();
        output_->Notify();
        return InvokeResult::Ready;
      }
    }
    if (context.published < context.part->size()) {
      context.ready = FinishRange(query, context);
      return context.ready ? InvokeResult::Ready : InvokeResult::Cancelled;
    }
    context.part.reset();
    context.published = context.next_source = context.sources = 0;
    bool last;
    {
      std::lock_guard lock(mutex_);
      last = ++parts_done_ == parts_;
    }
    if (last) FinishOutput();
    query.Wake();
    return last ? InvokeResult::Finished : InvokeResult::Ready;
  }

  void FinishOutput() {
    std::lock_guard lock(output_->mutex);
    output_->finished = true;
    output_->Notify();
  }

  // Nobody knows the size of a result before, so the first range is small, and the size of the last result
  // decides about the next. If there is no memory for it, half of the groups may still fit. Nothing if the query ends.
  std::optional<Batch> FinishRange(QueryState& query, Context& context) {
    const auto begin = context.published;
    auto count = std::min(context.range, context.part->size() - begin);
    for (;; count = (count + 1) / 2) {
      bool in_host = false;
      try {
        uint64_t bytes = 0;
        auto batch = Results(query, *context.part, begin, count, bytes, in_host);
        if (!batch) return {};
        const uint64_t wanted = settings_.result_bytes ? settings_.result_bytes : 1 << 20;
        const auto next = std::max<uint64_t>(1, wanted * count / std::max<uint64_t>(bytes, 1));
        context.range = std::min({next, uint64_t{4} * count, uint64_t{32768}});
        context.published += count;
        context.part->Destroy(begin, count);
        return batch;
      } catch (const EngineError& error) {
        if (in_host || error.code() != ErrorCode::ResourceLimit || count == 1) throw;
      }
    }
  }

  std::optional<Batch> Results(QueryState& query, const Groups& part, size_t begin, size_t count, uint64_t& bytes,
                               bool& in_host) const {
    const auto budget = query.budget();
    BudgetResource resource(budget);
    const auto own = ReduceGroups(budget, &resource, step_.groups, part.groups, begin, count, &query);
    std::pmr::vector<Column> columns(Columns(own).begin() + (step_.has_keys ? 0 : 1), Columns(own).end(), &resource);
    std::pmr::vector<uint32_t> rows(count, &resource);
    std::iota(rows.begin(), rows.end(), 0U);
    for (size_t c = 0; c < step_.calls.size(); ++c) {
      if (query.IsTerminal()) return {};
      const auto& call = step_.calls[c];
      const auto& type = call.aggregate->function.result;
      in_host = true;
      const auto result = part.Function(c).finish(std::span(part.states[c]).subspan(begin, count));
      in_host = false;
      const auto& fields = result.schema().fields;
      if (fields.size() != 1) Reject(call, ErrorCode::Type, std::to_string(fields.size()) + " columns instead of one");
      if (fields[0].type != type)
        Reject(call, ErrorCode::Type, fields[0].type.ToString() + " instead of " + type.ToString());
      if (result.num_rows() != count)
        Reject(call, ErrorCode::Invalid, std::to_string(result.num_rows()) + " rows for " + std::to_string(count) + " groups");
      const auto borrowed = ImportBatch(budget, &resource, result);
      const auto& field = plan_->schema.fields[columns.size()];
      columns.push_back(GatherColumn(budget, field, Columns(borrowed).front(), rows, true));
      bytes += ColumnBytes(columns.back());
    }
    return MakeSinkBatch(budget, plan_->schema, count, columns);
  }

  const std::shared_ptr<Input> input_;
  const std::shared_ptr<const BoundPlan> plan_;
  const HostGroupPlan& step_;
  const std::shared_ptr<OutputState> output_;
  const HostGroupSettings settings_;
  std::atomic<size_t> visits_{0};
  std::once_flag started_;
  std::optional<StateMemory> memory_;  // Outlives all states and groups.
  // The places of all states are in here, so this outlives what follows.
  std::vector<Context> contexts_;
  // Under the lock of the input channel: how many contexts work on a batch, how many rows they have taken, and
  // whether one plans the merge.
  size_t reading_ = 0;
  uint64_t taken_rows_ = 0;
  bool planned_ = false;
  enum class Phase : uint8_t { Read, Divide, Merge };
  std::atomic<Phase> phase_{Phase::Read};
  // Set by PlanMerge() before the phase.
  std::deque<Source> sources_;
  size_t parts_ = 0;
  std::unique_ptr<Groups> whole_;  // All groups, if there are no parts.
  std::atomic<size_t> divided_{0}, divided_done_{0};
  std::mutex mutex_;  // For what follows.
  std::optional<std::pmr::vector<Pile>> piles_;
  // The pile of each pair that can be merged, in the order in which the pairs came up. There is room for all.
  std::optional<std::pmr::vector<uint32_t>> pairs_;
  size_t next_pair_ = 0;
  size_t piles_left_ = 0, parts_claimed_ = 0, parts_done_ = 0;
};
}  // namespace

PreparedPipeline MakeHostGroupPipeline(std::shared_ptr<Input> input, std::shared_ptr<const BoundPlan> plan,
                                       std::shared_ptr<OutputState> output, size_t contexts, uint64_t limit) {
  auto* op = output->op;
  auto step = std::make_shared<HostGroupStep>(std::move(input), std::move(plan), std::move(output), contexts);
  PreparedPipeline pipeline{[op, step](QueryState& query, size_t index) {
                              ProfileScope scope(op);
                              return step->Invoke(query, index);
                            },
                            limit};
  pipeline.cancel_sources = [step = std::weak_ptr(step)] {
    if (const auto here = step.lock()) here->Stop();
  };
  return pipeline;
}
}  // namespace quixote::detail
