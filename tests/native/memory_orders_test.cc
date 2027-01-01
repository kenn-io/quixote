// SPDX-License-Identifier: MIT
// The numbers that count the memory of queries change without a lock, so what a thread has read can be old when it decides.
// This runs the real code of memory.cc in every order of its steps, for two or three threads that do one or two things each.
// See tests/support/all_orders.h. docs/memory.md has the list of what is read together, and why that is right.

#include <iostream>
#if defined(__has_feature)
#if __has_feature(address_sanitizer) || __has_feature(thread_sanitizer)
#define SANITIZED
#endif
#endif
#if !defined(__GLIBC__) || defined(__SANITIZE_ADDRESS__) || defined(__SANITIZE_THREAD__) || defined(SANITIZED)
int main() {
  std::cout << "This needs glibc and no sanitizer.\n";
  return 77;  // CTest shows it as skipped.
}
#else

// All headers that memory.cc needs come first. After that, its atomics and mutexes are those of the test.
#include <algorithm>
#include <array>
#include <atomic>
#include <cerrno>
#include <chrono>
#include <condition_variable>
#include <cstddef>
#include <cstdlib>
#include <cstring>
#include <exception>
#include <functional>
#include <limits>
#include <map>
#include <memory>
#include <memory_resource>
#include <new>
#include <mutex>
#include <optional>
#include <set>
#include <span>
#include <string>
#include <string_view>
#include <thread>
#include <unordered_map>
#include <utility>
#include <vector>

#include "all_orders.h"
#include "check.h"
#include "host_defaults.h"
#include "quixote/error.h"
#include "quixote/memory.h"

#define PageHeap RealPageHeap
#include "page_heap.h"
#undef PageHeap

namespace quixote::detail {
// Memory that is only counted. Kept, used and held memory together must never exceed the limit of the runtime.
class PageHeap {
 public:
  struct Block { void* data; bool fresh; };
  explicit PageHeap(uint64_t limit) : limit(limit) {}
  static std::byte* Fresh() { return reinterpret_cast<std::byte*>(64); }  // Nobody looks at the memory.
  static bool Serves(std::size_t, std::size_t) { return true; }
  bool Owns(const void*) const { return true; }
  bool UsesShardLargePages() const noexcept { return false; }
  // The caller counts a fresh block itself, when it starts to use it.
  Block Allocate(std::size_t bytes) {
    orders::Explorer::Get().Step();
    const bool fresh = in_pieces || stored < bytes;
    if (!fresh) stored -= bytes, taken += bytes;
    return {fresh ? Fresh() : Fresh() + 64, fresh};
  }
  void Free(void*, std::size_t bytes) {
    orders::Explorer::Get().Step();
    taken -= bytes, stored += bytes;
  }
  void MakeRoom(uint64_t others) {
    orders::Explorer::Get().Step();
    stored = std::min(stored, limit - std::min(limit, others));
  }
  uint64_t kept() const { return stored; }
  const uint64_t limit;
  uint64_t stored = 0, taken = 0;
  bool in_pieces = false;  // None of the kept ones is large enough.
};
std::optional<uint64_t> AvailableMemory(FilePages) noexcept { return UINT64_MAX / 2; }  // The machine has enough for everybody.
}  // namespace quixote::detail

namespace std {
template <class T> using OrderedAtomic = orders::Atomic<T>;
using OrderedMutex = orders::Mutex;
namespace this_thread { inline void OrderedYield() { orders::Explorer::Get().Yield(); } }
}  // namespace std
#define atomic OrderedAtomic
#define mutex OrderedMutex
#define yield OrderedYield
#include "../../src/memory.cc"
#undef atomic
#undef mutex
#undef yield

using namespace quixote;
using namespace quixote::detail;

namespace {
// What an order allocates is at the same addresses each time. So two orders that lead to the same state have the same
// pointers on their stacks.
alignas(64) std::byte arena[1 << 20];
std::size_t arena_used = 0;
bool arena_open = false;

void* TakeMemory(std::size_t bytes, std::size_t alignment) {
  if (!arena_open && !orders::Explorer::Get().running()) {
    if (void* data = std::aligned_alloc(std::max<std::size_t>(alignment, 16), (bytes + 2 * std::max<std::size_t>(alignment, 16) - 1) & ~(std::max<std::size_t>(alignment, 16) - 1))) return data;
    throw std::bad_alloc();
  }
  arena_used = (arena_used + alignment - 1) & ~(alignment - 1);
  if (arena_used + bytes > sizeof(arena)) std::abort();
  return arena + std::exchange(arena_used, arena_used + bytes);
}
void GiveMemory(void* data) noexcept {
  if (data < arena || data >= arena + sizeof(arena)) std::free(data);
}
}  // namespace

void* operator new(std::size_t bytes) { return TakeMemory(bytes, 16); }
void* operator new(std::size_t bytes, std::align_val_t alignment) { return TakeMemory(bytes, std::size_t(alignment)); }
void operator delete(void* data) noexcept { GiveMemory(data); }
void operator delete(void* data, std::size_t) noexcept { GiveMemory(data); }
void operator delete(void* data, std::align_val_t) noexcept { GiveMemory(data); }
void operator delete(void* data, std::size_t, std::align_val_t) noexcept { GiveMemory(data); }

namespace {
constexpr uint64_t M = 1 << 20;

struct Block {
  int query;
  uint64_t bytes;
  Allocation* memory;
  bool held = false;
};

// Two queries of a runtime, and what is really true about them.
struct World {
  World(uint64_t limit, std::array<uint64_t, 2> grants, uint64_t most) {
    g_fork_epoch.store(0);
    ledger = std::make_shared<MemoryLedger>();
    ledger->memory_limit = limit;
    ledger->pages = std::make_unique<PageHeap>(limit);
    for (int q = 0; q < 2; ++q) budgets[q] = std::make_unique<QueryBudget>(ledger, grants[q], std::nullopt, nullptr, most), states[q] = budgets[q]->state().get();
  }
  void Watch() const {
    auto& e = orders::Explorer::Get();
    e.Forget();
    e.Watch(ledger.get(), sizeof(MemoryLedger));
    e.Leave(&ledger->metadata_logical);
    for (auto* state : states) e.Watch(state, sizeof(BudgetState));
    if (resource) e.Watch(resource.get(), sizeof(BudgetResource));
  }

  // An order can have ended in the middle of a change. As in a forked child, nobody waits for its end.
  ~World() { g_fork_epoch.store(ledger->owner_fork_epoch + 1); }

  Block Take(int q, uint64_t bytes) {
    Block block{q, bytes, new Allocation(budgets[q]->state(), bytes, 64, NewDeleteResource())};
    if (block.memory->data == PageHeap::Fresh()) ledger->pages->taken += bytes;
    NowUsed(q, bytes);
    return block;
  }
  // For claims that may not fit. These do not throw: an exception is at another address each time.
  void Claim(int q, uint64_t bytes, bool optional = true) {
    try {
      if (const auto working = states[q]->Reserve(bytes, optional)) {
        ledger->MakeRoom(*working);
        ledger->pages->taken += bytes;
        NowUsed(q, bytes);
      } else ++refused;
    } catch (const EngineError&) { ++refused; }  // The query is closed.
  }
  // Raises the limit of the query if it can and has to.
  void Need(int q, uint64_t bytes) { Claim(q, bytes, false); }
  void NowUsed(int q, uint64_t bytes) {
    used[q] += bytes;
    peak = std::max(peak, used[0] + used[1]);
  }
  // `to_held` bytes of it are held from now on.
  void NoLonger(int q, uint64_t bytes, uint64_t to_held = 0) {
    used[q] -= bytes, held += to_held;
    NoteLeast();
  }
  void NoteLeast() {
    for (auto& x : least) {
      for (int q = 0; q < 2; ++q) x.working[q] = std::min(x.working[q], used[q]);
      x.with_held = std::min(x.with_held, used[0] + used[1] + held);
    }
  }
  void Give(Block block) {
    if (block.held) held -= block.bytes, NoteLeast();
    else NoLonger(block.query, block.bytes);
    delete block.memory;
  }
  void Release(int q, uint64_t bytes) {
    NoLonger(q, bytes);
    ledger->pages->taken -= bytes;
    states[q]->ReleaseWorking(bytes);
  }
  void Export(Block& block) {
    NoLonger(block.query, block.bytes, block.bytes);
    block.memory->Export();
    block.held = true;
  }
  // As in the runtime: a look first, and then the grant.
  void Begin(uint64_t grant) {
    const auto [held, reserved] = ledger->commitments();
    if (held + reserved + grant > ledger->memory_limit) return;
    third = std::make_unique<QueryBudget>(ledger, grant, std::nullopt, nullptr, 0, true);
  }
  void Shrink(int q, uint64_t left) { budgets[q]->RestrictRemaining(left); }
  // The queries are read one after the other. So for each this is at least what it used all the time meanwhile, but not for
  // both together: one can claim after it was read, and the other can free before.
  void Stats(int thread) {
    auto& mine = least[thread] = {{used[0], used[1]}, used[0] + used[1] + held};
    const auto stats = ledger->stats();
    CHECK(stats.working_live_bytes >= mine.working[0] + mine.working[1]);
    // Memory that becomes held is never missing.
    CHECK(two_queries || stats.working_live_bytes + stats.held_bytes >= mine.with_held);
    CHECK(stats.peak_working_bytes >= stats.working_live_bytes);
  }
  // From here on only this thread exists.
  void Fork() {
    forked = true;
    orders::Explorer::Get().Alone();
    OnForkChild();
  }

  // The child lets go of what it has from its parent. src/vortex/deferred_payload.h gives memory back without a look at the
  // fork, all others look first.
  void Child(Block block) {
    states[block.query]->ReleaseWorking(block.bytes);
    Give(block);
    budgets[block.query]->Close();
  }

  // Holds at every step.
  void Look() const {
    if (forked) return;
    for (int q = 0; q < 2; ++q) CHECK(states[q]->announced.load() >= used[q]);  // The others never count a query too low.
    for (const auto* state : states) CHECK(state->announced.load() <= state->limit);
    CHECK(ledger->working_announced.load() >= used[0] + used[1]);
    CHECK(much_held || ledger->pages->stored + ledger->pages->taken <= ledger->pages->limit);
  }
  uint64_t State() const {
    uint64_t state = refused;
    for (const auto x : {used[0], used[1], peak, held, ledger->pages->stored,
                         ledger->pages->taken, uint64_t(allocated), uint64_t(exported), uint64_t(forked),
                         ledger->counters.active_reserved_bytes, ledger->counters.peak_held_bytes}) state = orders::Mix(state, x);
    for (const auto& x : least) for (const auto y : {x.working[0], x.working[1], x.with_held}) state = orders::Mix(state, y);
    return state;
  }
  // When all threads are done, the numbers are exact again, and what is announced is not much more than what is used.
  void Finish(int allowed_to_fail) {
    if (forked) return;
    if (settle) settle(*this);
    CHECK(refused <= allowed_to_fail);
    uint64_t announced = 0, reserved = 0;
    for (int q = 0; q < 2; ++q) {
      const auto& state = *states[q];
      if (state.active.load()) reserved += state.reservation.load();
      const auto in_use = state.Used(), told = state.announced.load();
      CHECK(state.active.load() || in_use || (!told && !state.registered.load()));  // Nothing of a closed query is left.
      CHECK(in_use == used[q] && told >= in_use && told <= 2 * in_use + 5 * std::max<uint64_t>(in_use / 8, 64 << 10));
      announced += told;
    }
    if (third && third->state()->active.load()) reserved += third->state()->reservation.load();
    CHECK(ledger->working_announced.load() == announced && ledger->counters.active_reserved_bytes == reserved);
    const auto stats = ledger->stats();
    // A quarter is left for the next query, however much these two have asked for.
    CHECK(stats.peak_reserved_bytes <= ledger->memory_limit);
    if (states[0]->most) CHECK((third || stats.peak_reserved_bytes <= ledger->memory_limit / 4 * 3) && states[0]->limit <= states[0]->most && states[1]->limit <= states[1]->most);
    CHECK(stats.working_live_bytes == used[0] + used[1]);
    CHECK(stats.peak_working_bytes >= peak && stats.peak_working_bytes <= states[0]->limit + states[1]->limit);
    CHECK(stats.held_bytes == held);
    CHECK(ledger->pages->stored <= ledger->pages->limit - std::min(ledger->pages->limit, used[0] + used[1] + held));
  }

  std::shared_ptr<MemoryLedger> ledger;
  std::unique_ptr<QueryBudget> budgets[2], third;
  BudgetState* states[2];
  uint64_t used[2] = {}, peak = 0;  // What claims have got, once they have returned.
  uint64_t held = 0;                // By the application, which has no limit.
  struct Least { uint64_t working[2], with_held; } least[3] = {};  // Since a thread has called Stats.
  bool two_queries = false;  // Both change while Stats runs.
  bool much_held = false;
  std::unique_ptr<BudgetResource> resource;
  bool allocated = false, exported = false;  // The resource.
  std::function<void(World&)> settle;        // Says what is in use at the end, if the threads cannot.
  std::vector<Block> blocks;  // Taken before the threads begin.
  int refused = 0;  // Claims.
  bool forked = false;
};

using Thread = std::function<void(World&)>;
struct Options {
  uint64_t limit = 1024 * M;
  std::array<uint64_t, 2> grants{512 * M, 512 * M};
  int may_fail = 0;  // How many claims can be refused. The others always fit.
  uint64_t most = 0;  // How far the limits can rise that begin with the grants.
  size_t most_stops = SIZE_MAX;
  bool quiet = false;
};

// `start` runs before the threads. Blocks that it takes are for the threads to give back.
size_t AllOrders(const char* name, const Options& options, const std::function<void(World&)>& start, const std::vector<Thread>& threads) {
  std::unique_ptr<World> world;
  orders::Explorer::Case c;
  c.prepare = [&] {
    world.reset();
    arena_used = 0;
    arena_open = true;
    world = std::make_unique<World>(options.limit, options.grants, options.most);
    start(*world);
    arena_open = false;
    world->Watch();  // The list lasts longer than an order.
  };
  for (const auto& thread : threads) c.threads.push_back([&] { thread(*world); });
  c.look = [&] { world->Look(); };
  c.state = [&] { return world->State(); };
  c.finish = [&] { world->Finish(options.may_fail); };
  c.most_stops = options.most_stops;
  const auto begin = std::chrono::steady_clock::now();
  auto& e = orders::Explorer::Get();
  size_t states;
  try { states = e.Run(c); }
  catch (const std::exception& error) { throw std::runtime_error(std::string(name) + ": " + error.what()); }
  if (!options.quiet) std::cout << name << ": " << states << " states, " << e.orders << " orders, " << e.steps << " steps, "
            << std::chrono::duration_cast<std::chrono::milliseconds>(std::chrono::steady_clock::now() - begin).count() << " ms" << std::endl;
  return states;
}

// Every combination of three of these at the same time, with few stops: nobody has to think of the case that fails.
void AllCombinations(size_t most_stops) {
  constexpr uint64_t kGrant = 64 * M;
  // `block` is what the thread has at the beginning. If nobody has one, or it goes, the query uses nothing.
  struct Action { const char* name; uint64_t block, claims; std::function<void(World&, int)> run; };
  const std::vector<Action> actions{
      {"free", 9 * M, 0, [](World& w, int t) { w.Give(w.blocks[t]); }},
      {"export", 9 * M, 0, [](World& w, int t) { Block block = w.blocks[t]; w.Export(block); w.Give(block); }},
      {"free most, claim again", 9 * M, 8 * M, [](World& w, int) { w.Release(0, 8 * M); w.Claim(0, 8 * M); }},
      {"small claim", 0, 1000, [](World& w, int) { w.Claim(0, 1000); }},
      {"claim", 0, 20 * M, [](World& w, int) { w.Claim(0, 20 * M); }},
      {"claim of another query", 0, 0, [](World& w, int) { w.Claim(1, 20 * M); }},
      {"shrink", 0, 0, [](World& w, int) { w.Shrink(0, 2 * M); }},
      {"close", 0, 0, [](World& w, int) { w.budgets[0]->Close(); }},
      {"stats", 0, 0, [](World& w, int t) { w.Stats(t); }},
      {"fork", 9 * M, 0, [](World& w, int t) { w.Fork(); w.Child(w.blocks[t]); }}};
  const auto begin = std::chrono::steady_clock::now();
  size_t combinations = 0, states = 0;
  for (const auto& a : actions) for (const auto& b : actions) for (const auto& c : actions) {
    if (&a > &b || &b > &c) continue;
    const std::array<const Action*, 3> all{&a, &b, &c};
    std::string name;
    uint64_t claims = 0;
    bool can_fail = false;
    std::vector<Thread> threads;
    for (int t = 0; t < 3; ++t) {
      const auto& action = *all[t];
      name += (t ? " | " : "") + std::string(action.name);
      claims += action.block + action.claims;
      can_fail |= std::string_view(action.name) == "shrink" || std::string_view(action.name) == "close";
      threads.push_back([&action, t](World& w) { action.run(w, t); });
    }
    can_fail |= claims > kGrant;
    const auto start = [&](World& w) {
      const auto a = w.Take(0, 50 * M), b = w.Take(1, 50 * M);
      w.Give(a), w.Give(b);
      for (const auto* action : all) w.blocks.push_back(action->block ? w.Take(0, action->block) : Block{});
    };
    ++combinations;
    states += AllOrders(name.c_str(), {.limit = 2 * kGrant, .grants = {kGrant, kGrant}, .may_fail = can_fail ? 3 : 0, .most_stops = most_stops, .quiet = true}, start, threads);
  }
  std::cout << combinations << " combinations of three with " << most_stops << " stops at most: " << states << " states, "
            << std::chrono::duration_cast<std::chrono::milliseconds>(std::chrono::steady_clock::now() - begin).count() << " ms" << std::endl;
}
}  // namespace

// The other cases say something only if the search would find a fault. Two threads each add one, but not in one step.
void ALostUpdateIsFound() {
  auto& e = orders::Explorer::Get();
  orders::Atomic<int> sum{0};
  int both = 0, lost = 0;
  const auto add = [&] { sum.store(sum.load() + 1); };
  orders::Explorer::Case c{.prepare = [&] { sum.store(0); e.Forget(); e.Watch(&sum, sizeof(sum)); }, .threads = {add, add},
                           .look = [] {}, .state = [] { return uint64_t{0}; }, .finish = [&] { (sum.load() == 2 ? both : lost)++; }};
  e.Run(c);
  CHECK(both > 0 && lost > 0);
  c.look = [&] { CHECK(sum.load() < 2); };
  bool found = false;
  try { e.Run(c); } catch (const std::exception&) { found = true; }
  CHECK(found);
}

int main(int argc, char** argv) {
  ALostUpdateIsFound();
  using W = World;
  // Two queries whose grants together are the limit of the runtime, so what is kept has no room when both use theirs.
  const Options tight{.limit = 128 * M, .grants = {64 * M, 64 * M}};
  // Each query begins with a quarter, and gets more in steps of 16 MiB.
  const Options grows{.limit = 256 * M, .grants = {64 * M, 64 * M}, .most = 128 * M};
  const auto maybe = [](Options options, int may_fail) { options.may_fail = may_fail; return options; };
  const auto taken = [](std::vector<std::pair<int, uint64_t>> wanted) {
    return [wanted](W& w) { for (const auto& [q, bytes] : wanted) w.blocks.push_back(w.Take(q, bytes)); };
  };
  // Both queries have used `kept` and given it back, and the runtime keeps the pages.
  const auto after = [&](uint64_t kept, std::function<void(W&)> then) {
    return [kept, then](W& w) { const auto a = w.Take(0, kept), b = w.Take(1, kept); w.Give(a); w.Give(b); then(w); };
  };
  const std::vector<std::pair<const char*, std::function<void(const char*)>>> cases{
      {"two claims", [&](auto name) { AllOrders(name, {}, taken({}), {[](W& w) { w.Take(0, 9 * M); }, [](W& w) { w.Take(0, 7 * M); }}); }},
      {"only one of two claims fits", [&](auto name) {
         AllOrders(name, maybe(tight, 1), taken({}), {[](W& w) { w.Claim(0, 40 * M); }, [](W& w) { w.Claim(0, 40 * M); }}); }},
      {"a claim that never fits", [&](auto name) {
         AllOrders(name, maybe(tight, 1), taken({}), {[](W& w) { w.Claim(0, 65 * M); }, [](W& w) { w.Claim(0, 64 * M); }}); }},
      {"two releases", [&](auto name) {
         AllOrders(name, tight, taken({{0, 40 * M}, {0, 20 * M}}), {[&](W& w) { w.Give(w.blocks[0]); }, [&](W& w) { w.Give(w.blocks[1]); }}); }},
      {"claim, release", [&](auto name) {
         AllOrders(name, {}, taken({{0, 64 * M}}), {[&](W& w) { w.Give(w.blocks[0]); }, [](W& w) { w.Take(0, 60 * M); }}); }},
      {"claim, release at the limit", [&](auto name) {
         AllOrders(name, maybe(tight, 1), taken({{0, 40 * M}}), {[&](W& w) { w.Give(w.blocks[0]); }, [](W& w) { w.Claim(0, 60 * M); }}); }},
      {"claim, release and claim at the limit", [&](auto name) {
         AllOrders(name, maybe(tight, 1), taken({{0, 40 * M}}), {[](W& w) { w.Claim(0, 40 * M); }, [](W& w) { w.Release(0, 40 * M); w.Claim(0, 30 * M); }}); }},
      {"claims of two queries", [&](auto name) {
         AllOrders(name, tight, after(29 * M, taken({})), {[](W& w) { w.Take(0, 60 * M); }, [](W& w) { w.Take(1, 60 * M); }}); }},
      {"claims within what is announced", [&](auto name) {
         AllOrders(name, tight, after(50 * M, [&](W& w) { w.ledger->pages->in_pieces = true; taken({{1, 64 * M}, {0, 40 * M}})(w); }),
                   {[](W& w) { w.Take(0, 3 * M); }, [](W& w) { w.Take(0, 1 * M); }}); }},
      {"claim, release of another query", [&](auto name) {
         AllOrders(name, tight, taken({{0, 60 * M}}), {[&](W& w) { w.Give(w.blocks[0]); }, [](W& w) { w.Take(1, 60 * M); }}); }},
      {"claim, release of another query, with kept pages", [&](auto name) {
         AllOrders(name, tight, after(50 * M, [&](W& w) { w.ledger->pages->in_pieces = true; taken({{0, 64 * M}})(w); }),
                   {[](W& w) { w.Give(w.blocks[0]); }, [](W& w) { w.Take(1, 64 * M); }}); }},
      {"claim, shrink", [&](auto name) {
         AllOrders(name, maybe(tight, 1), taken({{0, 9 * M}}), {[](W& w) { w.Claim(0, 20 * M); }, [](W& w) { w.Shrink(0, 10 * M); }}); }},
      {"release, shrink", [&](auto name) {
         AllOrders(name, tight, taken({{0, 9 * M}, {0, 20 * M}}), {[&](W& w) { w.Give(w.blocks[1]); }, [](W& w) { w.Shrink(0, 10 * M); }}); }},
      {"two claims of which one needs more", [&](auto name) {
         AllOrders(name, grows, taken({}), {[](W& w) { w.Need(0, 40 * M); }, [](W& w) { w.Need(0, 40 * M); }}); }},
      {"two claims that need more", [&](auto name) {
         auto few_stops = grows;
         few_stops.most_stops = 3;
         AllOrders(name, few_stops, [&](W& w) { w.settle = [](W& w) { CHECK(w.states[0]->limit == 80 * M); }; taken({{0, 60 * M}})(w); },
                   {[](W& w) { w.Need(0, 8 * M); }, [](W& w) { w.Need(0, 9 * M); }}); }},  // One step is enough for both.
      {"claim that needs more, release", [&](auto name) {
         AllOrders(name, grows, taken({{0, 60 * M}}), {[](W& w) { w.Need(0, 20 * M); }, [](W& w) { w.Give(w.blocks[0]); }}); }},
      {"claim that needs more, claim of another query", [&](auto name) {
         AllOrders(name, grows, after(50 * M, taken({})), {[](W& w) { w.Need(0, 70 * M); }, [](W& w) { w.Need(1, 70 * M); }}); }},
      {"claims of two queries that need too much", [&](auto name) {
         auto one_step = maybe(grows, 1);
         one_step.grants[1] = 112 * M;
         AllOrders(name, one_step, taken({}), {[](W& w) { w.Need(0, 70 * M); }, [](W& w) { w.Need(1, 120 * M); }}); }},
      {"claim that needs more, a query begins", [&](auto name) {
         AllOrders(name, maybe(grows, 1), taken({}), {[](W& w) { w.Need(0, 70 * M); }, [](W& w) { w.Begin(128 * M); }}); }},
      {"claim that needs more, shrink", [&](auto name) {
         AllOrders(name, maybe(grows, 1), taken({{0, 9 * M}}), {[](W& w) { w.Need(0, 70 * M); }, [](W& w) { w.Shrink(0, 10 * M); }}); }},
      {"claim that needs more, close", [&](auto name) {
         AllOrders(name, maybe(grows, 1), taken({}), {[](W& w) { w.Need(0, 70 * M); }, [](W& w) { w.budgets[0]->Close(); }}); }},
      {"claim that needs more, stats", [&](auto name) {
         AllOrders(name, grows, taken({{0, 9 * M}}), {[](W& w) { w.Need(0, 70 * M); }, [](W& w) { w.Stats(0); }}); }},
      {"export, claim", [&](auto name) {
         AllOrders(name, tight, after(29 * M, taken({{0, 30 * M}})),
                   {[&](W& w) { Block block = w.blocks[0]; w.Export(block); w.Give(block); }, [](W& w) { w.Take(0, 30 * M); }}); }},
      {"export, claim of another query", [&](auto name) {
         AllOrders(name, tight, after(50 * M, taken({{0, 40 * M}})),
                   {[&](W& w) { Block block = w.blocks[0]; w.Export(block); w.Give(block); }, [](W& w) { w.Take(1, 64 * M); }}); }},
      {"close, release", [&](auto name) {
         AllOrders(name, tight, taken({{0, 9 * M}}), {[&](W& w) { w.Give(w.blocks[0]); }, [](W& w) { w.budgets[0]->Close(); }}); }},
      {"close, small release", [&](auto name) {
         AllOrders(name, tight, taken({{0, 10'000}}), {[](W& w) { w.Give(w.blocks[0]); }, [](W& w) { w.budgets[0]->Close(); }}); }},
      {"close, claim", [&](auto name) {
         AllOrders(name, maybe(tight, 1), taken({}), {[](W& w) { w.Claim(0, 9 * M); }, [](W& w) { w.budgets[0]->Close(); }}); }},
      {"claim, release and claim", [&](auto name) {
         AllOrders(name, tight, taken({{0, 60 * M}}),
                   {[](W& w) { w.Release(0, 59 * M); w.Claim(0, 58 * M); }, [](W& w) { w.Claim(0, 1 * M); }}); }},
      {"releases with much held", [&](auto name) {
         AllOrders(name, tight, [&](W& w) {
           w.much_held = true;
           Block block = w.Take(0, 60 * M);
           w.Export(block);
           taken({{0, 60 * M}, {1, 60 * M}})(w);
         }, {[](W& w) { w.Give(w.blocks[0]); }, [](W& w) { w.Give(w.blocks[1]); }}); }},
      {"resource: export, free", [&](auto name) {
         AllOrders(name, tight, [](W& w) {
           w.resource = std::make_unique<BudgetResource>(std::shared_ptr<QueryBudget>(std::shared_ptr<void>(), w.budgets[0].get()));
           w.ledger->pages->taken += 13 * M;
           for (const auto bytes : {9 * M, 4 * M}) CHECK(w.resource->allocate(bytes, 64) == PageHeap::Fresh());
           w.NowUsed(0, 13 * M);
         }, {[](W& w) { w.NoLonger(0, std::min(w.used[0], 9 * M)); w.resource->deallocate(PageHeap::Fresh(), 9 * M, 64); },
             [](W& w) { w.NoLonger(0, w.used[0], 4 * M); w.resource->Export(); }}); }},  // All that is not freed yet.
      {"resource: export, allocate", [&](auto name) {
         AllOrders(name, tight, [](W& w) {
           w.resource = std::make_unique<BudgetResource>(std::shared_ptr<QueryBudget>(std::shared_ptr<void>(), w.budgets[0].get()));
           w.ledger->pages->taken += 13 * M;
           (void)w.resource->allocate(4 * M, 64);
           w.NowUsed(0, 4 * M);
           w.settle = [](W& w) {
             const auto live = w.allocated ? 13 * M : 4 * M;
             w.used[0] = w.exported ? 0 : live;
             w.held = w.exported ? live : 0;
             CHECK(w.resource->live() == live);
           };
         }, {[](W& w) { try { (void)w.resource->allocate(9 * M, 64); w.allocated = true; } catch (const EngineError&) {} },
             [](W& w) { w.NoLonger(0, 4 * M); try { w.resource->Export(); w.exported = true; } catch (const EngineError&) {} }}); }},
      {"stats, claim", [&](auto name) {
         AllOrders(name, tight, taken({{0, 9 * M}}), {[](W& w) { w.Stats(0); }, [](W& w) { w.Take(0, 20 * M); }}); }},
      {"stats, release", [&](auto name) {
         AllOrders(name, tight, taken({{0, 9 * M}, {1, 3 * M}}), {[](W& w) { w.Stats(0); }, [&](W& w) { w.Give(w.blocks[0]); }}); }},
      {"stats, claim and then release of another query", [&](auto name) {
         AllOrders(name, tight, [&](W& w) { w.two_queries = true; taken({{1, 60 * M}})(w); },
                   {[](W& w) { w.Stats(0); }, [](W& w) { w.Take(0, 60 * M); w.Give(w.blocks[0]); }}); }},
      {"stats, export", [&](auto name) {
         AllOrders(name, tight, taken({{0, 9 * M}}), {[](W& w) { w.Stats(0); }, [](W& w) { Block block = w.blocks[0]; w.Export(block); }}); }},
      {"stats, shrink", [&](auto name) {
         AllOrders(name, tight, taken({{0, 9 * M}}), {[](W& w) { w.Stats(0); }, [](W& w) { w.Shrink(0, 10 * M); }}); }},
      {"fork, claim", [&](auto name) {
         AllOrders(name, tight, taken({{0, 9 * M}}), {[&](W& w) { w.Fork(); w.Child(w.blocks[0]); }, [](W& w) { w.Take(0, 20 * M); }}); }},
      {"fork, release", [&](auto name) {
         AllOrders(name, tight, taken({{0, 9 * M}, {0, 40 * M}}), {[&](W& w) { w.Fork(); w.Child(w.blocks[0]); }, [&](W& w) { w.Give(w.blocks[1]); }}); }},
      {"fork, shrink", [&](auto name) {
         AllOrders(name, tight, taken({{0, 9 * M}}), {[&](W& w) { w.Fork(); w.Child(w.blocks[0]); }, [](W& w) { w.Shrink(0, 10 * M); }}); }},
  };
  // These take minutes and gigabytes, so they only run by name.
  const std::vector<std::pair<const char*, std::function<void(const char*)>>> long_cases{
      {"3: release, small claims", [&](auto name) {
         AllOrders(name, tight, taken({{0, 32 * M}}), {[](W& w) { w.Release(0, 31 * M); }, [](W& w) { w.Claim(0, 1 * M); }, [](W& w) { w.Claim(0, 2 * M); }}); }},
      {"3: release, claim, small claim", [&](auto name) {
         AllOrders(name, tight, taken({{0, 32 * M}}), {[](W& w) { w.Release(0, 31 * M); }, [](W& w) { w.Claim(0, 1 * M); }, [](W& w) { w.Claim(0, 20 * M); }}); }},
      {"3: release, small claim, claim of another query", [&](auto name) {
         AllOrders(name, tight, after(50 * M, taken({{0, 32 * M}})), {[](W& w) { w.Give(w.blocks[0]); }, [](W& w) { w.Claim(0, 1 * M); }, [](W& w) { w.Take(1, 60 * M); }}); }},
      {"3: release, small release, small claim", [&](auto name) {
         AllOrders(name, tight, taken({{0, 32 * M}}), {[](W& w) { w.Release(0, 30 * M); }, [](W& w) { w.Release(0, 1 * M); }, [](W& w) { w.Claim(0, 3 * M); }}); }},
      {"3: shrink, release, small claim", [&](auto name) {
         AllOrders(name, maybe(tight, 1), taken({{0, 32 * M}}), {[](W& w) { w.Shrink(0, 2 * M); }, [](W& w) { w.Release(0, 31 * M); }, [](W& w) { w.Claim(0, 1 * M); }}); }},
      {"3: claim, release, claim of another query", [&](auto name) {
         AllOrders(name, tight, after(50 * M, taken({{0, 60 * M}})), {[](W& w) { w.Give(w.blocks[0]); }, [](W& w) { w.Claim(0, 4 * M); }, [](W& w) { w.Take(1, 60 * M); }}); }},
      {"3: release and claim, claim, claim of another query", [&](auto name) {
         AllOrders(name, tight, taken({{0, 60 * M}}),
                   {[](W& w) { w.Release(0, 59 * M); w.Claim(0, 58 * M); }, [](W& w) { w.Claim(0, 1 * M); }, [](W& w) { w.Claim(1, 60 * M); }}); }},
      {"3: close, claim, release", [&](auto name) {
         AllOrders(name, maybe(tight, 1), taken({{0, 9 * M}}), {[](W& w) { w.budgets[0]->Close(); }, [](W& w) { w.Claim(0, 20 * M); }, [](W& w) { w.Give(w.blocks[0]); }}); }},
      {"3: two claims of which one fits, stats", [&](auto name) {
         AllOrders(name, maybe(tight, 1), taken({{0, 30 * M}}), {[](W& w) { w.Claim(0, 20 * M); }, [](W& w) { w.Claim(0, 21 * M); }, [](W& w) { w.Stats(0); }}); }},
  };
  // With 2 stops it takes half a minute, with 3 many minutes.
  if (argc > 2 && std::string_view(argv[1]) == "combinations") return AllCombinations(std::strtoull(argv[2], nullptr, 10)), 0;
  int failed = 0;
  for (const auto& [name, run] : long_cases)
    if (argc > 1 && std::string_view(argv[1]) == name) return run(name), 0;
  if (argc == 1) try { AllCombinations(1); } catch (const std::exception& error) { std::cerr << error.what() << '\n'; ++failed; }
  for (const auto& [name, run] : cases) {
    if (argc > 1 && std::string_view(argv[1]) != name) continue;
    try { run(name); }
    catch (const std::exception& error) {
      std::cerr << error.what() << '\n';
      ++failed;
    }
  }
  return failed ? 1 : 0;
}
#endif
