// SPDX-License-Identifier: MIT
// The text bound that a top-K shares with its scan: which row groups it may
// exclude, checked against every string of the group, and what readers see while
// several threads publish.
#include "check.h"
#include "topk_cutoff.h"
#include <algorithm>
#include <random>
#include <string>
#include <thread>
#include <vector>

using namespace quixote;
using namespace quixote::detail;

namespace {
struct Row { std::string text; uint64_t ordinal; };

// Whether a sorts before b. Without a second key, source order decides ties.
bool Before(const Row& a, const Row& b, bool descending) {
  if (a.text != b.text) return descending ? a.text > b.text : a.text < b.text;
  return a.ordinal < b.ordinal;
}

TopKCutoff Make(bool descending, bool only_key) {
  BoundPlan::OrderKey key{};
  key.descending = descending;
  return {0, Type::Utf8, key, only_key};
}

std::string Text(std::mt19937& random) {
  // Lengths on both sides of what the bound holds. Few letters, so that many
  // strings are equal or the start of another.
  static constexpr size_t prefixes[] = {0, 1, 7, 8, 62, 63, 64, 65, 80};
  std::string text(prefixes[random() % 9], 'p');
  for (auto n = random() % 4; n; --n) text += "\0a\x7f\x80\xff"[random() % 5];
  return text;
}
}

int main() {
  std::mt19937 random(5);
  size_t excluded = 0, kept = 0;
  for (int round = 0; round < 60'000; ++round) {
    const bool descending = random() % 2, only_key = random() % 2;
    auto cutoff = Make(descending, only_key);
    TopKCutoff::View view;
    cutoff.Refresh(view);
    CHECK(!view.active());
    // Publish a few rows in any order. The best one is the bound.
    std::vector<Row> published;
    for (auto n = 1 + random() % 4; n; --n) {
      published.push_back({Text(random), random() % 100});
      cutoff.TightenText(published.back().text, published.back().ordinal);
    }
    const auto bound = *std::ranges::min_element(published, [&](const Row& a, const Row& b) { return Before(a, b, descending); });
    cutoff.Refresh(view);
    CHECK(view.active());

    std::vector<Row> group;
    const uint64_t first = random() % 100;
    for (auto n = 1 + random() % 3; n; --n) group.push_back({Text(random), first + group.size()});
    // Statistics may be cut, which makes the group look better, never worse.
    auto best = std::ranges::min_element(group, [&](const Row& a, const Row& b) { return Before(a, b, descending); })->text;
    if (random() % 4 == 0) {
      if (descending) best += '\0';
      else best.resize(random() % (best.size() + 1));
    }
    bool wins = false;
    for (const auto& row : group)
      wins |= Before(row, bound, descending) || (!only_key && row.text == bound.text);
    const bool out = cutoff.ExcludesText(view, best, first);
    CHECK(!out || !wins);
    // It must exclude what the first 64 bytes decide, what a whole bound decides,
    // equal strings that come later, and a string that a longer bound begins with.
    const auto loses = [&](std::string_view a, std::string_view b) { return descending ? a < b : a > b; };
    const std::string_view worst = bound.text;
    if (loses(std::string_view(best).substr(0, 64), worst.substr(0, 64)) || (worst.size() <= 64 && loses(best, worst)) ||
        (worst.size() <= 64 && only_key && best == worst && first > bound.ordinal) ||
        (descending && best.size() <= 64 && worst.size() > best.size() && worst.starts_with(best)))
      CHECK(out);
    out ? ++excluded : ++kept;
  }
  CHECK(excluded > 15'000 && kept > 15'000);

  // Readers see whole bounds only, and each is at least as tight as the last.
  // Every string repeats one number, so a mix of two strings is recognized. Some
  // fill the last byte that the bound holds and some are longer.
  for (const bool descending : {false, true}) {
    auto cutoff = Make(descending, true);
    auto text = [&](uint64_t i) {
      const auto digits = std::to_string(1'000'000 + (descending ? i : 999'999 - i));
      std::string s;
      while (s.size() < i % 80 + 7) s += digits;
      s.resize(i % 80 + 7);
      return s;
    };
    std::vector<std::thread> threads;
    for (uint64_t writer = 0; writer < 3; ++writer)
      threads.emplace_back([&, writer] { for (uint64_t i = writer; i < 30'000; i += 3) cutoff.TightenText(text(i), i); });
    for (int reader = 0; reader < 2; ++reader)
      threads.emplace_back([&] {
        TopKCutoff::View view;
        uint64_t last = 0;
        while (last < 20'000) {
          cutoff.Refresh(view);
          if (!view.active()) continue;
          const auto number = std::stoull(std::string(view.text().substr(0, 7))) - 1'000'000;
          const auto i = descending ? number : 999'999 - number;
          CHECK(i >= last && view.text_size == text(i).size() && view.text() == text(i).substr(0, TopKCutoff::text_bytes));
          CHECK(view.bound.ordinal == (view.cut() ? UINT64_MAX : i));
          last = i;
        }
      });
    for (auto& thread : threads) thread.join();
  }
}
