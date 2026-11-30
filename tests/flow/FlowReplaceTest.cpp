// ENC-1671 (SPEC 2026-11-17-order-flow-pipelines D11): an ITCH replace is a
// cancel plus a new order, as Databento normalizes XNAS.ITCH `U`. The flow
// output for a stream must therefore be the same function of the book whether
// a replace arrived as ITCH (delete{Replace} + add{replacesOrderId}) or as DBN
// MBO (delete{Cancel} + a plain add, no link between the ids). These tests
// feed both shapes of one stream into two rigs and require every published
// value, every stored key and the shadow to agree — which pins both halves of
// D11: the resolver treats delete{Replace} exactly as delete{Cancel}, and no
// operator reads replacesOrderId.
#include "FlowTestRig.hpp"

#include <gtest/gtest.h>

#include <random>

using namespace krn;
using namespace krn::flowtest;

namespace {

constexpr uint64_t kMs = 1'000'000;

// The DBN MBO shape of one ITCH frame: a delete{Replace} becomes a
// delete{Cancel}, and an add loses its replacesOrderId.
std::vector<FeedEvent> asDbn(std::vector<FeedEvent> f) {
  for (FeedEvent& e : f) {
    if (auto* d = std::get_if<feed::ObDeleteEvent>(&e); d && d->cause == MutationCause::Replace)
      d->cause = MutationCause::Cancel;
    if (auto* a = std::get_if<feed::ObAddEvent>(&e)) a->replacesOrderId.reset();
  }
  return f;
}

struct Pair {
  explicit Pair(bool attach = true) : itch(attach), dbn(attach) {}
  void attach() { itch.attach(); dbn.attach(); }
  Rig itch, dbn;
  void frame(const std::vector<FeedEvent>& f) {
    itch.frame(f);
    dbn.frame(asDbn(f));
  }
};

void expectSameShadow(Rig& a, Rig& b) {
  std::map<uint64_t, flow::ShadowOrder> sa, sb;
  auto grab = [](Rig& r, std::map<uint64_t, flow::ShadowOrder>& out) {
    r.flow->withSymbol(kSym, *r.flow->operators().front(), [&](flow::FlowContext& ctx) {
      for (const auto& [id, o] : ctx.shadow.orders()) out.emplace(id, o);
    });
  };
  grab(a, sa);
  grab(b, sb);
  ASSERT_EQ(sa.size(), sb.size());
  for (const auto& [id, o] : sa) {
    auto it = sb.find(id);
    ASSERT_NE(it, sb.end()) << "order " << id;
    const flow::ShadowOrder& p = it->second;
    EXPECT_EQ(o.size, p.size) << id;
    EXPECT_EQ(o.addSize, p.addSize) << id;
    EXPECT_EQ(o.addTsNs, p.addTsNs) << id;
    EXPECT_EQ(o.price.ticks, p.price.ticks) << id;
    EXPECT_EQ(o.filled, p.filled) << id;
    EXPECT_EQ(o.cancelled, p.cancelled) << id;
  }
}

void expectSameStored(Rig& a, Rig& b) {
  for (const auto& k : a.flow->vocabulary()) {
    if (k.publication != flow::Publication::Stored) continue;
    EXPECT_EQ(a.stored(k.name), b.stored(k.name)) << k.name;
  }
}

} // namespace

// The ticket's own scenarios, each in both shapes: a same-price U behind
// another order at the touch, a same-price U of the touch's only order, a U
// away from the touch, a U of a large partially-filled order, and a U inside
// a refill window.
TEST(FlowReplaceTest, ItchReplaceAndDbnCancelPlusAddPublishTheSame) {
  Pair p;
  p.frame({add(1, Side::Bid, 10.00, 6000, kTs)});
  p.frame({add(2, Side::Bid, 10.00, 50, kTs)});
  p.frame({add(3, Side::Bid, 9.99, 200, kTs)});
  p.frame({add(4, Side::Ask, 10.01, 80, kTs)});
  p.frame({upd(1, 5000, MutationCause::Execution, kTs + 1 * kMs)});
  p.frame({del(2, MutationCause::Replace, kTs + 2 * kMs), add(6, Side::Bid, 10.00, 70, kTs + 2 * kMs, 2)});
  p.frame({del(1, MutationCause::Replace, kTs + 3 * kMs), add(7, Side::Bid, 10.00, 3000, kTs + 3 * kMs, 1)});
  p.frame({del(3, MutationCause::Replace, kTs + 4 * kMs), add(8, Side::Bid, 9.98, 200, kTs + 4 * kMs, 3)});
  p.frame({del(4, MutationCause::Replace, kTs + 5 * kMs), add(9, Side::Ask, 10.01, 90, kTs + 5 * kMs, 4)});
  p.frame({upd(6, 20, MutationCause::Execution, kTs + 6 * kMs)});
  p.frame({del(7, MutationCause::Replace, kTs + 7 * kMs), add(10, Side::Bid, 10.00, 30, kTs + 7 * kMs, 7)});
  EXPECT_FALSE(p.itch.log.empty());
  EXPECT_EQ(p.itch.log, p.dbn.log);
  expectSameStored(p.itch, p.dbn);
  expectSameShadow(p.itch, p.dbn);
}

// The same over a long randomised run on both sides of a tight book: adds
// (some large), cancels, ITCH replaces at the same or a new price, MBO
// modifies, partial and full executions, duplicate-id adds, unattributed
// trades, and runs of executions sharing one tsNs (sweeps). The book starts
// with orders resting before connect, so the unknown-order, ghost and FIFO
// paths run too. Every notification agrees, in order.
TEST(FlowReplaceTest, RandomRunPublishesTheSameInBothShapes) {
  Pair p(/*attach=*/false);
  std::mt19937_64 rng(0xD11u);
  struct Live { uint64_t id; Side side; };
  std::vector<Live> live;
  uint64_t next = 1, ts = kTs;
  for (; next <= 40; ++next) {   // before connect: unknown to the shadow
    const Side s = next % 2 ? Side::Bid : Side::Ask;
    p.frame({add(next, s, (s == Side::Bid ? 9.40 : 9.50) + 0.01 * static_cast<double>(next % 10), 100, ts)});
    live.push_back({next, s});
  }
  p.attach();
  auto pick = [&]() -> std::size_t { return std::uniform_int_distribution<std::size_t>(0, live.size() - 1)(rng); };
  auto px   = [&](Side s) {
    const double base = s == Side::Bid ? 9.40 : 9.50;
    return base + 0.01 * static_cast<double>(rng() % 10);
  };
  auto size = [&]() -> uint64_t { return rng() % 20 == 0 ? 5000 + rng() % 5000 : 1 + rng() % 500; };
  std::size_t events = 0, replaces = 0;
  for (int i = 0; i < 20000; ++i) {
    if (rng() % 4 != 0) ts += std::uniform_int_distribution<uint64_t>(0, 15 * kMs)(rng);
    const unsigned op = live.empty() ? 0 : static_cast<unsigned>(rng() % 13);
    if (op <= 2) {
      const Side s = rng() % 2 ? Side::Bid : Side::Ask;
      p.frame({add(next, s, px(s), size(), ts)});
      live.push_back({next++, s});
    } else if (op <= 3) {
      const std::size_t k = pick();
      p.frame({del(live[k].id, MutationCause::Cancel, ts)});
      live.erase(live.begin() + static_cast<std::ptrdiff_t>(k));
    } else if (op <= 6) {                       // ITCH U
      const std::size_t k = pick();
      const Side s = live[k].side;
      p.frame({del(live[k].id, MutationCause::Replace, ts),
               add(next, s, px(s), size(), ts, live[k].id)});
      live[k].id = next++;
      ++replaces;
    } else if (op == 7) {                       // MBO modify
      const std::size_t k = pick();
      p.frame({upd(live[k].id, size(), MutationCause::Replace, ts, px(live[k].side))});
    } else if (op == 8) {                       // duplicate-id add
      const std::size_t k = pick();
      p.frame({add(live[k].id, live[k].side, px(live[k].side), size(), ts)});
    } else if (op <= 10) {                      // partial execution
      const std::size_t k = pick();
      p.frame({upd(live[k].id, 1, MutationCause::Execution, ts)});
    } else if (op == 12) {                      // unattributed trade at a touch
      const bool sell = rng() % 2;
      p.frame({trade(sell ? 9.49 : 9.50, 1 + rng() % 300, sell ? Aggressor::Sell : Aggressor::Buy,
                     /*bookNeutral=*/false, ts)});
    } else {                                    // full execution
      const std::size_t k = pick();
      p.frame({del(live[k].id, MutationCause::Execution, ts)});
      live.erase(live.begin() + static_cast<std::ptrdiff_t>(k));
    }
    ASSERT_EQ(p.itch.log, p.dbn.log) << "event " << i;
    events += p.itch.log.size();
    p.itch.log.clear();
    p.dbn.log.clear();
  }
  EXPECT_GT(replaces, 4000u);
  EXPECT_GT(events, 20000u) << "the run published";
  expectSameStored(p.itch, p.dbn);
  expectSameShadow(p.itch, p.dbn);
}
