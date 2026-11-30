// ENC-1673 (SPEC 2026-11-17-order-flow-pipelines D12): an MBO modify
// (update{Replace}: same id, absolute new size, optional new price) is
// classified once against the order's prior shadow state. A same-price shrink
// is a partial cancel that keeps the order's place and lifecycle; a size-up or
// a price change is pull + re-post — the old order ends as a cancel of its
// full size and the re-post is a new order.
#include "FlowTestRig.hpp"

#include "krn/flow/AbsorptionOperator.hpp"
#include "krn/flow/FleetingOperator.hpp"
#include "krn/flow/LargeOrderOperator.hpp"
#include "krn/flow/TouchDepletionOperator.hpp"

#include <gtest/gtest.h>

using namespace krn;
using namespace krn::flowtest;
using M = std::map<std::string, double>;
using flow::FleetingOperator;
using flow::LargeOrderOperator;
using flow::ModifyKind;
using flow::TouchDepletionOperator;

namespace {

constexpr uint64_t kMs = 1'000'000;

const std::string& kFilled = LargeOrderOperator::kFilled;
const std::string& kCanc   = LargeOrderOperator::kCancelled;
const std::string& kLife   = LargeOrderOperator::kLifetimeMs;
const std::string& kEndF   = LargeOrderOperator::kEndFill;
const std::string& kEndC   = LargeOrderOperator::kEndCancel;
const std::string& kActive = LargeOrderOperator::kActive;
const std::string& kAdds   = FleetingOperator::kAdds;
const std::string& kFleet  = FleetingOperator::kCancelled;

M only(const M& all, const std::string& prefix) {
  M out;
  for (const auto& [k, v] : all)
    if (k.rfind(prefix, 0) == 0) out[k] = v;
  return out;
}

// Records FlowEvent::modify and the shadow's view of each update.
struct Probe final : flow::IFlowOperator {
  struct Seen {
    ModifyKind kind;
    std::optional<flow::ShadowOrder> before, after;
  };
  std::vector<Seen>* seen;
  explicit Probe(std::vector<Seen>* s) : seen(s) {}
  std::string_view name() const override { return "probe"; }
  std::vector<flow::FlowKey> keys() const override { return {}; }
  void onEvent(flow::FlowContext& ctx) override {
    const flow::FlowEvent& ev = *ctx.event;
    if (ev.kind == flow::FlowEventKind::Update) seen->push_back({ev.modify, ev.before, ev.after});
  }
};

struct ProbeRig {
  OrderBookManager                            mgr;
  AtomicStore                                 store;
  Dispatcher                                  dispatcher{nullptr, &store};
  std::shared_ptr<feed::FlowObserverRegistry> reg = std::make_shared<feed::FlowObserverRegistry>();
  std::shared_ptr<flow::FlowComponent>        flow;
  feed::IngressApplier                        applier{&dispatcher, &mgr, reg};
  std::vector<Probe::Seen>                    seen;

  ProbeRig() {
    mgr.setTickSize(kSym, 0.01);
    std::vector<std::unique_ptr<flow::IFlowOperator>> ops;
    ops.push_back(std::make_unique<Probe>(&seen));
    flow = std::make_shared<flow::FlowComponent>(
        flow::FlowComponent::Env{&dispatcher, &store, &mgr, nullptr}, std::move(ops));
    reg->add(flow);
  }
  void frame(std::vector<FeedEvent> f) { applier.apply(f); }
};

} // namespace

// The one decision every operator reads: FlowEvent::modify.
TEST(FlowModifyTest, ClassifiesAgainstThePriorShadowState) {
  ProbeRig r;
  r.frame({add(1, Side::Bid, 10.00, 100, kTs)});
  r.frame({upd(1, 60, MutationCause::Replace, kTs + 1, 10.00)});    // same price, down
  r.frame({upd(1, 90, MutationCause::Replace, kTs + 2, 10.00)});    // same price, up
  r.frame({upd(1, 90, MutationCause::Replace, kTs + 3, 9.99)});     // reprice, same size
  r.frame({upd(1, 40, MutationCause::Replace, kTs + 4, 10.00)});    // reprice, down
  r.frame({upd(1, 30, MutationCause::Cancel, kTs + 5)});            // not a modify
  ASSERT_EQ(r.seen.size(), 5u);
  EXPECT_EQ(r.seen[0].kind, ModifyKind::Shrink);
  EXPECT_EQ(r.seen[1].kind, ModifyKind::Repost);
  EXPECT_EQ(r.seen[2].kind, ModifyKind::Repost);
  EXPECT_EQ(r.seen[3].kind, ModifyKind::Repost) << "a price change re-posts whatever the size";
  EXPECT_EQ(r.seen[4].kind, ModifyKind::None);

  // Shrink: the order keeps its history, the removed shares are cancelled.
  ASSERT_TRUE(r.seen[0].after);
  EXPECT_EQ(r.seen[0].after->cancelled, 40u);
  EXPECT_EQ(r.seen[0].after->addTsNs, kTs);
  EXPECT_EQ(r.seen[0].after->addSize, 100u);
  // Repost: `before` is the old order, `after` a fresh one at this event.
  ASSERT_TRUE(r.seen[1].before && r.seen[1].after);
  EXPECT_EQ(r.seen[1].before->cancelled, 40u);
  EXPECT_EQ(r.seen[1].before->size, 60u);
  EXPECT_EQ(r.seen[1].after->addTsNs, kTs + 2);
  EXPECT_EQ(r.seen[1].after->addSize, 90u);
  EXPECT_EQ(r.seen[1].after->cancelled, 0u);
  EXPECT_EQ(r.seen[1].after->filled, 0u);
  // A re-post that also shrinks counts nothing as a partial cancel: the old
  // order's full size is the pull, the new one starts at 40.
  ASSERT_TRUE(r.seen[3].after);
  EXPECT_EQ(r.seen[3].after->cancelled, 0u);
  EXPECT_EQ(r.seen[3].after->addSize, 40u);
  // Not a modify: the ordinary partial cancel.
  ASSERT_TRUE(r.seen[4].after);
  EXPECT_EQ(r.seen[4].after->cancelled, 10u);
}

// Ticket acceptance (1): a large order of 6000 modified to 4000 at the same
// price, then fully executed, publishes large.end.fill with filled=4000,
// cancelled=2000 (sum = add size), and no fleeting.cancelled.
TEST(FlowModifyTest, LargeShrinkInPlaceThenFillIsAPartialCancel) {
  Rig r;
  r.frame({add(1, Side::Bid, 10.00, 6000, kTs)});
  EXPECT_EQ(r.stored(kActive), 1);
  r.take();
  r.frame({upd(1, 4000, MutationCause::Replace, kTs + 1 * kMs, 10.00)});
  M mod = r.take();
  EXPECT_EQ(only(mod, "flow.large."), M{}) << "the lifecycle continues";
  EXPECT_EQ(only(mod, "flow.fleeting."), M{}) << "a shrink in place is no pull and no add";
  EXPECT_EQ(only(mod, "flow.touch."), (M{{TouchDepletionOperator::kBidCancelled, 2000}}))
      << "P1 counts the delta only, never old-out + new-in";
  EXPECT_EQ(r.stored(kActive), 1);

  r.frame({upd(1, 1000, MutationCause::Execution, kTs + 2 * kMs)});
  r.frame({del(1, MutationCause::Execution, kTs + 4 * kMs)});
  M end = r.take();
  EXPECT_EQ(only(end, "flow.large."), (M{{kFilled, 4000}, {kCanc, 2000}, {kLife, 4}, {kEndF, 1}}));
  EXPECT_EQ(end[kFilled] + end[kCanc], 6000) << "filled + cancelled = the add size";
  EXPECT_EQ(end.count(kFleet), 0u);
  EXPECT_EQ(r.stored(kActive), 0);
}

// Ticket acceptance (2): the same order modified up to 7000 publishes
// large.end.cancel with cancelled=6000, increments fleeting.adds once for the
// re-post, and a later fill of the 7000 is judged as a new order.
TEST(FlowModifyTest, LargeSizeUpIsAPullPlusARepost) {
  Rig r;
  r.frame({add(1, Side::Bid, 10.00, 6000, kTs)});
  r.take();
  r.frame({upd(1, 7000, MutationCause::Replace, kTs + 10 * kMs, 10.00)});
  M mod = r.take();
  EXPECT_EQ(only(mod, "flow.large."), (M{{kCanc, 6000}, {kLife, 10}, {kEndC, 1}}))
      << "the old order ends as a cancel of its full size";
  EXPECT_EQ(mod[kAdds], 1) << "the re-post is one new order";
  EXPECT_EQ(mod[kFleet], 1) << "the old order, pulled 10 ms after its add, is fleeting";
  EXPECT_EQ(only(mod, "flow.touch."), (M{{TouchDepletionOperator::kBidCancelled, 6000}}))
      << "the old size out; the level's only order, so the re-post opens the level (as a U)";
  EXPECT_EQ(r.stored(kActive), 1) << "the 7000 re-post is large on its own";

  // The re-post's history starts at the modify: its fills and lifetime only.
  r.frame({upd(1, 6500, MutationCause::Execution, kTs + 12 * kMs)});
  r.frame({del(1, MutationCause::Execution, kTs + 15 * kMs)});
  M end = r.take();
  EXPECT_EQ(only(end, "flow.large."), (M{{kFilled, 7000}, {kLife, 5}, {kEndF, 1}}))
      << "a new order: filled 7000, nothing cancelled, lifetime from the modify";
  EXPECT_EQ(end.count(kFleet), 0u) << "a fill is not a pull";
  EXPECT_EQ(r.stored(kActive), 0);
}

// The re-post's age for P4 starts at the modify, not at the original add.
TEST(FlowModifyTest, RepostAgeStartsAtTheModify) {
  Rig r;
  r.frame({add(1, Side::Bid, 10.00, 100, kTs)});
  r.take();
  r.frame({upd(1, 150, MutationCause::Replace, kTs + 60 * kMs, 10.00)});
  M mod = r.take();
  EXPECT_EQ(mod.count(kFleet), 0u) << "the old order was 60 ms old: not fleeting";
  EXPECT_EQ(mod[kAdds], 1);
  r.frame({del(1, MutationCause::Cancel, kTs + 70 * kMs)});
  EXPECT_EQ(r.take()[kFleet], 1) << "10 ms after the re-post: fleeting";
}

// A price change re-posts whatever the size: a large order repriced (and
// shrunk) ends as a cancel of its FULL size, and the re-post is judged anew.
TEST(FlowModifyTest, RepriceIsAPullPlusARepostEvenWhenItShrinks) {
  Rig r;
  r.frame({add(9, Side::Bid, 10.00, 10, kTs)});   // keeps 10.00 the touch
  r.frame({add(1, Side::Bid, 9.99, 6000, kTs)});
  r.take();
  r.frame({upd(1, 5500, MutationCause::Replace, kTs + 3 * kMs, 9.98)});
  M mod = r.take();
  EXPECT_EQ(only(mod, "flow.large."), (M{{kCanc, 6000}, {kLife, 3}, {kEndC, 1}}));
  EXPECT_EQ(mod[kAdds], 1);
  EXPECT_EQ(r.stored(kActive), 1) << "5500 >= 5000: the re-post is large";
  r.frame({del(1, MutationCause::Cancel, kTs + 100 * kMs)});
  EXPECT_EQ(only(r.take(), "flow.large."), (M{{kCanc, 5500}, {kLife, 97}, {kEndC, 1}}));
}

// P1 with the standard book (bid 10.00 = #1 100 + #2 50): a shrink at the
// touch is cancelled by the delta; a size-up is old-out + new-in.
TEST(FlowModifyTest, TouchShrinkCountsTheDeltaOnly) {
  Rig r;
  seed(r);
  r.take();
  r.frame({upd(1, 60, MutationCause::Replace, kTs, 10.00)});
  EXPECT_EQ(only(r.take(), "flow.touch."), (M{{TouchDepletionOperator::kBidCancelled, 40}}));
  r.frame({upd(2, 70, MutationCause::Replace, kTs, 10.00)});
  EXPECT_EQ(only(r.take(), "flow.touch."),
            (M{{TouchDepletionOperator::kBidCancelled, 50}, {TouchDepletionOperator::kBidAdded, 70}}));
}

// P1 reads a growing or repricing modify exactly as the ITCH U of the same
// move (cancel, then a new order's add against the touch the cancel left).
TEST(FlowModifyTest, TouchRepostReadsAsTheEquivalentReplace) {
  struct Move { double px; uint64_t size; };
  const Move moves[] = {{10.00, 150}, {10.00, 130}, {9.99, 100}, {10.01, 20}, {9.98, 500}};
  for (bool alone : {true, false}) {
    for (const Move& mv : moves) {
      auto build = [&](Rig& r) {
        r.frame({add(1, Side::Bid, 10.00, 100)});
        if (!alone) r.frame({add(2, Side::Bid, 10.00, 50)});
        r.frame({add(3, Side::Bid, 9.99, 200)});
        r.frame({add(4, Side::Ask, 10.02, 80)});
        r.take();
      };
      Rig m, u;
      build(m);
      build(u);
      m.frame({upd(1, mv.size, MutationCause::Replace, kTs, mv.px)});
      u.frame({del(1, MutationCause::Replace), add(9, Side::Bid, mv.px, mv.size, kTs, 1)});
      EXPECT_EQ(only(m.take(), "flow.touch."), only(u.take(), "flow.touch."))
          << "alone=" << alone << " px=" << mv.px << " size=" << mv.size;
    }
  }
}

// P4: a shrink in place is no pull, so the order's later young cancel is its
// one and only fleeting pull.
TEST(FlowModifyTest, ShrinkThenYoungCancelIsFleetingOnce) {
  Rig r;
  r.frame({add(1, Side::Bid, 10.00, 100, kTs)});
  r.take();
  r.frame({upd(1, 60, MutationCause::Replace, kTs + 5 * kMs, 10.00)});
  EXPECT_EQ(only(r.take(), "flow.fleeting."), M{});
  r.frame({del(1, MutationCause::Cancel, kTs + 20 * kMs)});
  EXPECT_EQ(only(r.take(), "flow.fleeting."), (M{{kFleet, 1}})) << "20 ms after its add: one pull";
}

// P3: the re-post is an ordinary add — refill when it lands at the touch
// within the window of the tenure's last execution. A shrink is not.
TEST(FlowModifyTest, RepostAtTheTouchIsRefill) {
  Rig r;
  r.frame({add(1, Side::Bid, 10.00, 100, kTs)});
  r.frame({add(2, Side::Bid, 10.00, 100, kTs)});
  r.frame({upd(1, 40, MutationCause::Execution, kTs + 1 * kMs)});
  r.take();
  r.frame({upd(2, 80, MutationCause::Replace, kTs + 2 * kMs, 10.00)});
  EXPECT_EQ(r.take().count(flow::AbsorptionOperator::kRefillBid), 0u) << "a shrink adds nothing";
  r.frame({upd(2, 120, MutationCause::Replace, kTs + 3 * kMs, 10.00)});
  EXPECT_EQ(r.take()[flow::AbsorptionOperator::kRefillBid], 120) << "the re-post refills";
}

// Manager's note on ENC-1672: an order the shadow never saw added, repriced
// with no size (an unsized ghost), then sized up at the same price at the
// touch, goes to the back of its level, as in the book. The direction is read
// off the TobChange.
TEST(FlowModifyTest, UnsizedGhostSizeUpAtTheTouchGoesToTheBack) {
  Rig r(/*attach=*/false);
  r.frame({add(1, Side::Bid, 10.00, 100, kTs)});
  r.attach();
  r.frame({add(2, Side::Bid, 9.99, 50, kTs)});
  r.frame({feed::ObUpdateEvent{kSym, 1, 9.99, std::nullopt, std::nullopt, MutationCause::Replace, kTs}});
  r.frame({add(3, Side::Bid, 9.99, 30, kTs)});
  auto queue = [&] {
    flow::ShadowOrderBook::Queue q;
    r.flow->withSymbol(kSym, *r.flow->operators().front(), [&](flow::FlowContext& ctx) {
      if (const auto* l = ctx.shadow.level(Side::Bid, Price{999})) q = *l;
    });
    return q;
  };
  ASSERT_EQ(queue(), (flow::ShadowOrderBook::Queue{2, 1, 3})) << "#1 an unsized ghost behind #2";
  r.frame({upd(1, 150, MutationCause::Replace, kTs, 9.99)});
  EXPECT_EQ(queue(), (flow::ShadowOrderBook::Queue{2, 3, 1})) << "size up at the touch: back of 9.99";
  // Its size is now known: an unattributed trade of 80 takes #2 and #3, and
  // the shadow agrees with the book that #1 (150) is left.
  r.frame({trade(9.99, 80, Aggressor::Sell, false)});
  EXPECT_EQ(queue(), (flow::ShadowOrderBook::Queue{1}));
}
