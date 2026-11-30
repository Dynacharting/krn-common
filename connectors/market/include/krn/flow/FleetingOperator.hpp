#pragma once

#include <cstddef>
#include <cstdint>
#include <string>
#include <vector>

#include "krn/flow/IFlowOperator.hpp"

namespace krn::flow {

// P4 — fleeting-order rate (SPEC 2026-11-17-order-flow-pipelines D5, Q3
// settled: the ratio is the operator's own rolling series, no two-window join).
//
//   flow.fleeting.adds       Pushed  1 per new order: every add (SPEC D11) and the
//                                    re-post of a size-up/reprice MBO modify (D12)
//   flow.fleeting.cancelled  Pushed  1 per fleeting ORDER, at its first young pull
//   flow.fleeting.ratio      Pushed  fleeting orders / adds over the last flow.fleeting.window
//                                    adds, in [0, 1], published on every add — INCLUDING 0
//                                    (a level, FlowPublisher::level), so a bucket's `last` is exact
//
// Rules:
//   - Every add counts. An ITCH replace (U: delete{Replace} + add of a new id)
//     is a cancel plus a new order (SPEC D11, as Databento normalizes it): its
//     add half takes `adds`, a ratio push and a window slot, and its age starts
//     at the U's tsNs. The link between the ids is never read.
//   - An MBO modify (update{Replace}, same id) is read off FlowEvent::modify
//     (SPEC D12). A size-up or a price change (Repost) is pull + re-post: the
//     old order is a pull judged on its own age, and the re-post is a new
//     order — `adds`, a ratio push and a window slot, its age from this
//     event's tsNs. A same-price shrink (Shrink) is a partial cancel: no pull,
//     no add, the order keeps its age.
//   - A fleeting cancel is a removal-by-pull of a KNOWN order whose age is
//     < flow.fleeting.maxAgeNs (default 50 ms; strictly less). Age is the
//     event's tsNs minus the order's own addTsNs. Counted: delete{Cancel},
//     delete{Replace} (an ITCH U's delete half — judged on the OLD order's own
//     age), update{Cancel|Replace} to size 0, a Repost modify, and a
//     duplicate-id add (review F2: delete-then-add — the displaced order is
//     pulled; the add itself also counts as a new order). NOT counted: a
//     partial cancel (update{Cancel} to a size > 0, or a Shrink modify — the
//     order still rests), executions, cause Unknown, and an order resting
//     before the shadow started (FlowEvent::orderUnknown — its age is unknown).
//   - ONCE PER ORDER: the first such pull of an order marks it fleeting and
//     publishes cancelled=1; it is charged to the ring slot of that order's
//     add, so each slot is 0 or 1 and the ratio stays in [0, 1].
//   - The window is a ring of the last `window` adds; slot = 1 when the order
//     that add created was marked fleeting. The ratio is (marked slots) /
//     (adds in the ring); during warm-up the denominator is the adds seen so
//     far. An order marked after its add left the ring still counts in
//     `cancelled`, but not in the ratio.
//   - Per-order state lives only for orders younger than maxAgeNs (swept every
//     1024 adds) and is dropped at the order's terminal event and at a book
//     reset, so it is bounded by the adds within maxAgeNs.
//   - A book reset keeps the ring: the rate is a statistic of the symbol's
//     order flow, not of one book epoch (P5's size median is kept the same way).
class FleetingOperator final : public IFlowOperator {
public:
  static const std::string kAdds;
  static const std::string kCancelled;
  static const std::string kRatio;

  // Is this event a fleeting cancel under `maxAgeNs`? (exposed for tests)
  static bool isFleetingCancel(const FlowEvent& ev, uint64_t maxAgeNs);
  // Is this event a new order? (every add — D11; a Repost modify — D12)
  static bool isNewOrder(const FlowEvent& ev);

  std::string_view name() const override { return "fleeting"; }
  std::vector<FlowKey> keys() const override;
  void configure(const FlowConfig& cfg, FlowComponent& component) override;
  std::unique_ptr<OperatorState> makeState() const override;
  void onEvent(FlowContext& ctx) override;
  void onReset(FlowContext& ctx) override;

private:
  uint64_t    maxAgeNs_ = FlowConfig{}.fleetingMaxAgeNs;
  std::size_t window_   = FlowConfig{}.fleetingWindow;
};

} // namespace krn::flow
