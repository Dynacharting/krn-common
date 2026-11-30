#include "krn/flow/FleetingOperator.hpp"

#include <algorithm>
#include <iterator>
#include <unordered_map>

namespace krn::flow {

const std::string FleetingOperator::kAdds      = "flow.fleeting.adds";
const std::string FleetingOperator::kCancelled = "flow.fleeting.cancelled";
const std::string FleetingOperator::kRatio     = "flow.fleeting.ratio";

namespace {

// The last `window` adds, as a ring of 0/1 slots: slot of add #seq is
// seq % window and holds 1 once the order that add created is marked
// fleeting. One order marks at most one slot, so sum <= count and the ratio
// stays in [0, 1].
struct FleetingState final : OperatorState {
  explicit FleetingState(std::size_t window) : slots(window, 0) {}

  struct Order {
    uint64_t seq;       // the order's add
    uint64_t addTs;     // guards against a reused order id
    bool     counted;   // already marked fleeting
  };

  std::vector<uint8_t> slots;
  uint64_t adds = 0;   // adds seen; add #adds is the newest
  uint64_t sum  = 0;   // fleeting orders among the adds in the ring
  std::unordered_map<uint64_t, Order> orders;   // by orderId, live orders only

  uint64_t pushAdd() {
    const uint64_t seq = ++adds;
    uint8_t& slot = slots[seq % slots.size()];
    if (adds > slots.size()) sum -= slot;   // the oldest add leaves the ring
    slot = 0;
    return seq;
  }
  bool inRing(uint64_t seq) const { return seq != 0 && seq + slots.size() > adds; }
  void charge(uint64_t seq) {
    if (!inRing(seq)) return;   // its add already left the window
    uint8_t& slot = slots[seq % slots.size()];
    if (slot) return;
    slot = 1;
    ++sum;
  }
  double ratio() const {
    const uint64_t n = std::min<uint64_t>(adds, slots.size());
    return n ? static_cast<double>(sum) / static_cast<double>(n) : 0.0;
  }
  Order* orderOf(const ShadowOrder& o) {
    auto it = orders.find(o.orderId);
    return it != orders.end() && it->second.addTs == o.addTsNs ? &it->second : nullptr;
  }
  void end(const ShadowOrder& o) {
    auto it = orders.find(o.orderId);
    if (it != orders.end() && it->second.addTs == o.addTsNs) orders.erase(it);
  }
  // An order older than maxAgeNs can never become fleeting: forget it, so the
  // map is bounded by the orders added within maxAgeNs (plus live ones until
  // the next sweep). Run every kSweepEvery adds: amortised O(1).
  void sweep(uint64_t nowNs, uint64_t maxAgeNs) {
    for (auto it = orders.begin(); it != orders.end();) {
      const bool old = nowNs > it->second.addTs && nowNs - it->second.addTs >= maxAgeNs;
      it = old ? orders.erase(it) : std::next(it);
    }
  }
};

constexpr uint64_t kSweepEvery = 1024;

} // namespace

bool FleetingOperator::isNewOrder(const FlowEvent& ev) {
  // SPEC D11: every add is a new order, an ITCH U's add half included. SPEC
  // D12: so is the re-post of an MBO modify that sizes up or reprices.
  return ev.kind == FlowEventKind::Add ||
         (ev.kind == FlowEventKind::Update && ev.modify == ModifyKind::Repost);
}

bool FleetingOperator::isFleetingCancel(const FlowEvent& ev, uint64_t maxAgeNs) {
  if (ev.orderUnknown || !ev.before) return false;
  const ShadowOrder& b = *ev.before;
  switch (ev.kind) {
    case FlowEventKind::Delete:
      // delete{Replace} is an ITCH U's delete half: a cancel (D11).
      if (ev.cause != feed::MutationCause::Cancel && ev.cause != feed::MutationCause::Replace)
        return false;
      break;
    case FlowEventKind::Update:
      // SPEC D12: a modify that sizes up or reprices pulls the order; one
      // that shrinks in place is a partial cancel, a pull only when it takes
      // the order to zero.
      if (ev.modify == ModifyKind::Repost) break;
      if ((ev.cause == feed::MutationCause::Cancel || ev.cause == feed::MutationCause::Replace) &&
          !ev.after)
        break;   // cancelled to zero
      return false;
    case FlowEventKind::Add:
      // Review F2: an add of a resting id is delete-then-add; the displaced
      // order (`before`) was pulled.
      if (!ev.duplicateAdd) return false;
      break;
    default:
      return false;
  }
  const uint64_t age = ev.tsNs > b.addTsNs ? ev.tsNs - b.addTsNs : 0;
  return age < maxAgeNs;
}

std::vector<FlowKey> FleetingOperator::keys() const {
  return {
    {kAdds, Publication::Pushed},
    {kCancelled, Publication::Pushed},
    {kRatio, Publication::Pushed},
  };
}

void FleetingOperator::configure(const FlowConfig& cfg, FlowComponent&) {
  maxAgeNs_ = cfg.fleetingMaxAgeNs;
  window_   = cfg.fleetingWindow ? cfg.fleetingWindow : 1;
}

std::unique_ptr<OperatorState> FleetingOperator::makeState() const {
  return std::make_unique<FleetingState>(window_);
}

void FleetingOperator::onEvent(FlowContext& ctx) {
  const FlowEvent& ev = *ctx.event;
  auto& st = ctx.stateAs<FleetingState>();

  // A pull first (a duplicate-id add pulls the displaced order before its own
  // add creates a new one under the same id).
  if (isFleetingCancel(ev, maxAgeNs_)) {
    // Once per order. No record (an order whose add this operator never saw,
    // e.g. a reused id) cannot be deduplicated, so it is not counted.
    FleetingState::Order* o = st.orderOf(*ev.before);
    if (o && !o->counted) {
      o->counted = true;
      st.charge(o->seq);
      ctx.pub.increment(ctx.symbol, kCancelled, 1.0);
    }
  }

  // The order ends: forget it. A D12 re-post ends the old order before the
  // new one (same id) is recorded below.
  if (ev.before && !ev.orderUnknown) {
    const bool ends = ev.kind == FlowEventKind::Delete ||
                      (ev.kind == FlowEventKind::Update &&
                       (!ev.after || ev.modify == ModifyKind::Repost)) ||
                      (ev.kind == FlowEventKind::Add && ev.duplicateAdd);
    if (ends) st.end(*ev.before);
  }
  for (const UnattributedFill& f : ev.fills)
    if (f.terminal) st.end(f.before);

  if (isNewOrder(ev)) {
    const uint64_t seq = st.pushAdd();
    if (!ev.shadowSkipped) st.orders[ev.orderId] = {seq, ev.tsNs, false};
    if (seq % kSweepEvery == 0) st.sweep(ev.tsNs, maxAgeNs_);
    ctx.pub.increment(ctx.symbol, kAdds, 1.0);
    ctx.pub.level(ctx.symbol, kRatio, st.ratio());
  }
}

void FleetingOperator::onReset(FlowContext& ctx) {
  // The shadow is cleared, so no order can be pulled any more; the ring (the
  // symbol's rate) is kept.
  ctx.stateAs<FleetingState>().orders.clear();
}

} // namespace krn::flow
