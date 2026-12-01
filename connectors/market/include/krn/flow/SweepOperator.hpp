#pragma once

#include <atomic>
#include <cstddef>
#include <cstdint>
#include <functional>
#include <memory>
#include <mutex>
#include <string>
#include <unordered_map>

#include "krn/flow/IFlowOperator.hpp"

namespace krn::flow {

// P2 — sweeps (ENC-1647, SPEC 2026-11-17-order-flow-pipelines D5 P2, rev 3).
//
// An *aggressive event* is the executions of ONE symbol that share one
// exchange tsNs and one resting side. A *sweep* is an aggressive event whose
// executions span >= flow.sweep.minLevels (default 2) distinct prices. Each
// sweep publishes, once, when its run closes — every key from the same close,
// so a bucket's `last` of each pairs up:
//
//   flow.sweep.levels    Pushed  distinct prices the run executed at
//   flow.sweep.notional  Pushed  sum of shares x price over the run's executions
//   flow.sweep.px        Pushed  price of the run's last execution (the deepest level reached)
//   flow.sweep.side      Pushed  +1 buy aggressor (resting asks hit), -1 sell aggressor (resting bids hit)
//   flow.sweep.count     Pushed  1 per sweep
//
// Publication order within one close is fixed: levels, notional, px, side,
// count. `side` comes after px and notional because the orderflow-v1 recipe
// (embassy) packs {v: px|notional, side} with a combineLatest headed by the
// side push; FlowSweepTest.SideIsPublishedAfterPxAndNotional pins it.
//
// What counts as an execution:
//   - an Update/Delete with MutationCause::Execution. Side, price and shares
//     come from the shadow order (`before`; shares = before.size - after.size);
//     for an order the shadow never saw, from the TobChange (the one side whose
//     pre touch lost shares: its pre price, the shares it lost) — skipped when
//     neither or both touches moved.
//   - an unattributed trade (D3: a non-bookNeutral trade that consumed the
//     book): a single-level execution at the trade price, on the passive side
//     (the aggressor's opposite; with no aggressor, by price against the pre
//     touch, as OrderBook::applyTrade decides).
//   - a bookNeutral print is NOT an execution here — the displayed fill (E) is
//     already its own Execution event and a hidden print (P) took no displayed
//     level. With the run's tsNs it is skipped and does not break the run.
//   - adds, cancels and replaces with the run's tsNs do not break it either
//     (the unfilled remainder of an aggressive limit order rests at that tsNs).
//
// matchNumber is not the grouping key (it is per execution).
//
// A run closes (and publishes, if it is a sweep):
//   - on the first event with a different tsNs for its own symbol;
//   - in onBeforeEventTimed, on the first event of ANY symbol with a LATER
//     exchange tsNs. It does not say which ingress an event came from, so "later"
//     is judged across all ingress sources of the component;
//   - on a book reset of its symbol (the executions were observed; the run is
//     published as far as it got).
// That is all: time advances only on data, never on a wall clock or a timer
// (chart fill SPEC D-f, ENC-1767). A quiet market's open run closes on the
// next timed event of any symbol on the component (with a strictly later
// tsNs). That includes a session's last run, and a run whose tsNs is far
// ahead of the others' (a corrupt stamp, or a second ingress on another time
// base): it stays open until data passes it. If the source sends nothing
// more, that is a data gap (P1), closed by joining a heartbeat source, not
// here.
// flow.sweep.closeMs is deprecated: still accepted, warned once, no effect. Any later event
// already closes a run before closeMs of event time could pass.
// The two resting sides are separate runs: executions on both sides at one
// tsNs are two aggressive events, and interleaving does not break either.
//
// tsNs == 0 (D6; an untimed event is a data gap, with no receive-clock
// fallback): there is no instant to share, so such an execution is an
// aggressive event of its own: one level, published at once only when
// flow.sweep.minLevels is 1. It closes its own symbol's open run (a different
// instant), but never another symbol's: it carries no time to compare.
// onBeforeEventTimed's `exchangeTs` says whether a time is present.
class SweepOperator final : public IFlowOperator {
public:
  static const std::string kLevels, kNotional, kPx, kSide, kCount;

  std::string_view name() const override { return "sweep"; }
  std::vector<FlowKey> keys() const override;
  void configure(const FlowConfig& cfg, FlowComponent& component) override;
  std::unique_ptr<OperatorState> makeState() const override;
  void onBeforeEventTimed(const std::string& symbol, uint64_t tsNs, bool exchangeTs) override;
  void onEvent(FlowContext& ctx) override;
  void onReset(FlowContext& ctx) override;

  // Symbols with an open run (diagnostics, tests).
  std::size_t openSymbols() const;

private:
  void closeAll_(FlowContext& ctx);

  FlowComponent*         component_ = nullptr;
  uint32_t               minLevels_ = 2;

  // Symbols with an open run. Lock order: a symbol's mutex, then mu_ — never
  // the reverse (onBeforeEventTimed drops mu_ before withSymbol). The value
  // is the run's exchange tsNs.
  mutable std::mutex                        mu_;
  std::unordered_map<std::string, uint64_t> open_;
  std::atomic<std::size_t>                  openCount_{0};
};

} // namespace krn::flow
