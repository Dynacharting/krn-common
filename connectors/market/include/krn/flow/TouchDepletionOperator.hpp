#pragma once

#include <string>

#include "krn/flow/IFlowOperator.hpp"

namespace krn::flow {

// P1 — touch depletion: filled vs pulled (SPEC 2026-11-17-order-flow-pipelines
// D5). Shares removed from / added to the touch level by one event, split by
// cause. "Touch" is the best price on that side BEFORE the event
// (TobChange.pre); a side with no pre touch has nothing to deplete.
//
//   flow.touch.{bid,ask}.filled     Pushed  shares executed off the touch
//   flow.touch.{bid,ask}.cancelled  Pushed  shares pulled off the touch
//   flow.touch.{bid,ask}.added      Pushed  shares added at the touch price
//
// Rules, per event:
//   - removal at the touch, classified by MutationCause: Execution -> filled;
//     Cancel -> cancelled; Replace -> cancelled (D11: an ITCH U's delete half
//     is a cancel). Unknown -> neither (counted by the core in
//     flow.meta.unknown_cause).
//   - an unattributed execution (D3: a non-bookNeutral trade that consumed
//     the book with no per-order event) -> filled, by the touch's size change.
//   - add at the touch price -> added. An add at a better price opens a new
//     level and is not "at the touch"; an add into an empty side is not either.
//   - ITCH U (delete{Replace} + add of a new id) is a cancel plus a new
//     order (SPEC D11): the delete half's shares are cancelled when the old
//     order was at the touch, and the add half is an ordinary add judged
//     against the touch the delete left. So a same-price U of the level's
//     only order reads cancelled (old size) and no added — the add opens a
//     level — which is what the two events read separately, and what a DBN MBO
//     stream (cancel + add, no link) produces. The link between the ids is not read.
//   - MBO modify (update{Replace}, same id), as FlowEvent::modify classifies
//     it (SPEC D12): a same-price shrink is a partial cancel -> cancelled by
//     the shares removed only; a size-up or a price change is pull + re-post
//     -> cancelled (the old size, when it was at the touch) + added (the new
//     size), never the net. As with an ITCH U, the re-post is judged against
//     the touch the pull left, so a size-up of the level's only order reads
//     cancelled (old size) and no added — the re-post opens the level.
//   - duplicate-id add (an add of an id already resting; OrderBook::addImpl
//     deletes the old order then adds the new one) -> the old order's shares
//     are cancelled when it was at the touch, and the new ones are added when
//     they land at the touch price. When the shadow never saw the old order
//     (it rested before connect), its shares are read off the TobChange:
//     what left a touch beyond this add's own change.
//   - an update moving an order onto the touch price -> added (its new size).
//   - bookNeutral prints change nothing (pre == post) and count nowhere.
//   - an update/delete of an order the shadow never saw: fall back on the
//     TobChange — the touch's size change on each side, classified by cause
//     (an MBO modify of such an order is then the net, not the split).
class TouchDepletionOperator final : public IFlowOperator {
public:
  static const std::string kBidFilled, kBidCancelled, kBidAdded;
  static const std::string kAskFilled, kAskCancelled, kAskAdded;

  struct Amounts {
    uint64_t filled = 0, cancelled = 0, added = 0;
  };
  struct Result {
    Amounts bid, ask;
  };
  // The whole P1 rule for one resolved event (exposed for tests).
  static Result evaluate(const FlowEvent& ev);

  std::string_view name() const override { return "touch"; }
  std::vector<FlowKey> keys() const override;
  void onEvent(FlowContext& ctx) override;
};

} // namespace krn::flow
