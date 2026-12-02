#include "krn/feed/IngressApplier.hpp"

#include "krn/Dispatcher.hpp"
#include "krn/Event.hpp"
#include "krn/book/OrderBookManager.hpp"
#include "krn/util/Logger.hpp"
#include "krn/util/Metrics.hpp"

#include <algorithm>
#include <limits>
#include <exception>
#include <type_traits>
#include <utility>
#include <variant>

namespace krn::feed {

// ---------------------------------------------------------------------------
// FlowObserverRegistry — copy-on-write list, so a frame in flight iterates a
// stable snapshot and add/remove never block on (or invalidate) a notify.
// ---------------------------------------------------------------------------
void FlowObserverRegistry::add(std::shared_ptr<IFlowObserver> obs) {
    if (!obs) return;
    std::lock_guard<std::mutex> lk(mu_);
    auto next = std::make_shared<List>(*list_);
    next->push_back(std::move(obs));
    list_ = std::move(next);
    empty_.store(false, std::memory_order_release);
}

void FlowObserverRegistry::remove(const IFlowObserver* obs) {
    std::lock_guard<std::mutex> lk(mu_);
    auto next = std::make_shared<List>(*list_);
    next->erase(std::remove_if(next->begin(), next->end(),
                               [obs](const auto& p) { return p.get() == obs; }),
                next->end());
    empty_.store(next->empty(), std::memory_order_release);
    list_ = std::move(next);
}

void FlowObserverRegistry::clear() {
    std::lock_guard<std::mutex> lk(mu_);
    list_ = std::make_shared<const List>();
    empty_.store(true, std::memory_order_release);
}

std::shared_ptr<const FlowObserverRegistry::List> FlowObserverRegistry::snapshot() const {
    std::lock_guard<std::mutex> lk(mu_);
    return list_;
}

bool FlowObserverRegistry::empty() const {
    return empty_.load(std::memory_order_acquire);
}

// ---------------------------------------------------------------------------
// IngressApplier
// ---------------------------------------------------------------------------
IngressApplier::IngressApplier(Dispatcher* dispatcher,
                               OrderBookManager* obManager,
                               std::shared_ptr<FlowObserverRegistry> observers)
    : dispatcher_(dispatcher), obManager_(obManager), observers_(std::move(observers)) {}

IngressApplier::FrameResult IngressApplier::apply(std::vector<FeedEvent>& frame) {
    const bool drop = seqGate(frame);
    return applyGated(frame, drop);
}

// M7: per-message gap detection. A single wire frame may expand into several
// FeedEvents (e.g. replace -> delete+add), so evaluate the frame's sequence
// exactly once — on the first order-book event, which carries the resolved
// symbol plus the optional wire seq. If onSeq reports a gap/stale state, drop
// this frame's book mutations (subsequent frames are auto-gated by the
// manager until a snapshot resyncs). Conservative: events with no seq leave
// dropBook=false, so behavior is unchanged for sequence-less feeds (ITCH).
bool IngressApplier::seqGate(const std::vector<FeedEvent>& frame) {
    if (!obManager_) return false;
    bool dropBook = false;
    for (const auto& evt : frame) {
        const bool decided = std::visit([&](const auto& e) -> bool {
            using T = std::decay_t<decltype(e)>;
            if constexpr (std::is_same_v<T, ObAddEvent>    ||
                          std::is_same_v<T, ObUpdateEvent> ||
                          std::is_same_v<T, ObDeleteEvent> ||
                          std::is_same_v<T, ObTradeEvent>) {
                if (e.seq) { dropBook = !obManager_->onSeq(e.symbol, *e.seq); return true; }
            }
            return false;
        }, evt);
        if (decided) break;
    }
    return dropBook;
}

namespace {

using ObserverList = FlowObserverRegistry::List;

// An observer's exception must not abort the rest of the frame: the book has
// already taken this event, and skipping the frame's remaining events would
// leave the book half-applied.
void notifyAll(const ObserverList& obs, const FlowObservation& o) {
    for (const auto& ob : obs) {
        try {
            ob->onFlowEvent(o);
        } catch (const std::exception& ex) {
            KRN_METRIC_HIT("feed.flow_observer_error");
            krn::util::logger().log(krn::util::LogLevel::Warn,
                                    "feed.flow_observer.exception", {{"err", ex.what()}});
        } catch (...) {
            KRN_METRIC_HIT("feed.flow_observer_error");
            krn::util::logger().log(krn::util::LogLevel::Warn,
                                    "feed.flow_observer.exception", {{"err", "unknown"}});
        }
    }
}

} // namespace

// ENC-1817 (from ENC-1028): put the book's top on the tick as `bid`/`ask`.
//
// No ITCH message type carries a top-of-book field, so the reconstructed book
// is the only source of a bid/ask on an L3 feed, and this is the one place
// that holds both the tick and the book. An adapter emits a message's book
// mutations before its TickEvent, so this is the top of book after the message
// that produced the tick was applied.
//
// Absent is never zero, and never a stale price. A side this applier has
// never reported for the symbol injects nothing, so the atomic stays unset.
// A side it has reported that is now empty, or whose book is stale
// (gap-gated), injects NaN: AtomicStore cannot unset a key, so without it
// the last price would keep being served as current. NaN is the connector's
// "unknown" (the ob.* lane uses it for an empty side), it propagates into
// `spread`, and the engine sends it to clients as JSON null.
//
// Both sides come from one topOfBook() read under the symbol's lock, so the
// pair (and the spread) is never torn by another strand's mutation. A payload
// that already carries `bid`/`ask` (a pre-aggregated source) is left alone.
void IngressApplier::injectTopOfBook(TickEvent& e) {
    if (!obManager_ || !e.payload || !e.payload->IsObject()) return;
    auto& doc = *e.payload;
    const bool wantBid = !doc.HasMember("bid");
    const bool wantAsk = !doc.HasMember("ask");
    if (!wantBid && !wantAsk) return;

    const TopOfBook tob = obManager_->isStale(e.symbol)
                              ? TopOfBook{}
                              : obManager_->topOfBook(e.symbol);
    auto it = reported_.find(e.symbol);
    std::uint8_t seen = it == reported_.end() ? 0 : it->second;
    const std::uint8_t before = seen;

    auto& alloc = doc.GetAllocator();
    auto put = [&](bool want, const char* key, const TobLevel& lv, std::uint8_t bit) {
        if (!want) return;
        if (lv.present) {
            doc.AddMember(rapidjson::StringRef(key), lv.priceD, alloc);
            seen |= bit;
        } else if (seen & bit) {
            doc.AddMember(rapidjson::StringRef(key),
                          std::numeric_limits<double>::quiet_NaN(), alloc);
        }
    };
    put(wantBid, "bid", tob.bid, kReportedBid);
    put(wantAsk, "ask", tob.ask, kReportedAsk);
    if (seen != before) reported_[e.symbol] = seen;
}

IngressApplier::FrameResult IngressApplier::applyGated(std::vector<FeedEvent>& frame,
                                                       bool dropBook) {
    FrameResult r;
    r.dropBook = dropBook;

    // One snapshot per frame; with no observer the TobChange out-param stays
    // null and the manager does no extra work.
    // empty() is one atomic load, so a connector with no flow observer (the
    // common case today) takes no mutex and copies no shared_ptr per frame.
    std::shared_ptr<const ObserverList> obs;
    if (observers_ && !observers_->empty()) {
        auto snap = observers_->snapshot();
        if (snap && !snap->empty()) obs = std::move(snap);
    }

    // Review F2: the outcome of the latest Execution mutation per resting
    // order in this frame, so a print of a fill the book rejected (an
    // orphaned E print) is not observed. Only kept while observing; frames
    // are a handful of events, so a linear scan is cheapest.
    struct ExecOutcome { const std::string* symbol; uint64_t orderId; bool applied; };
    std::vector<ExecOutcome> execs;
    auto noteExecution = [&](const std::string& sym, uint64_t id, MutationCause cause, bool ok) {
        if (!obs || cause != MutationCause::Execution) return;
        for (auto& x : execs) {
            if (x.orderId == id && *x.symbol == sym) { x.applied = ok; return; }
        }
        execs.push_back(ExecOutcome{&sym, id, ok});
    };
    auto orphaned = [&](const ObTradeEvent& t) {
        if (!t.restingOrderId) return false;
        for (const auto& x : execs) {
            if (x.orderId == *t.restingOrderId && *x.symbol == t.symbol) return !x.applied;
        }
        return false;   // no Execution for this order in the frame: not orphaned
    };

    for (auto& evt : frame) {
        TobChange tc;
        TobChange* tcp = obs ? &tc : nullptr;

        // Observe after the mutator has returned (its locks released).
        auto applied = [&](bool unattributed) {
            ++r.applied;
            if (obs) {
                notifyAll(*obs, FlowObservation{evt, tc, unattributed});
                ++r.observed;
            }
        };

        std::visit([&](auto& e) {
            using T = std::decay_t<decltype(e)>;

            if constexpr (std::is_same_v<T, TickEvent>) {
                if (dispatcher_) {
                    injectTopOfBook(e);
                    Event tick;
                    tick.symbol  = std::move(e.symbol);
                    tick.payload = std::move(e.payload);
                    // ENC-1768 (chart fill D-f): the tick's own event time,
                    // when its source has one, is the engine's event time.
                    // 0 stays "none" (ITCH before the feed's session date,
                    // ENC-1827).
                    tick.eventTimeNs = static_cast<std::int64_t>(e.timestampNs);
                    dispatcher_->onTick(tick);
                }
            }
            else if constexpr (std::is_same_v<T, ObAddEvent>) {
                if (obManager_ && !dropBook &&
                    obManager_->onAdd(e.symbol, e.orderId, e.side, e.price, e.size, e.priority,
                                      FeedScope{}, /*idMissing=*/false, tcp)) {
                    obManager_->noteChangeTime(e.symbol, e.tsNs);
                    applied(false);
                }
            }
            else if constexpr (std::is_same_v<T, ObUpdateEvent>) {
                if (obManager_ && !dropBook) {
                    const bool ok = obManager_->onUpdate(e.symbol, e.orderId, FeedScope{},
                                                         e.newPrice, e.newSize,
                                                         /*synthetic=*/false, tcp);
                    noteExecution(e.symbol, e.orderId, e.cause, ok);
                    if (ok) { obManager_->noteChangeTime(e.symbol, e.tsNs); applied(false); }
                }
            }
            else if constexpr (std::is_same_v<T, ObDeleteEvent>) {
                // An `ungated` delete (adapter eviction, ENC-1657) is not part
                // of the wire message, so the frame's seq verdict does not
                // apply to it. Per-symbol stale gating in the manager still does.
                if (obManager_ && (!dropBook || e.ungated)) {
                    const bool ok = obManager_->onDelete(e.symbol, e.orderId, FeedScope{},
                                                         /*synthetic=*/false, tcp);
                    noteExecution(e.symbol, e.orderId, e.cause, ok);
                    if (ok) { obManager_->noteChangeTime(e.symbol, e.tsNs); applied(false); }
                }
            }
            else if constexpr (std::is_same_v<T, ObTradeEvent>) {
                if (!obManager_ || dropBook) return;
                if (!e.bookNeutral) {
                    // Consumes resting liquidity through OrderBook::applyTrade,
                    // with no per-order event: an unattributed execution (D3).
                    if (obManager_->onTrade(e.symbol, e.price, e.size, e.aggressor, tcp)) {
                        obManager_->noteChangeTime(e.symbol, e.timestampNs);
                        applied(true);
                    }
                    return;
                }
                // C1/M1: a print-only (bookNeutral) trade must NOT consume the
                // book — executions already mutate it via explicit
                // add/update/delete, and ITCH `trade` prints are hidden
                // executions. Nothing is applied; it is still observed (hidden
                // absorption, sweep grouping), unless the symbol is stale.
                if (!obs || obManager_->isStale(e.symbol)) return;
                if (orphaned(e)) {
                    // Its Execution mutation in this frame was rejected (e.g.
                    // an order the book does not know): the book never took
                    // the fill, so the print is not shown to flow (F2). A
                    // stale symbol is gated above and not counted here.
                    KRN_METRIC_HIT("feed.flow_orphan_exec");
                    return;
                }
                tc = obManager_->tobNow(e.symbol);   // pre == post, + mutationSeq
                notifyAll(*obs, FlowObservation{evt, tc, false});
                ++r.observed;
            }
            else if constexpr (std::is_same_v<T, ObTickSizeEvent>) {
                if (obManager_) obManager_->setTickSize(e.symbol, e.tickSize);
            }
            else if constexpr (std::is_same_v<T, ObResetEvent>) {
                if (obManager_) {
                    if (e.emptyBook) obManager_->onClear(e.symbol, e.epoch, e.tsNs);
                    else             obManager_->onReset(e.symbol, e.epoch);
                    if (obs) {
                        for (const auto& ob : *obs) {
                            try { ob->onBookReset(e); }
                            catch (...) { KRN_METRIC_HIT("feed.flow_observer_error"); }
                        }
                    }
                }
            }
        }, evt);
    }
    return r;
}

} // namespace krn::feed
