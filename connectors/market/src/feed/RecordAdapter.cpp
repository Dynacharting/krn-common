#include "krn/feed/RecordAdapter.hpp"

#include "krn/book/OrderBookManager.hpp"
#include "krn/util/Metrics.hpp"

#include <rapidjson/document.h>

#include <algorithm>
#include <memory>
#include <optional>
#include <stdexcept>
#include <utility>

namespace krn::feed {

namespace {

// The live trade tick, field for field: ItchAdapter::makeTradeTickEvent
// (`symbol`, `lastPrice`, `volume`), plus the event time the record has and
// the live ITCH path has only once the feed has sent its session date
// (ENC-1827).
TickEvent tradeTick(const std::string& symbol, double price, std::uint64_t size,
                    std::uint64_t tsNs) {
    auto payload = std::make_shared<rapidjson::Document>();
    payload->SetObject();
    auto& a = payload->GetAllocator();
    payload->AddMember("symbol", rapidjson::Value(symbol.c_str(), a), a);
    payload->AddMember("lastPrice", price, a);
    payload->AddMember("volume", static_cast<double>(size), a);

    TickEvent te;
    te.symbol      = symbol;
    te.payload     = std::move(payload);
    te.timestampNs = tsNs;
    return te;
}

std::uint64_t tsOf(std::int64_t tsEventNs) {
    return tsEventNs > 0 ? static_cast<std::uint64_t>(tsEventNs) : 0;   // 0 = unknown
}

// One execution: a T, an F, or a T+F pair of one message.
struct Execution {
    std::int64_t                 price;
    std::uint64_t                size;
    Aggressor                    aggressor;
    std::optional<std::uint64_t> restingOrderId;
    bool                         hasT;
};

} // namespace

RecordAdapter::RecordAdapter(IngressApplier& applier, const krn::data::SymbolTable& symbols)
    : applier_(applier), symbols_(symbols) {}

void RecordAdapter::claim(Kind k) {
    if (kind_ == Kind::None) {
        kind_ = k;
        // ENC-1757: a book rebuilt from book_events is exact only from a Clear
        // on. Until its symbol's first Clear, its book reads as no data.
        if (k == Kind::Mbo) {
            if (OrderBookManager* books = applier_.orderBooks())
                books->setRequireClearAnchor(true);
        }
        return;
    }
    if (kind_ != k) {
        throw std::logic_error(
            "RecordAdapter: book_events and trades rows in one replay; the same "
            "execution is in both tables (chart fill SPEC D-i, data-layer C13)");
    }
}

bool RecordAdapter::resolve(std::uint32_t symbolId, std::string& out) {
    if (symbolId == krn::data::kInvalidSymbolId || !symbols_.contains(symbolId)) {
        ++stats_.unknownSymbol;
        KRN_METRIC_HIT("feed.record_unknown_symbol");
        return false;
    }
    out = symbols_.name(symbolId);
    return true;
}

void RecordAdapter::onMbo(const MboRecord& r) {
    claim(Kind::Mbo);
    ++stats_.mboRecords;
    if (!pending_.empty()) {
        const MboRecord& head = pending_.front();
        if (head.symbolId != r.symbolId || head.tsEventNs != r.tsEventNs ||
            head.providerSeq != r.providerSeq) {
            flush();
        }
    }
    if (pending_.empty()) {
        if (!resolve(r.symbolId, pendingSymbol_)) return;
    }
    pending_.push_back(r);
}

void RecordAdapter::onTrade(const TradeRecord& r) {
    claim(Kind::Trades);
    ++stats_.tradeRecords;
    std::string symbol;
    if (!resolve(r.symbolId, symbol)) return;
    auto frame = translateTrade(r, symbol, &stats_);
    if (frame.empty()) return;
    applier_.apply(frame);
    ++stats_.frames;
}

void RecordAdapter::flush() {
    if (pending_.empty()) return;
    auto frame = translateMessage(pending_, pendingSymbol_, &stats_);
    pending_.clear();
    if (frame.empty()) return;
    applier_.apply(frame);
    ++stats_.frames;
}

std::vector<FeedEvent> RecordAdapter::translateTrade(const TradeRecord& r,
                                                     const std::string& symbol,
                                                     Stats* stats) {
    std::vector<FeedEvent> out;
    if (r.price == kRecordNoPrice) {
        if (stats) ++stats->refusedNoPrice;
        return out;
    }
    const double px = toDouble(r.price);
    const std::uint64_t ts = tsOf(r.tsEventNs);
    // A `trades` row is a print only: it never touches the book (the trades
    // table is the second view of executions the book learns from MBO).
    out.push_back(ObTradeEvent{symbol, px, r.size, r.aggressor, ts,
                               /*bookNeutral=*/true, /*seq=*/std::nullopt,
                               /*restingOrderId=*/std::nullopt,
                               /*matchNumber=*/std::nullopt});
    out.push_back(tradeTick(symbol, px, r.size, ts));
    if (stats) ++stats->trades;
    return out;
}

std::vector<FeedEvent> RecordAdapter::translateMessage(const std::vector<MboRecord>& rows,
                                                       const std::string& symbol,
                                                       Stats* stats) {
    std::vector<FeedEvent> out;
    if (rows.empty()) return out;
    const std::uint64_t ts = tsOf(rows.front().tsEventNs);

    // ---- Executions: pair each F with an unpaired T at its price and size.
    std::vector<Execution> execs;
    for (const auto& r : rows) {
        if (r.action != RecordBookAction::Trade || r.orderId != 0) continue;   // T rows
        execs.push_back(Execution{r.price, r.size, r.aggressor, std::nullopt, true});
    }
    for (const auto& r : rows) {
        if (r.action != RecordBookAction::Trade || r.orderId == 0) continue;   // F rows
        Execution* mate = nullptr;
        for (auto& x : execs) {
            if (x.hasT && !x.restingOrderId && x.price == r.price && x.size == r.size) {
                mate = &x;
                break;
            }
        }
        if (mate) {
            mate->restingOrderId = r.orderId;
            if (mate->aggressor == Aggressor::Unknown) mate->aggressor = r.aggressor;
            if (stats) ++stats->pairedFills;
        } else {
            execs.push_back(Execution{r.price, r.size, r.aggressor, r.orderId, false});
        }
    }
    // ENC-2022: a message with no T at all is a cross's book-only fills (each
    // displayed order filled in an opening/closing cross is its own F +
    // Delete; the cross print is a separate message, a lone T). Its F rows
    // still mark their removal as an execution, but they are not prints: the
    // cross print already carries those shares.
    const bool messageHasT = std::any_of(execs.begin(), execs.end(),
                                         [](const Execution& x) { return x.hasT; });
    auto executed = [&](std::uint64_t orderId) {
        if (orderId == 0) return false;
        for (const auto& x : execs) {
            if (x.restingOrderId && *x.restingOrderId == orderId) return true;
        }
        return false;
    };

    // ---- Book mutations, in a fixed order. The store's sort key (ts_event,
    // provider_seq) does not order the rows of one message, so record order
    // is not the venue's: a replace's Delete and Add can come back either way
    // round. Clear, then TickSize, then Delete, then Update, then Add (the
    // live ItchAdapter's delete-before-add); ties keep record order.
    auto rank = [](RecordBookAction a) {
        switch (a) {
            case RecordBookAction::Clear:    return 0;
            case RecordBookAction::TickSize: return 1;
            case RecordBookAction::Delete:   return 2;
            case RecordBookAction::Update:   return 3;
            case RecordBookAction::Add:      return 4;
            case RecordBookAction::Trade:    return 5;
        }
        return 5;
    };
    std::vector<const MboRecord*> ordered;
    ordered.reserve(rows.size());
    for (const auto& r : rows) ordered.push_back(&r);
    std::stable_sort(ordered.begin(), ordered.end(),
                     [&](const MboRecord* a, const MboRecord* b) {
                         return rank(a->action) < rank(b->action);
                     });
    for (const MboRecord* rp : ordered) {
        const MboRecord& r = *rp;
        switch (r.action) {
            case RecordBookAction::Add: {
                if (r.side == RecordSide::None) {
                    if (stats) ++stats->refusedNoSide;
                    KRN_METRIC_HIT("feed.record_refused_no_side");
                    break;
                }
                if (r.price == kRecordNoPrice) {
                    if (stats) ++stats->refusedNoPrice;
                    break;
                }
                const Side side = r.side == RecordSide::Bid ? Side::Bid : Side::Ask;
                out.push_back(ObAddEvent{symbol, r.orderId, side, toDouble(r.price), r.size,
                                         r.priority, std::nullopt, ts, std::nullopt});
                break;
            }
            case RecordBookAction::Update: {
                std::optional<double> px;
                if (r.price != kRecordNoPrice) px = toDouble(r.price);
                out.push_back(ObUpdateEvent{symbol, r.orderId, px, r.size, std::nullopt,
                                            executed(r.orderId) ? MutationCause::Execution
                                                                : MutationCause::Unknown,
                                            ts});
                break;
            }
            case RecordBookAction::Delete:
                out.push_back(ObDeleteEvent{symbol, r.orderId, std::nullopt,
                                            executed(r.orderId) ? MutationCause::Execution
                                                                : MutationCause::Unknown,
                                            ts});
                break;
            case RecordBookAction::TickSize:
                if (r.price == kRecordNoPrice) {
                    if (stats) ++stats->refusedNoPrice;
                    break;
                }
                out.push_back(ObTickSizeEvent{symbol, toDouble(r.price)});
                break;
            case RecordBookAction::Clear:
                // ENC-1757: an empty-book reset; the book empties and keeps
                // applying (see the header).
                out.push_back(ObResetEvent{symbol, r.epoch, /*emptyBook=*/true, ts});
                break;
            case RecordBookAction::Trade:
                break;   // below, after the mutations
        }
    }

    // ---- One book-neutral print and one trade tick per execution.
    for (const auto& x : execs) {
        if (!x.hasT && !messageHasT) {
            if (stats) ++stats->bookOnlyFills;
            continue;
        }
        if (x.price == kRecordNoPrice) {
            if (stats) ++stats->refusedNoPrice;
            continue;
        }
        const double px = toDouble(x.price);
        out.push_back(ObTradeEvent{symbol, px, x.size, x.aggressor, ts,
                                   /*bookNeutral=*/true, /*seq=*/std::nullopt,
                                   x.restingOrderId, /*matchNumber=*/std::nullopt});
        out.push_back(tradeTick(symbol, px, x.size, ts));
        if (stats) ++stats->trades;
    }
    return out;
}

} // namespace krn::feed
