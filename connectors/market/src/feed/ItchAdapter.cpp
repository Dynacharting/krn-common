#include "krn/feed/ItchAdapter.hpp"

#include "krn/util/Logger.hpp"
#include "krn/util/Metrics.hpp"

#include <rapidjson/document.h>
#include <rapidjson/writer.h>
#include <rapidjson/stringbuffer.h>

#include <chrono>
#include <cstdlib>
#include <stdexcept>
#include <type_traits>
#include <variant>

namespace krn::feed {

ItchAdapter::ItchAdapter() : ItchAdapter(Options{}) {}

ItchAdapter::ItchAdapter(Options opts)
    : wallClockNs_(std::move(opts.wallClockNs)),
      maxTrackedOrders_(opts.maxTrackedOrders ? opts.maxTrackedOrders
                                              : kMaxTrackedOrders) {
    if (opts.sessionTz != "UTC") {
        try {
            tz_ = std::chrono::locate_zone(opts.sessionTz);
        } catch (const std::exception& ex) {
            throw std::invalid_argument("ItchAdapter: unknown sessionTz '" +
                                        opts.sessionTz + "': " + ex.what());
        }
    }
    if (!wallClockNs_) {
        wallClockNs_ = [] {
            return static_cast<uint64_t>(
                std::chrono::duration_cast<std::chrono::nanoseconds>(
                    std::chrono::system_clock::now().time_since_epoch()).count());
        };
    }
}

// ---------------------------------------------------------------------------
// translate — entry point: parse JSON, route by ITCH message type
// ---------------------------------------------------------------------------
std::vector<FeedEvent> ItchAdapter::translate(const std::string& rawMessage) {
    rapidjson::Document doc;
    doc.Parse(rawMessage.c_str());
    if (doc.HasParseError() || !doc.IsObject()) return {};

    if (!doc.HasMember("type") || !doc["type"].IsString()) return {};

    std::vector<FeedEvent> out;
    const std::string type = doc["type"].GetString();

    // Every message with a valid timestamp advances the session clock, even
    // ones that emit nothing (system_event, stock_directory arrive first).
    msgTsNs_ = epochNsFor(doc);

    if      (type == "trade")               routeTrade(doc, out);
    else if (type == "add_order")           routeAddOrder(doc, out);
    else if (type == "add_order_mpid")      routeAddOrder(doc, out);
    else if (type == "order_executed")      routeOrderExecuted(doc, out);
    else if (type == "order_cancel")        routeOrderCancel(doc, out);
    else if (type == "order_delete")        routeOrderDelete(doc, out);
    else if (type == "order_replace")       routeOrderReplace(doc, out);
    else if (type == "stock_directory")     routeStockDirectory(doc, out);
    else if (type == "system_event")        routeSystemEvent(doc);
    // stock_trading_action — future: halt/resume

    // M7: stamp an optional per-message wire sequence onto every order-book
    // mutation event so the ingress can gap-detect via OrderBookManager::onSeq.
    // The ITCH JSON used today carries no "seq" field, so this is a no-op
    // unless a sequence-bearing feed is connected (conservative).
    if (doc.HasMember("seq") && doc["seq"].IsUint64()) {
        const uint64_t seq = doc["seq"].GetUint64();
        for (auto& evt : out) {
            std::visit([seq](auto& e) {
                using T = std::decay_t<decltype(e)>;
                if constexpr (std::is_same_v<T, ObDeleteEvent>) {
                    // An eviction delete belongs to no wire message (ENC-1657).
                    if (!e.ungated) e.seq = seq;
                } else if constexpr (std::is_same_v<T, ObAddEvent>    ||
                                     std::is_same_v<T, ObUpdateEvent> ||
                                     std::is_same_v<T, ObTradeEvent>) {
                    e.seq = seq;
                }
            }, evt);
        }
    }

    return out;
}

// ---------------------------------------------------------------------------
// Helpers
// ---------------------------------------------------------------------------
bool ItchAdapter::isValidSessionTz(const std::string& name) {
    if (name == "UTC") return true;
    try {
        (void)std::chrono::locate_zone(name);
        return true;
    } catch (const std::exception&) {
        return false;
    }
}

void ItchAdapter::onConnected() {
    haveSessionDate_ = false;
}

int64_t ItchAdapter::midnightEpochNs(int64_t day) const {
    constexpr auto kDayNs = static_cast<int64_t>(kNsPerDay);
    if (!tz_) return day * kDayNs;
    using namespace std::chrono;
    const auto sys = tz_->to_sys(local_days{days{day}}, choose::earliest);
    return duration_cast<nanoseconds>(sys.time_since_epoch()).count();
}

int64_t ItchAdapter::localDayOf(int64_t epochNs) const {
    constexpr auto kDayNs = static_cast<int64_t>(kNsPerDay);
    if (!tz_) return epochNs >= 0 ? epochNs / kDayNs : -((-epochNs + kDayNs - 1) / kDayNs);
    using namespace std::chrono;
    const auto local = tz_->to_local(sys_time<nanoseconds>{nanoseconds{epochNs}});
    return floor<days>(local).time_since_epoch().count();
}

uint64_t ItchAdapter::epochNsFor(const rapidjson::Value& doc) {
    if (!doc.HasMember("timestamp") || !doc["timestamp"].IsUint64()) return 0;
    const uint64_t sinceMidnight = doc["timestamp"].GetUint64();
    if (sinceMidnight >= kNsPerDay) return 0;   // not an ITCH since-midnight value

    constexpr uint64_t kHalfDay = kNsPerDay / 2;
    const auto now = static_cast<int64_t>(wallClockNs_());

    // Re-anchor when there is no session date, or when the carried one puts
    // this event more than half a day from the wall clock: a midnight wrap,
    // an overnight close-to-open gap, a multi-day gap in either direction.
    // While the carried date is within 12 h of now it is already the nearest
    // candidate (the others are 24 h away), so a small backward step
    // (reordering) or feed lag never moves it.
    bool reanchor = !haveSessionDate_;
    if (!reanchor) {
        const auto carried = static_cast<int64_t>(sessionMidnightNs_ + sinceMidnight);
        const uint64_t dist = carried > now ? uint64_t(carried - now) : uint64_t(now - carried);
        reanchor = dist > kHalfDay;
    }
    if (reanchor) {
        // Among the session-zone dates around the wall clock's, the one that
        // puts this event nearest to now.
        const int64_t today = localDayOf(now);
        bool     found = false;
        int64_t  bestMidnight = 0;
        uint64_t bestDist = 0;
        for (int64_t d = today - 1; d <= today + 1; ++d) {
            const int64_t m = midnightEpochNs(d);
            if (m < 0) continue;
            const int64_t t = m + static_cast<int64_t>(sinceMidnight);
            const uint64_t dist = t > now ? uint64_t(t - now) : uint64_t(now - t);
            if (!found || dist < bestDist) {
                found = true; bestDist = dist; bestMidnight = m;
            }
        }
        if (!found) return 0;   // wall clock before the epoch
        if (haveSessionDate_ && static_cast<uint64_t>(bestMidnight) != sessionMidnightNs_) {
            KRN_METRIC_HIT("feed_ws.itch_session_reanchor");
        }
        sessionMidnightNs_ = static_cast<uint64_t>(bestMidnight);
        haveSessionDate_   = true;
    }
    return sessionMidnightNs_ + sinceMidnight;
}

std::optional<uint64_t> ItchAdapter::parseMatchNumber(const rapidjson::Value& doc) {
    if (doc.HasMember("matchNumber") && doc["matchNumber"].IsUint64())
        return doc["matchNumber"].GetUint64();
    return std::nullopt;
}

double ItchAdapter::parsePrice(const rapidjson::Value& v) {
    if (v.IsString()) return std::strtod(v.GetString(), nullptr);
    if (v.IsNumber()) return v.GetDouble();
    return 0.0;
}

TickEvent ItchAdapter::makeTradeTickEvent(const std::string& symbol,
                                           double price, uint64_t size) {
    auto payload = std::make_shared<rapidjson::Document>();
    payload->SetObject();
    auto& a = payload->GetAllocator();
    payload->AddMember("symbol",
        rapidjson::Value(symbol.c_str(), a), a);
    payload->AddMember("lastPrice", price, a);
    payload->AddMember("volume", static_cast<double>(size), a);

    TickEvent te;
    te.symbol  = symbol;
    te.payload = std::move(payload);
    return te;
}

// ---------------------------------------------------------------------------
// Order tracking (M4 cap, ENC-1657 eviction)
// ---------------------------------------------------------------------------
void ItchAdapter::track(uint64_t ref, OrderState st, std::vector<FeedEvent>& out) {
    if (auto it = orders_.find(ref); it != orders_.end()) {
        // A re-used ref (duplicate add, or a replace onto a tracked ref):
        // overwrite its state and make it the youngest. No growth, no evict.
        age_.splice(age_.end(), age_, it->second.age);
        st.age = it->second.age;
        it->second = std::move(st);
        return;
    }

    // M4: orders_ is erased on delete/full-fill/full-cancel/replace, but a
    // feed of orders never subsequently removed would grow it without limit.
    // At the cap, evict the oldest tracked order AND remove it from the book
    // (ENC-1657): dropping only the tracking left it resting forever, since
    // every later message for its ref resolves to nothing. The delete goes
    // ahead of the caller's add, so the book never exceeds the cap either.
    while (!orders_.empty() && orders_.size() >= maxTrackedOrders_) {
        auto victim = orders_.find(age_.front());
        out.push_back(ObDeleteEvent{victim->second.symbol, victim->first,
                                    std::nullopt, MutationCause::Unknown, msgTsNs_,
                                    /*ungated=*/true});
        KRN_METRIC_HIT("feed_ws.itch_order_evicted");
        untrack(victim);
    }

    st.age = age_.insert(age_.end(), ref);
    orders_.emplace(ref, std::move(st));
}

void ItchAdapter::untrack(std::unordered_map<uint64_t, OrderState>::iterator it) {
    age_.erase(it->second.age);
    orders_.erase(it);
}

// ---------------------------------------------------------------------------
// stock_directory → tick-size + register symbol mapping
// ---------------------------------------------------------------------------
void ItchAdapter::routeStockDirectory(const rapidjson::Value& doc,
                                       std::vector<FeedEvent>& out) {
    if (!doc.HasMember("stockLocate") || !doc["stockLocate"].IsInt() ||
        !doc.HasMember("stock") || !doc["stock"].IsString()) return;

    int locate = doc["stockLocate"].GetInt();
    std::string stock = doc["stock"].GetString();

    // Trim trailing spaces (ITCH pads to 8 chars)
    while (!stock.empty() && stock.back() == ' ') stock.pop_back();

    locateToSymbol_[locate] = stock;

    // NASDAQ uses $0.01 tick size for all equities
    out.push_back(ObTickSizeEvent{stock, kItchTickSize});
    tickSized_.insert(stock);

    KRN_METRIC_HIT("feed_ws.stock_directory");

    krn::util::logger().log(krn::util::LogLevel::Info,
        "ItchAdapter.stockDirectory",
        {{"locate", std::to_string(locate)}, {"stock", stock}});
}

// ---------------------------------------------------------------------------
// add_order / add_order_mpid → OB add + track order state
// ---------------------------------------------------------------------------
void ItchAdapter::routeAddOrder(const rapidjson::Value& doc,
                                 std::vector<FeedEvent>& out) {
    if (!doc.HasMember("orderRef") || !doc["orderRef"].IsUint64() ||
        !doc.HasMember("side") || !doc["side"].IsString() ||
        !doc.HasMember("shares") || !doc["shares"].IsUint64() ||
        !doc.HasMember("price")) return;

    // Resolve symbol: prefer "stock" field, fall back to stockLocate mapping
    std::string stock;
    if (doc.HasMember("stock") && doc["stock"].IsString()) {
        stock = doc["stock"].GetString();
        while (!stock.empty() && stock.back() == ' ') stock.pop_back();
    } else if (doc.HasMember("stockLocate") && doc["stockLocate"].IsInt()) {
        auto it = locateToSymbol_.find(doc["stockLocate"].GetInt());
        if (it == locateToSymbol_.end()) return;
        stock = it->second;
    } else {
        return;
    }

    uint64_t orderRef = doc["orderRef"].GetUint64();
    uint64_t shares   = doc["shares"].GetUint64();
    double   price    = parsePrice(doc["price"]);

    const char* sideStr = doc["side"].GetString();
    Side side = (sideStr[0] == 'B') ? Side::Bid : Side::Ask;

    // ENC-1817: the book quantizes this add with the symbol's tick size, so
    // that size must be in force before the add, not only once its
    // stock_directory arrives. The hosted feed can deliver a symbol's live
    // adds before its directory, and an order stored at the 1e-4 default and
    // read back at 0.01 is 100x its price.
    if (tickSized_.insert(stock).second)
        out.push_back(ObTickSizeEvent{stock, kItchTickSize});

    // Track order state for executed/cancel messages (may evict the oldest
    // tracked order into `out` first — M4 / ENC-1657, see track()).
    track(orderRef, {stock, shares, side, price, {}}, out);

    out.push_back(ObAddEvent{stock, orderRef, side, price, shares, 0,
                             std::nullopt, msgTsNs_, std::nullopt});

    KRN_METRIC_HIT("feed_ws.add_order");
}

// ---------------------------------------------------------------------------
// order_executed → reduce size or delete, emit trade tick
// ---------------------------------------------------------------------------
void ItchAdapter::routeOrderExecuted(const rapidjson::Value& doc,
                                      std::vector<FeedEvent>& out) {
    if (!doc.HasMember("orderRef") || !doc["orderRef"].IsUint64() ||
        !doc.HasMember("shares") || !doc["shares"].IsUint64()) return;

    uint64_t orderRef   = doc["orderRef"].GetUint64();
    uint64_t execShares = doc["shares"].GetUint64();

    auto it = orders_.find(orderRef);
    if (it == orders_.end()) return;

    auto& os = it->second;
    const std::string& symbol = os.symbol;

    // The resting order's side is passive; the aggressor is the opposite.
    Aggressor aggr = (os.side == Side::Bid) ? Aggressor::Sell : Aggressor::Buy;

    // C1: the explicit delete/update below already mutates the book to reflect
    // the fill. The trade event is emitted print-only (bookNeutral) so it does
    // NOT consume the book a second time — the TA/print signal is the separate
    // makeTradeTickEvent tick.
    const ObTradeEvent trade{symbol, os.price, execShares, aggr, msgTsNs_,
                             /*bookNeutral=*/true, /*seq=*/std::nullopt,
                             /*restingOrderId=*/orderRef,
                             /*matchNumber=*/parseMatchNumber(doc)};

    if (execShares >= os.remainingShares) {
        // Fully filled — delete the order and erase tracking state
        out.push_back(ObDeleteEvent{symbol, orderRef, std::nullopt,
                                    MutationCause::Execution, msgTsNs_});
        out.push_back(trade);
        out.push_back(makeTradeTickEvent(symbol, os.price, execShares));
        untrack(it);
    } else {
        // Partial fill — reduce size, keep tracking
        os.remainingShares -= execShares;
        out.push_back(ObUpdateEvent{symbol, orderRef, std::nullopt, os.remainingShares,
                                    std::nullopt, MutationCause::Execution, msgTsNs_});
        out.push_back(trade);
        out.push_back(makeTradeTickEvent(symbol, os.price, execShares));
    }

    KRN_METRIC_HIT("feed_ws.order_executed");
}

// ---------------------------------------------------------------------------
// order_cancel → partial cancel (reduce remaining shares)
// ---------------------------------------------------------------------------
void ItchAdapter::routeOrderCancel(const rapidjson::Value& doc,
                                    std::vector<FeedEvent>& out) {
    if (!doc.HasMember("orderRef") || !doc["orderRef"].IsUint64() ||
        !doc.HasMember("shares") || !doc["shares"].IsUint64()) return;

    uint64_t orderRef    = doc["orderRef"].GetUint64();
    uint64_t cancelShares = doc["shares"].GetUint64();

    auto it = orders_.find(orderRef);
    if (it == orders_.end()) return;

    auto& os = it->second;

    if (cancelShares >= os.remainingShares) {
        out.push_back(ObDeleteEvent{os.symbol, orderRef, std::nullopt,
                                    MutationCause::Cancel, msgTsNs_});
        untrack(it);
    } else {
        os.remainingShares -= cancelShares;
        out.push_back(ObUpdateEvent{os.symbol, orderRef,
                                     std::nullopt, os.remainingShares,
                                     std::nullopt, MutationCause::Cancel, msgTsNs_});
    }

    KRN_METRIC_HIT("feed_ws.order_cancel");
}

// ---------------------------------------------------------------------------
// order_delete → full removal
// ---------------------------------------------------------------------------
void ItchAdapter::routeOrderDelete(const rapidjson::Value& doc,
                                    std::vector<FeedEvent>& out) {
    if (!doc.HasMember("orderRef") || !doc["orderRef"].IsUint64()) return;

    uint64_t orderRef = doc["orderRef"].GetUint64();

    auto it = orders_.find(orderRef);
    if (it == orders_.end()) return;

    out.push_back(ObDeleteEvent{it->second.symbol, orderRef, std::nullopt,
                                MutationCause::Cancel, msgTsNs_});
    untrack(it);

    KRN_METRIC_HIT("feed_ws.order_delete");
}

// ---------------------------------------------------------------------------
// order_replace → delete old + add new
// ---------------------------------------------------------------------------
void ItchAdapter::routeOrderReplace(const rapidjson::Value& doc,
                                     std::vector<FeedEvent>& out) {
    if (!doc.HasMember("origOrderRef") || !doc["origOrderRef"].IsUint64() ||
        !doc.HasMember("orderRef") || !doc["orderRef"].IsUint64() ||
        !doc.HasMember("shares") || !doc["shares"].IsUint64() ||
        !doc.HasMember("price")) return;

    uint64_t origRef = doc["origOrderRef"].GetUint64();
    uint64_t newRef  = doc["orderRef"].GetUint64();
    uint64_t shares  = doc["shares"].GetUint64();
    double   price   = parsePrice(doc["price"]);

    auto it = orders_.find(origRef);
    if (it == orders_.end()) return;

    std::string symbol = it->second.symbol;
    Side side = it->second.side;

    // Delete old
    out.push_back(ObDeleteEvent{symbol, origRef, std::nullopt,
                                MutationCause::Replace, msgTsNs_});
    untrack(it);

    // Add new — carries the id it replaces so the order keeps its identity.
    // Through track() like an add, so the cap holds on this path too.
    track(newRef, {symbol, shares, side, price, {}}, out);
    out.push_back(ObAddEvent{symbol, newRef, side, price, shares, 0,
                             std::nullopt, msgTsNs_, origRef});

    KRN_METRIC_HIT("feed_ws.order_replace");
}

// ---------------------------------------------------------------------------
// trade → OB trade + dispatcher tick
// ---------------------------------------------------------------------------
void ItchAdapter::routeTrade(const rapidjson::Value& doc,
                              std::vector<FeedEvent>& out) {
    if (!doc.HasMember("price") ||
        !doc.HasMember("shares") || !doc["shares"].IsUint64()) return;

    // Resolve symbol: prefer "stock" field, fall back to stockLocate mapping
    std::string stock;
    if (doc.HasMember("stock") && doc["stock"].IsString()) {
        stock = doc["stock"].GetString();
        while (!stock.empty() && stock.back() == ' ') stock.pop_back();
    } else if (doc.HasMember("stockLocate") && doc["stockLocate"].IsInt()) {
        auto it = locateToSymbol_.find(doc["stockLocate"].GetInt());
        if (it == locateToSymbol_.end()) return;
        stock = it->second;
    } else {
        return;
    }

    double   price  = parsePrice(doc["price"]);
    uint64_t shares = doc["shares"].GetUint64();

    // ENC-1665: P carries no direction, so its `side` is deliberately not
    // read. TotalView-ITCH 5.0, Trade Message (Non-Cross): the Buy/Sell
    // Indicator is "the type of non-display order on the book being matched"
    // (the RESTING side, never the aggressor), and "Effective 07/14/2014,
    // this field will always be 'B' regardless of the resting side" (Data
    // Technical News #2014-17). Reading it either way would tag every real
    // hidden print with one fixed direction. Consumers decide a hidden
    // print's side by price (AbsorptionOperator::hiddenPrintSide).
    // feed-simulator emits no P since ENC-1650.
    const Aggressor aggr = Aggressor::Unknown;

    // M1: a top-level ITCH `trade` print is a non-displayable/hidden execution.
    // It must NOT consume displayed resting liquidity, so emit it print-only
    // (bookNeutral). The TA/print signal is the separate trade tick below.
    // No restingOrderId: a P print has no displayed resting order.
    out.push_back(ObTradeEvent{stock, price, shares, aggr, msgTsNs_,
                               /*bookNeutral=*/true, /*seq=*/std::nullopt,
                               /*restingOrderId=*/std::nullopt,
                               /*matchNumber=*/parseMatchNumber(doc)});

    // Emit tick to dispatcher for TA computation
    out.push_back(makeTradeTickEvent(stock, price, shares));

    KRN_METRIC_HIT("feed_ws.trade");
}

// ---------------------------------------------------------------------------
// system_event — log only
// ---------------------------------------------------------------------------
void ItchAdapter::routeSystemEvent(const rapidjson::Value& doc) {
    std::string code = "?";
    if (doc.HasMember("eventCode") && doc["eventCode"].IsString())
        code = doc["eventCode"].GetString();

    krn::util::logger().log(krn::util::LogLevel::Info,
        "ItchAdapter.systemEvent",
        {{"eventCode", code}});
}

} // namespace krn::feed
