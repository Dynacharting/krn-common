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
    : maxTrackedOrders_(opts.maxTrackedOrders ? opts.maxTrackedOrders
                                              : kMaxTrackedOrders) {
    if (opts.sessionTz != "UTC") {
        try {
            tz_ = std::chrono::locate_zone(opts.sessionTz);
        } catch (const std::exception& ex) {
            throw std::invalid_argument("ItchAdapter: unknown sessionTz '" +
                                        opts.sessionTz + "': " + ex.what());
        }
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

    // ENC-1827: a dated system_event (re-)anchors the session first, so the
    // session-start message is itself dated by its own date.
    if (type == "system_event") routeSystemEvent(doc);

    // The message's epoch time: session midnight + its since-midnight
    // `timestamp`, from the data alone. No date yet, or no `timestamp`, is 0 =
    // unknown; it is never taken from a clock (chart fill SPEC D-f).
    // A `timestamp` that cannot be a time of day (a 25 h day at most, for a
    // DST fall-back in a non-UTC zone) is unknown too, never a made-up date.
    msgTsNs_ = 0;
    if (sessionMidnightNs_ && doc.HasMember("timestamp") && doc["timestamp"].IsUint64()) {
        const uint64_t sinceMidnight = doc["timestamp"].GetUint64();
        if (sinceMidnight < kMaxSinceMidnightNs)
            msgTsNs_ = *sessionMidnightNs_ + sinceMidnight;
        else
            KRN_METRIC_HIT("feed_ws.itch_bad_timestamp");
    }

    if      (type == "trade")               routeTrade(doc, out);
    else if (type == "add_order")           routeAddOrder(doc, out);
    else if (type == "add_order_mpid")      routeAddOrder(doc, out);
    else if (type == "order_executed")      routeOrderExecuted(doc, out);
    else if (type == "order_cancel")        routeOrderCancel(doc, out);
    else if (type == "order_delete")        routeOrderDelete(doc, out);
    else if (type == "order_replace")       routeOrderReplace(doc, out);
    else if (type == "stock_directory")     routeStockDirectory(doc, out);
    // system_event: handled above, before the message's time is computed.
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
    sessionMidnightNs_.reset();
    msgTsNs_ = 0;
}

std::optional<uint64_t> ItchAdapter::midnightNs(const std::string& date,
                                                const std::chrono::time_zone* tz) {
    using namespace std::chrono;
    // Strictly "YYYY-MM-DD".
    if (date.size() != 10 || date[4] != '-' || date[7] != '-') return std::nullopt;
    for (std::size_t i : {0u, 1u, 2u, 3u, 5u, 6u, 8u, 9u})
        if (date[i] < '0' || date[i] > '9') return std::nullopt;
    const int      y = std::stoi(date.substr(0, 4));
    const unsigned m = static_cast<unsigned>(std::stoi(date.substr(5, 2)));
    const unsigned d = static_cast<unsigned>(std::stoi(date.substr(8, 2)));
    // Epoch ns in int64 spans 1970 to April 2262; outside it the conversion
    // below would overflow into a plausible wrong date.
    if (y < 1970 || y > 2261) return std::nullopt;
    const year_month_day ymd{year{y}, month{m}, day{d}};
    if (!ymd.ok()) return std::nullopt;

    sys_time<nanoseconds> midnight;
    if (tz) {
        // A midnight skipped by a DST change maps to the transition instant.
        midnight = tz->to_sys(local_time<nanoseconds>{local_days{ymd}},
                              choose::earliest);
    } else {
        midnight = sys_time<nanoseconds>{sys_days{ymd}};
    }
    const auto ns = midnight.time_since_epoch().count();
    if (ns < 0) return std::nullopt;   // before 1970: not representable
    return static_cast<uint64_t>(ns);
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
                                           double price, uint64_t size) const {
    auto payload = std::make_shared<rapidjson::Document>();
    payload->SetObject();
    auto& a = payload->GetAllocator();
    payload->AddMember("symbol",
        rapidjson::Value(symbol.c_str(), a), a);
    payload->AddMember("lastPrice", price, a);
    payload->AddMember("volume", static_cast<double>(size), a);

    TickEvent te;
    te.symbol      = symbol;
    te.payload     = std::move(payload);
    te.timestampNs = msgTsNs_;   // 0 = no session date yet (ENC-1827)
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
// system_event — log; a dated one (ENC-1826) anchors the session date
// ---------------------------------------------------------------------------
void ItchAdapter::routeSystemEvent(const rapidjson::Value& doc) {
    std::string code = "?";
    if (doc.HasMember("eventCode") && doc["eventCode"].IsString())
        code = doc["eventCode"].GetString();

    krn::util::logger().log(krn::util::LogLevel::Info,
        "ItchAdapter.systemEvent",
        {{"eventCode", code}});

    // Only a system_event carrying `date` dates the session; others (e.g. the
    // burst "Q") leave the anchor as it is.
    if (!doc.HasMember("date")) return;

    // A dated message that cannot be read leaves the session undated rather
    // than keeping the previous day's anchor: that would be a guess.
    auto undate = [&](const std::string& why) {
        sessionMidnightNs_.reset();
        KRN_METRIC_HIT("feed_ws.itch_bad_session_date");
        krn::util::logger().log(krn::util::LogLevel::Warn,
            "ItchAdapter.sessionDate", {{"error", why}});
    };
    if (!doc["date"].IsString()) return undate("date is not a string");
    const std::string date = doc["date"].GetString();

    const std::chrono::time_zone* zone = tz_;   // absent tz = Options::sessionTz
    std::string zoneName = tz_ ? std::string(tz_->name()) : "UTC";
    if (doc.HasMember("tz")) {
        if (!doc["tz"].IsString()) return undate("tz is not a string");
        zoneName = doc["tz"].GetString();
        if (zoneName == "UTC") {
            zone = nullptr;
        } else {
            try {
                zone = std::chrono::locate_zone(zoneName);
            } catch (const std::exception&) {
                return undate("unknown tz '" + zoneName + "'");
            }
        }
    }

    const auto midnight = midnightNs(date, zone);
    if (!midnight) return undate("malformed date '" + date + "'");
    sessionMidnightNs_ = static_cast<uint64_t>(std::chrono::floor<std::chrono::days>(std::chrono::system_clock::now()).time_since_epoch() / std::chrono::nanoseconds(1));

    KRN_METRIC_HIT("feed_ws.itch_session_date");
    krn::util::logger().log(krn::util::LogLevel::Info,
        "ItchAdapter.sessionDate",
        {{"date", date}, {"tz", zoneName},
         {"midnightNs", std::to_string(*midnight)}});
}

} // namespace krn::feed
