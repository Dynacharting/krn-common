#pragma once

#include "krn/feed/IFeedAdapter.hpp"
#include "krn/book/OrderBook.hpp"   // Side

#include <chrono>
#include <cstddef>
#include <cstdint>
#include <functional>
#include <list>
#include <optional>
#include <string>
#include <unordered_map>
#include <unordered_set>

namespace krn::feed {

/// Feed adapter for the NASDAQ ITCH JSON protocol.
///
/// Translates ITCH message types (stock_directory, add_order, order_executed,
/// order_cancel, order_delete, order_replace, trade, system_event) into
/// canonical FeedEvents.
///
/// Maintains internal state for:
///   - stockLocate → ticker mapping (ITCH pads to 8 chars)
///   - Live order tracking (needed to resolve partial fills / cancels)
///
/// Time. ITCH's `timestamp` is ns since midnight in the *session time zone*
/// (`Options::sessionTz`), and the feed carries no date. The epoch time of an
/// event therefore needs a session date from the data, which no message
/// supplies yet (ENC-1826 adds one on the wire; ENC-1827 reads it). Until then
/// every emitted `tsNs` / `timestampNs` is 0 = unknown: the adapter never
/// reads a clock to guess the date (chart fill SPEC D-f, ENC-1817).
class ItchAdapter : public IFeedAdapter {
public:
    struct Options {
        /// The zone whose midnight ITCH's `timestamp` counts from: "UTC"
        /// (default; feed-simulator) or an IANA name resolved through the
        /// C++20 tzdb, e.g. "America/New_York" for real NASDAQ (DST-correct).
        /// An unknown name throws std::invalid_argument from the constructor;
        /// check it first with isValidSessionTz(). Config key: itch.sessionTz.
        std::string sessionTz = "UTC";
        /// Hard cap on tracked orders (M4). Defaults to kMaxTrackedOrders.
        std::size_t maxTrackedOrders = 0;
    };

    ItchAdapter();
    explicit ItchAdapter(Options opts);

    std::vector<FeedEvent> translate(const std::string& rawMessage) override;

    /// True for "UTC" and for any name the tzdb resolves.
    static bool isValidSessionTz(const std::string& name);

    static constexpr uint64_t kNsPerDay = 86'400ULL * 1'000'000'000ULL;

    /// The tick size ITCH symbols are booked at (NASDAQ equities: $0.01).
    static constexpr double kItchTickSize = 0.01;

private:
    // ---- ITCH message handlers (each appends to `out`) ----
    void routeStockDirectory(const rapidjson::Value& doc, std::vector<FeedEvent>& out);
    void routeAddOrder      (const rapidjson::Value& doc, std::vector<FeedEvent>& out);
    void routeOrderExecuted (const rapidjson::Value& doc, std::vector<FeedEvent>& out);
    void routeOrderCancel   (const rapidjson::Value& doc, std::vector<FeedEvent>& out);
    void routeOrderDelete   (const rapidjson::Value& doc, std::vector<FeedEvent>& out);
    void routeOrderReplace  (const rapidjson::Value& doc, std::vector<FeedEvent>& out);
    void routeTrade         (const rapidjson::Value& doc, std::vector<FeedEvent>& out);
    void routeSystemEvent   (const rapidjson::Value& doc);

    // ---- Helpers ----
    static double parsePrice(const rapidjson::Value& v);

    /// The message's `matchNumber`, when present as an unsigned integer.
    static std::optional<uint64_t> parseMatchNumber(const rapidjson::Value& doc);

    /// Build a TickEvent with lastPrice + volume fields for TA computation.
    static TickEvent makeTradeTickEvent(const std::string& symbol,
                                        double price, uint64_t size);

    // ---- ITCH protocol state ----

    /// stockLocate → ticker
    std::unordered_map<int, std::string> locateToSymbol_;

    /// Live order tracking for partial fill / cancel resolution.
    struct OrderState {
        std::string symbol;
        uint64_t    remainingShares;
        Side        side;
        double      price;
        std::list<uint64_t>::iterator age;   // this order's node in age_
    };

    /// Hard cap on tracked orders (M4 / ENC-797). Bounds memory against a feed
    /// that adds orders without ever deleting them. ~1M entries keeps the map
    /// well under ~100 MB while comfortably covering any sane live session.
    ///
    /// ENC-1657: when a new order would exceed the cap, the OLDEST tracked
    /// order (first added, FIFO by age_) is evicted AND an ObDeleteEvent
    /// (cause Unknown) for it is emitted ahead of the new order's ObAdd, so
    /// the book never keeps a resting order the adapter can no longer resolve.
    /// Cause Unknown, not Cancel/Execution: the venue did not remove it, and
    /// every flow operator already treats Unknown as "neither" (counted in
    /// flow.meta.unknown_cause). Metric: feed_ws.itch_order_evicted.
    static constexpr std::size_t kMaxTrackedOrders = 1'000'000;
    /// Symbols whose tick size has been emitted (ENC-1817): the first add of
    /// a symbol seen before its stock_directory emits it first.
    std::unordered_set<std::string> tickSized_;

    std::unordered_map<uint64_t, OrderState> orders_;
    std::list<uint64_t> age_;   // tracked refs, oldest first

    /// Start (or restart) tracking `ref`, evicting the oldest order into
    /// `out` first when that would exceed the cap. The only insert path.
    void track(uint64_t ref, OrderState st, std::vector<FeedEvent>& out);
    /// Stop tracking `it`. The only erase path.
    void untrack(std::unordered_map<uint64_t, OrderState>::iterator it);

    // ---- Session time (ITCH timestamp → epoch ns) ----
    const std::chrono::time_zone* tz_ = nullptr;   // nullptr = UTC
    std::size_t  maxTrackedOrders_;
    // Epoch ns of the message being translated: always 0 = unknown until a
    // data-borne session date exists (ENC-1827).
    uint64_t     msgTsNs_ = 0;
};

} // namespace krn::feed
