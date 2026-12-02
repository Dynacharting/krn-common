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
/// Time. ITCH's `timestamp` is ns since midnight of the session date. The
/// date comes from the data only (ENC-1826 / ENC-1827): a `system_event` that
/// carries `date` ("YYYY-MM-DD") and optionally `tz` (an IANA name or "UTC";
/// absent = `Options::sessionTz`) anchors the session at that date's midnight
/// in that zone. Every later message's epoch time is that midnight + its own
/// `timestamp`, until the next dated `system_event` re-anchors (a new day).
/// That one value is every emitted `tsNs` (Ob* events) and the trade tick's
/// `timestampNs`. Before any date, after a malformed one, and after a
/// reconnect until the new connection sends one, it is 0 = unknown: the
/// adapter never reads a clock to guess the date (chart fill SPEC D-f).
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

    /// A new connection is a new session: its date is unknown until that
    /// connection sends one (the feed sends it first on every subscribe).
    void onConnected() override;

    /// Epoch ns of midnight of the current session date, or nullopt when no
    /// date has been seen on this connection.
    std::optional<uint64_t> sessionMidnightNs() const { return sessionMidnightNs_; }

    /// Epoch ns of midnight starting `date` ("YYYY-MM-DD", a real calendar
    /// date) in `tz` (nullptr = UTC); nullopt when `date` is malformed.
    static std::optional<uint64_t> midnightNs(const std::string& date,
                                              const std::chrono::time_zone* tz);

    /// True for "UTC" and for any name the tzdb resolves.
    static bool isValidSessionTz(const std::string& name);

    static constexpr uint64_t kNsPerDay = 86'400ULL * 1'000'000'000ULL;
    /// A since-midnight `timestamp` at or above this is not a time of day
    /// (the longest day is 25 h, a DST fall-back) and dates nothing.
    static constexpr uint64_t kMaxSinceMidnightNs = 25ULL * 3'600ULL * 1'000'000'000ULL;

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
    TickEvent makeTradeTickEvent(const std::string& symbol,
                                 double price, uint64_t size) const;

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
    const std::chrono::time_zone* tz_ = nullptr;   // nullptr = UTC; default zone
    std::size_t  maxTrackedOrders_;
    /// Midnight of the session date from the last dated system_event on this
    /// connection (ENC-1827); nullopt = no date known.
    std::optional<uint64_t> sessionMidnightNs_;
    // Epoch ns of the message being translated: session midnight + its
    // `timestamp`, or 0 = unknown (no date, or no `timestamp` on the message).
    uint64_t     msgTsNs_ = 0;
};

} // namespace krn::feed
