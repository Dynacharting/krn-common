#pragma once
#include "krn/book/OrderBook.hpp"
#include "krn/book/DepthTypes.hpp"
#include "krn/book/BookMetrics.hpp"
#include <unordered_map>
#include <shared_mutex>
#include <string>
#include <optional>
#include <list>
#include <functional>
#include <memory>
#include <mutex>
#include <sstream>

namespace krn {

// Manager: sequencing, gap/stale control, tick quantization,
// event bus for deltas, venue-key resolver, validation & admin.

class OrderBookManager {
public:
    // ---- Tick-size configuration ----
    void   setTickSize(const std::string& symbol, double tickSize);
    double getTickSize(const std::string& symbol) const;
    // The tick size the data set for `symbol` (a TickSize event: ITCH sets
    // one per symbol), or nullopt while none has and `getTickSize` answers
    // the default (ENC-1907: BookDepth refuses a declared tick that disagrees).
    std::optional<double> dataTickSize(const std::string& symbol) const;
    Price  toTicks(const std::string& symbol, double px) const;
    double toDouble(const std::string& symbol, Price p) const;

    // ---- Feed state / epoch / sequencing ----
    struct FeedState {
        uint64_t lastSeq = 0;      // 0 means "unset"
        uint32_t epoch   = 0;
        bool     stale   = false;
        // Exchange event time (ns since the Unix epoch) of the last change
        // applied to the book, as stamped by noteChangeTime(). 0 = no timed
        // change seen yet. Data-driven: never the wall clock (ENC-1767).
        uint64_t lastChangeTsNs = 0;
        // ENC-1757: an empty-book Clear (onClear) has been applied, so the
        // book holds every resting order the data has named since.
        bool     anchored = false;
    };
    bool onSeq(const std::string& symbol, uint64_t seq);      // returns true if you may apply the message
    // Record the event time of a change just applied to `symbol`'s book. The
    // ingress path calls it after each mutation that changed the book; a
    // zero (untimed) event leaves the last known time in place. A reset does
    // not clear it. It is the LAST applied change's time, not the maximum: a
    // reordered, earlier-stamped event moves it back. It is stamped just after
    // the mutation, under feedMx_ rather than the book's lock, so a capture
    // between the two sees the new book with the previous time.
    void noteChangeTime(const std::string& symbol, uint64_t tsNs);
    void onReset(const std::string& symbol, uint32_t newEpoch);
    // ENC-1757 (chart-fill SPEC D-u): the data says `symbol`'s book is EMPTY
    // at event time `tsNs` (a `book_events` Clear row). Unlike onReset it
    // needs no snapshot: the book (both ladders, every order, the synthetic-id
    // counters) is emptied and stays live (not stale), the epoch becomes
    // `newEpoch`, the sequence is unset, `tsNs` (0 for an untimed Clear) becomes the
    // last change, the published-delta sequence (`ob.meta.seq`) restarts at 0,
    // and the symbol is anchored. No delta is published for it, as for an
    // empty snapshot. The tick size is instrument state and is kept.
    void onClear(const std::string& symbol, uint32_t newEpoch, uint64_t tsNs);
    // ENC-1757: when set, a symbol's book is readable (bookReadable) only once
    // it is anchored by onClear. The record adapter sets it for a book_events
    // replay, which may start mid-week holding only the orders added since. The
    // live paths never set it, so a live book is always readable.
    void setRequireClearAnchor(bool on);
    bool bookReadable(const std::string& symbol) const;
    bool isStale(const std::string& symbol) const;
    FeedState getFeedState(const std::string& symbol) const;
    std::function<void(const std::string& symbol)> requestSnapshotFn; // invoked on gap/reset

    // ---- Venue-key resolver (for null-ID venues) ----
    void resolverSetCapacity(size_t cap); // global cap per symbol (default 4096)
    void resolverPut(const std::string& symbol, const std::string& venueKey, const OrderKey& key);
    std::optional<OrderKey> resolverGet(const std::string& symbol, const std::string& venueKey) const;

    // ---- Per-order mutations (double-priced entry points) ----
    //
    // Every mutator takes an optional `TobChange* tob` (ENC-1645, SPEC
    // 2026-11-17-order-flow-pipelines D3). When non-null and the call reaches
    // the book (it is not stale-gated or rejected as malformed), it receives
    // the top of book read immediately before and after the mutation, inside
    // the same per-symbol critical section (symbolLock_), so no other strand's
    // mutation can land between `pre`, the change and `post`. When the call
    // is gated or rejected before reaching the book, `*tob` is left untouched.
    // Null (the default) costs nothing and behaves exactly as before.
    //
    // `tob->mutationSeq` (ENC-1646 review F1) is the symbol's mutation
    // sequence: 1, 2, 3 … per symbol, taken in the same critical section by
    // every mutation that changed the book (a rejected or no-op call takes
    // none). Observers run after that lock is released, so two strands feeding
    // one symbol can be observed out of mutation order; the sequence is how an
    // observer tells.
    OrderKey onAddGetKey(const std::string& symbol, uint64_t id, Side side, double price, uint64_t size,
                         uint64_t priority, FeedScope scope = {}, bool idMissing = false,
                         TobChange* tob = nullptr);
    bool onAdd(const std::string& symbol, uint64_t id, Side side, double price, uint64_t size,
               uint64_t priority, FeedScope scope = {}, bool idMissing = false,
               TobChange* tob = nullptr);

    bool onUpdate(const std::string& symbol, uint64_t id, FeedScope scope,
                  std::optional<double> newPrice, std::optional<uint64_t> newSize,
                  bool synthetic = false, TobChange* tob = nullptr);
    bool onUpdate(const std::string& symbol, const OrderKey& key,
                  std::optional<double> newPrice, std::optional<uint64_t> newSize,
                  TobChange* tob = nullptr);

    bool onDelete(const std::string& symbol, uint64_t id, FeedScope scope, bool synthetic = false,
                  TobChange* tob = nullptr);
    bool onDelete(const std::string& symbol, const OrderKey& key, TobChange* tob = nullptr);

    bool onPriority(const std::string& symbol, uint64_t id, FeedScope scope, uint64_t newPriority,
                    bool synthetic = false, TobChange* tob = nullptr);
    bool onPriority(const std::string& symbol, const OrderKey& key, uint64_t newPriority,
                    TobChange* tob = nullptr);

    // Venue-key friendly overloads
    bool onAddWithVenueKey(const std::string& symbol, const std::string& venueKey,
                           uint64_t id, Side side, double price, uint64_t size,
                           uint64_t priority, FeedScope scope, bool idMissing);
    bool onUpdateByVenueKey(const std::string& symbol, const std::string& venueKey,
                            std::optional<double> newPrice, std::optional<uint64_t> newSize);
    bool onDeleteByVenueKey(const std::string& symbol, const std::string& venueKey);

    // Trades (double-priced entry point)
    bool onTrade(const std::string& symbol, double tradePrice, uint64_t size, Aggressor aggr = Aggressor::Unknown,
                 TobChange* tob = nullptr);

    // ---- Snapshots / summaries (accept optional snapshot seq to resume) ----
    void onSnapshotPerOrder(const std::string& symbol, const std::vector<Order>& tickOrders,
                            std::optional<uint64_t> snapshotSeq = std::nullopt);
    struct LevelSnapshotEntryD { Side side; double price; uint64_t totalSize; std::optional<uint32_t> orderCount; };
    void onSnapshotAggregated(const std::string& symbol, const std::vector<LevelSnapshotEntryD>& levelsD,
                              std::optional<uint64_t> snapshotSeq = std::nullopt);
    bool onLevelSummary(const std::string& symbol, Side side, double price, uint64_t totalSize,
                        std::optional<uint32_t> orderCount = std::nullopt,
                        TobChange* tob = nullptr);

    // ---- Queries ----
    std::optional<double> bestBid(const std::string& symbol) const;
    std::optional<double> bestAsk(const std::string& symbol) const;
    uint64_t bestBidSize(const std::string& symbol) const;
    uint64_t bestAskSize(const std::string& symbol) const;
    // Both sides of the top of book, read together under the per-symbol lock
    // (so never torn by a concurrent mutation of the same symbol). An unknown
    // symbol reads as two empty sides. Safe to call from a subscribeDeltas
    // handler: the handler runs with its symbol's lock held by the publishing
    // thread, and topOfBook of that symbol then reads under the held lock
    // (the post-mutation book) instead of re-locking.
    TopOfBook topOfBook(const std::string& symbol) const;
    // topOfBook() as a TobChange with pre == post, plus the symbol's current
    // mutation sequence (the last mutation's), read under the same lock — what
    // an observer of a book-neutral event (a print) is shown (ENC-1646 F1).
    TobChange tobNow(const std::string& symbol) const;
    void depthN(const std::string& symbol, size_t n,
                std::vector<std::pair<double,uint64_t>>& bids,
                std::vector<std::pair<double,uint64_t>>& asks) const;

    // ---------- D8: Event bus + builders ----------
    // Handler contract: called synchronously on the mutating thread, inside
    // the mutation, with the symbol's lock (symbolLock_) held. It may call
    // topOfBook() (any symbol) and other read-only queries; it must not block
    // and must not mutate the same symbol — that throws std::logic_error out
    // of the inner mutator (and through the outer one) rather than deadlock.
    // Mutating another symbol from a handler takes that symbol's lock while
    // holding this one: avoid it, there is no global lock order between
    // symbols.
    using DeltaHandler = std::function<void(const BookDelta&)>;
    uint64_t subscribeDeltas(const std::string& symbol, DeltaHandler handler);
    void     unsubscribeDeltas(const std::string& symbol, uint64_t subId);
    DepthSnapshot buildSnapshot(const std::string& symbol, size_t levels) const;
    // buildSnapshot in a chosen ladder view, with order counts (ENC-1741).
    DepthView buildDepthView(const std::string& symbol, size_t levels, LadderView view) const;

    // ---- Admin / Observability (D10) ----
    MetricsSnapshot getStats() const;                            // snapshot all counters
    bool assertInvariants(const std::string& symbol, std::string* whyNot = nullptr) const;
    std::string dumpLadder(const std::string& symbol, size_t maxLevelsPerSide = 50) const;

private:
    // Books & ticks
    std::unordered_map<std::string, OrderBook> books_;
    mutable std::shared_mutex booksMx_;
    std::unordered_map<std::string, double> tickSize_;
    static constexpr double kDefaultTick = 1e-4;
    OrderBook& getOrCreateBook_(const std::string& symbol);
    const OrderBook* findBook_(const std::string& symbol) const;

    // Feed state
    mutable std::mutex feedMx_;
    std::unordered_map<std::string, FeedState> feed_;
    bool gate_(const std::string& symbol) const;

    // Resolver (LRU per symbol)
    struct Lru {
        size_t cap = 4096;
        std::list<std::pair<std::string, OrderKey>> dq; // MRU at front
        std::unordered_map<std::string, std::list<std::pair<std::string, OrderKey>>::iterator> idx;
        void setCap(size_t c) { cap = c ? c : 1; trim(); }
        void put(const std::string& k, const OrderKey& v) {
            auto it = idx.find(k);
            if (it != idx.end()) { it->second->second = v; dq.splice(dq.begin(), dq, it->second); return; }
            dq.emplace_front(k, v); idx[k] = dq.begin(); trim();
        }
        std::optional<OrderKey> cget(const std::string& k) const {
            auto it = idx.find(k); if (it == idx.end()) return std::nullopt; return it->second->second;
        }
        void trim() { while (dq.size() > cap) { auto it = std::prev(dq.end()); idx.erase(it->first); dq.pop_back(); } }
    };
    mutable std::mutex resolverMx_;
    mutable std::unordered_map<std::string, Lru> resolver_;

    // Event bus
    std::unordered_map<std::string, std::unordered_map<uint64_t, DeltaHandler>> subs_; // symbol -> (id->handler)
    mutable std::mutex subsMx_;
    uint64_t nextSubId_ = 1;
    std::unordered_map<std::string, uint64_t> pubSeq_; // per-symbol publication seq
    OrderBook& book(const std::string& symbol); 

    // Metrics
    Metrics metrics_;

    // Helpers
    static int64_t quantizeTicks(double px, double tick);

    // Build & publish a delta if anything changed
    void maybePublishDelta_(const std::string& symbol,
                            const std::vector<LevelDelta>& levels,
                            std::optional<std::pair<Price,uint64_t>> newBid,
                            std::optional<std::pair<Price,uint64_t>> newAsk);

    // Per-symbol serialization for the whole before/mutate/after window (M6).
    // Spans pre-TOB read -> mutate -> post-TOB probe -> pubSeq assignment so two
    // strands mutating the same symbol cannot interleave and corrupt the emitted
    // LevelDelta/TOB deltas or pubSeq_ ordering. Ordering is always
    // symbolLock_ -> OrderBook::m_ (never the reverse), so it cannot deadlock
    // against the book's internal lock. unique_ptr keeps each mutex's address
    // stable across map rehash (std::mutex is non-movable).
    // `mutationSeq` is the symbol's mutation sequence (TobChange::mutationSeq),
    // guarded by `mu`.
    struct SymbolSlot {
        std::mutex mu;
        uint64_t   mutationSeq = 0;
    };
    mutable std::mutex symbolLocksMx_;
    mutable std::unordered_map<std::string, std::unique_ptr<SymbolSlot>> symbolLocks_;
    SymbolSlot& symbolSlot_(const std::string& symbol) const;
    std::mutex& symbolLock_(const std::string& symbol) const { return symbolSlot_(symbol).mu; }

    // Read both TOB sides of `b` (caller holds symbolLock_(symbol)).
    TopOfBook readTob_(const std::string& symbol, const OrderBook& b) const;

    // Wrap a mutation with before/after probes and auto-publish delta
    // `tobOut`, when non-null, receives the pre/post top of book (D3).
    template <typename Fn>
    bool mutateWithDelta_(const std::string& symbol,
                          const std::vector<std::pair<Side,Price>>& candidates,
                          Fn&& mutator, TobChange* tobOut = nullptr);

    // validation helpers
    inline bool validSide(Side s) const { return s == Side::Bid || s == Side::Ask; }
    bool validatePrice_(const std::string& symbol, double px) const;
    static bool validateSize_(uint64_t sz) { return sz > 0; }

    // Allow negative prices for instruments like bonds with negative yields.
    bool allowNegativePrices_ = false;

    // ENC-1757: setRequireClearAnchor (guarded by feedMx_).
    bool requireClearAnchor_ = false;

public:
    void setAllowNegativePrices(bool allow) { allowNegativePrices_ = allow; }
};

} // namespace krn
