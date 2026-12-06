#pragma once
#include "krn/book/OrderBook.hpp"
#include "krn/book/DepthTypes.hpp"
#include "krn/book/BookMetrics.hpp"
#include <deque>
#include <map>
#include <unordered_map>
#include <shared_mutex>
#include <string>
#include <optional>
#include <list>
#include <atomic>
#include <cstdint>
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
        // ENC-1894: the event time of the Clear that first anchored the book
        // (0 for an untimed one). bookReadableAsOf reads it.
        uint64_t anchorTsNs = 0;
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

    // ---------- As-of history (ENC-1894; chart-fill SPEC M6, D-u) ----------
    //
    // When on, every change to a book is journalled per symbol as the level
    // changes it made (size and order count, both ladders) stamped with its
    // event time: the time noteChangeTime() gives the mutation just made, an
    // onClear()'s own time, or, for a change no time follows (a snapshot, an
    // L2 summary from an untimed source), the symbol's last stamped time.
    //
    // buildDepthViewAsOf() answers the book AS OF event time T: the current
    // book with every journalled change stamped later than T taken back out.
    // The changes are additive, so the answer is the book built from the
    // changes at times <= T only, whatever order they arrived in (no
    // look-ahead, also for a late arrival).
    //
    // Retention is by event time, never the wall clock: a change is dropped
    // once it is older than the symbol's newest stamped time minus
    // `retentionNs`. The history floor is the newest time dropped; T below it
    // cannot be answered, and buildDepthViewAsOf throws std::out_of_range
    // rather than answer with a newer book. `retentionNs` <= 0 turns the
    // history off (the default): nothing is journalled, and an as-of read
    // throws std::logic_error. Set it before the first change.
    void    setAsOfHistory(int64_t retentionNs);
    int64_t asOfRetentionNs() const { return asOfRetentionNs_; }
    // The symbol's history floor (0 while nothing has been dropped).
    int64_t asOfFloorNs(const std::string& symbol) const;
    // How many changes the symbol's journal holds (observability, tests).
    size_t asOfEntryCount(const std::string& symbol) const;
    DepthView buildDepthViewAsOf(const std::string& symbol, size_t levels, LadderView view,
                                 int64_t asOfNs) const;
    // bookReadable() as of event time T: with a clear anchor required, the
    // book is readable as of T only once a Clear at a time <= T anchored it.
    bool bookReadableAsOf(const std::string& symbol, int64_t asOfNs) const;

    // ---------- As of T, AS KNOWN AT A POINT (ENC-1909) ----------
    //
    // A read made later than it is asked for (a bucket bound on the ingress
    // thread, read on a pool worker) sees every change that arrived in
    // between, and a change stamped at or before T among them moves the
    // answer: what the read includes then depends on timing. So a reader
    // takes a MARK when it asks — the journal position of the last change
    // the book had finished then (a pending, unstamped change is not
    // finished) — and reads as of T as known at the mark: every change
    // journalled after the mark is taken back out, whatever its time. The
    // answer is a function of the input order alone.
    //
    // A mark whose changes the retention already dropped (the read came
    // later than the history kept) cannot be answered, and the read throws
    // std::out_of_range, as for a T below the floor.
    uint64_t  asOfKnownMark(const std::string& symbol) const;
    DepthView buildDepthViewAsOf(const std::string& symbol, size_t levels, LadderView view,
                                 int64_t asOfNs, uint64_t knownThrough) const;

    // A change a mark taken earlier did not know is announced to the
    // symbol's subscribers with its event time, once it is finished, after
    // the symbol's lock is released, on the thread that made it (the
    // smallest time when one call finished several). A reader that already
    // asked as of a time at or after it then knows its answer moved.
    // Callbacks must not subscribe or unsubscribe. Const: subscribing does
    // not change the book.
    using AsOfChangeFn = std::function<void(int64_t tsNs)>;
    uint64_t subscribeAsOfChanges(const std::string& symbol, AsOfChangeFn fn) const;
    void     unsubscribeAsOfChanges(const std::string& symbol, uint64_t id) const;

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

    // Build & publish a delta if anything changed. Returns the sequence it
    // assigned (ob.meta.seq), or 0 when nothing was published.
    uint64_t maybePublishDelta_(const std::string& symbol,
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
    // ENC-1894: the as-of journal (setAsOfHistory). One entry per change to
    // the book, in arrival order; its level changes sit in `changes`, from
    // absolute index `changeStart` (`changesBase` is changes.front()'s).
    struct AsOfChange {
        Price   price{};
        int64_t dSize   = 0;
        int64_t dOrders = 0;
        Side    side = Side::Bid;
        bool    aggregated = false;
    };
    struct AsOfEntry {
        int64_t  ts = 0;          // event time of the change
        int64_t  prefixMax = 0;   // max ts of this and every earlier entry
        uint64_t changeStart = 0;
        uint32_t nChanges = 0;
        bool     pending = false; // awaiting noteChangeTime's stamp
        // ob.meta as it stood just after this change.
        uint64_t seq = 0;
        uint32_t epoch = 0;
        uint64_t lastChangeTsNs = 0;
    };
    struct AsOfJournal {
        std::deque<AsOfEntry>  entries;
        std::deque<AsOfChange> changes;
        uint64_t changesBase = 0;
        uint64_t entriesBase = 0; // ENC-1909: entries.front()'s absolute index
        // ENC-1909: the smallest time of a change finished since the last
        // announcement (INT64_MAX: none).
        int64_t  unannouncedTs = INT64_MAX;
        int64_t  newestTs = 0;    // max stamped time seen
        int64_t  lastTs = 0;      // the last stamped time (an untimed change's)
        int64_t  floorTs = 0;     // max ts dropped; 0 = nothing dropped
        // ob.meta just after the newest dropped entry (before any entry: 0s).
        uint64_t baseSeq = 0;
        uint32_t baseEpoch = 0;
        uint64_t baseLastChangeTsNs = 0;
        // ob.meta as of the newest entry, kept here so journalling a change
        // takes no other lock (pubSeq_, feed_ mirror it).
        uint64_t curSeq = 0;
        uint32_t curEpoch = 0;
        uint64_t curLastChangeTsNs = 0;
    };
    // What a journalled change did to ob.meta; nullopt = unchanged.
    struct MetaChange {
        std::optional<uint64_t> seq;
        std::optional<uint32_t> epoch;
        std::optional<uint64_t> lastChangeTsNs;
    };

    struct SymbolSlot {
        std::mutex mu;
        uint64_t   mutationSeq = 0;
        AsOfJournal asOf;          // guarded by `mu`
        // ENC-1909: subscribeAsOfChanges subscribers of this symbol. With
        // none, nothing is recorded or announced, and no lock is taken.
        std::atomic<uint32_t> asOfSubs{0};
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

    // ENC-1894: as-of history. Set once, before the first change.
    int64_t asOfRetentionNs_ = 0;
    bool asOfOn_() const { return asOfRetentionNs_ > 0; }
    // Every level of both raw ladders of `b`, as (side, aggregated, price) ->
    // state, for diffing a wholesale replacement (Clear, snapshot).
    struct RawKey {
        Side side; bool aggregated; int64_t ticks;
        friend bool operator<(const RawKey& a, const RawKey& b) noexcept {
            if (a.side != b.side) return a.side < b.side;
            if (a.aggregated != b.aggregated) return a.aggregated < b.aggregated;
            return a.ticks < b.ticks;
        }
    };
    using RawBook = std::map<RawKey, OrderBook::RawLevel>;
    static RawBook captureRaw_(const OrderBook& b);
    // Append one entry (caller holds slot.mu). `pending`: a mutation whose
    // event time noteChangeTime() is about to give; until then every as-of
    // read treats it as later than T (taken back out), so the book can never
    // be read ahead of its stamp. A pending entry no stamp comes for (the
    // next entry arrives first) keeps the last stamped time. Otherwise `tsNs`
    // is its time, 0 = untimed (the last stamped time).
    void journal_(SymbolSlot& slot, std::vector<AsOfChange>&& changes, int64_t tsNs,
                  bool pending, const MetaChange& meta);
    void trimAsOf_(AsOfJournal& j) const;
    // Journal a wholesale replacement (a snapshot): `before` against now, as
    // an untimed change. Caller holds the symbol's lock.
    void journalReplace_(const std::string& symbol, const RawBook& before, uint64_t pubSeq);
    // onReset's half: an untimed entry carrying the new epoch (takes the lock).
    void journalEpoch_(const std::string& symbol, uint32_t newEpoch);
    std::vector<std::pair<Side,Price>> addCandidates_(const std::string& symbol, const Order& o,
                                                      FeedScope scope, bool idMissing);
    // noteChangeTime's half: stamp the newest pending entry with `tsNs`.
    void stampAsOf_(SymbolSlot& slot, uint64_t tsNs);
    static void diffRaw_(const RawBook& before, const RawBook& after,
                         std::vector<AsOfChange>& out);

    // ENC-1909: buildDepthViewAsOf, as known through `knownThrough` when set.
    DepthView depthViewAsOf_(const std::string& symbol, size_t levels, LadderView view,
                             int64_t asOfNs, std::optional<uint64_t> knownThrough) const;
    // ENC-1909: an entry is finished at `ts` (caller holds slot.mu). Recorded
    // only while the symbol has a subscriber (subscribing clears it), so a
    // subscriber never hears of a change older than its subscription.
    static void finished_(SymbolSlot& slot, int64_t ts) {
        if (slot.asOfSubs.load(std::memory_order_acquire) == 0) return;
        if (ts < slot.asOf.unannouncedTs) slot.asOf.unannouncedTs = ts;
    }
    // ENC-1909: tell the symbol's subscribers of the changes finished since
    // the last announcement. Takes the symbol's lock briefly, then calls them
    // with no lock of this manager held. Never throws. `slot` may be null
    // (looked up only when some symbol has a subscriber).
    void announceAsOf_(const std::string& symbol, SymbolSlot* slot) const noexcept;
    // Declared BEFORE a public mutator's symbol lock, so it announces after
    // that lock is released (destruction runs in reverse).
    struct AsOfAnnouncer {
        const OrderBookManager& m;
        const std::string& symbol;
        SymbolSlot* slot = nullptr;
        ~AsOfAnnouncer() { m.announceAsOf_(symbol, slot); }
    };
    mutable std::mutex asOfSubsMx_;
    mutable std::unordered_map<std::string, std::map<uint64_t, AsOfChangeFn>> asOfSubs_;
    mutable uint64_t asOfSubNext_ = 1;                 // under asOfSubsMx_
    mutable std::atomic<std::size_t> asOfSubCount_{0};

public:
    void setAllowNegativePrices(bool allow) { allowNegativePrices_ = allow; }
};

} // namespace krn
