#include "krn/book/OrderBookManager.hpp"

#include <stdexcept>
#include <vector>
#include <algorithm>
#include <cmath>
#include <limits>
#include <unordered_set>
#include <iomanip>
#include <tuple>

using std::string;

namespace krn {

// ---------- Tick-size ----------
void OrderBookManager::setTickSize(const std::string& symbol, double tickSize) {
    std::unique_lock lk(booksMx_);
    tickSize_[symbol] = tickSize > 0 ? tickSize : kDefaultTick;
}
double OrderBookManager::getTickSize(const std::string& symbol) const {
    std::shared_lock lk(booksMx_);
    auto it = tickSize_.find(symbol);
    return (it == tickSize_.end()) ? kDefaultTick : it->second;
}
std::optional<double> OrderBookManager::dataTickSize(const std::string& symbol) const {
    std::shared_lock lk(booksMx_);
    auto it = tickSize_.find(symbol);
    if (it == tickSize_.end()) return std::nullopt;
    return it->second;
}
int64_t OrderBookManager::quantizeTicks(double px, double tick) {
    if (tick <= 0.0) return 0;
    double q = px / tick;
    constexpr double kMax = static_cast<double>(std::numeric_limits<int64_t>::max());
    if (q > kMax || q < -kMax) return 0;
    return std::llround(q + std::copysign(1e-12, q));
}
Price OrderBookManager::toTicks(const std::string& symbol, double px) const {
    const double t = getTickSize(symbol);
    return Price{ quantizeTicks(px, t) };
}
double OrderBookManager::toDouble(const std::string& symbol, Price p) const {
    const double t = getTickSize(symbol);
    return static_cast<double>(p.ticks) * t;
}

// ---------- Book access ----------
OrderBook& OrderBookManager::getOrCreateBook_(const std::string& symbol) {
    {
        std::shared_lock rlk(booksMx_);
        auto it = books_.find(symbol);
        if (it != books_.end()) return it->second;
    }
    std::unique_lock wlk(booksMx_);
    return books_.try_emplace(symbol).first->second;
}
OrderBook& OrderBookManager::book(const std::string& symbol) { return getOrCreateBook_(symbol); }
const OrderBook* OrderBookManager::findBook_(const std::string& symbol) const {
    std::shared_lock rlk(booksMx_);
    auto it = books_.find(symbol);
    return (it != books_.end()) ? &it->second : nullptr;
}

// ---------- validation helpers ----------
bool OrderBookManager::validatePrice_(const std::string& symbol, double px) const {
    if (std::isnan(px) || std::isinf(px)) return false;
    if (px == 0.0) return false;  // zero price is never valid
    if (!allowNegativePrices_ && px < 0.0) return false;
    const double t = getTickSize(symbol);
    if (t <= 0.0) return false;
    const double q = px / t;
    // L10: explicitly reject prices whose tick index overflows int64 instead of
    // letting quantizeTicks() silently fold them to 0 (a phantom price-0 order).
    constexpr double kMaxTicks = static_cast<double>(std::numeric_limits<int64_t>::max());
    if (q > kMaxTicks || q < -kMaxTicks) return false;
    // L10: on-grid check with a RELATIVE tolerance. A fixed absolute epsilon
    // (1e-8) false-rejects legitimately large prices, whose representable
    // spacing in double exceeds 1e-8. Scale the tolerance by the magnitude.
    const double r = std::fabs(q - std::round(q));
    const double tol = 1e-8 * std::max(1.0, std::fabs(q));
    return r <= tol;
}

// ---------- Feed state / Sequencing ----------
bool OrderBookManager::onSeq(const std::string& symbol, uint64_t seq) {
    std::lock_guard<std::mutex> lk(feedMx_);
    auto& st = feed_[symbol];
    if (st.stale) { metrics_.incDroppedStale(); return false; }
    if (st.lastSeq == 0) { st.lastSeq = seq; return true; }
    if (seq == st.lastSeq + 1) { st.lastSeq = seq; return true; }
    // GAP
    st.stale = true;
    metrics_.incSeqGap();
    metrics_.incStaleTransition();
    if (requestSnapshotFn) requestSnapshotFn(symbol);
    return false;
}

void OrderBookManager::onReset(const std::string& symbol, uint32_t newEpoch) {
    {
        std::lock_guard<std::mutex> lk(feedMx_);
        auto& st = feed_[symbol];
        st.epoch = newEpoch; st.stale = true; st.lastSeq = 0;
        metrics_.incSeqReset();
        metrics_.incStaleTransition();
        if (requestSnapshotFn) requestSnapshotFn(symbol);
    }
    // ENC-1894: the new epoch is ob.meta from here on, as of the last
    // stamped time (the reset is untimed). No level changes.
    if (asOfOn_()) {
        AsOfAnnouncer announce{*this, symbol};   // ENC-1909
        journalEpoch_(symbol, newEpoch);
    }
}

void OrderBookManager::setRequireClearAnchor(bool on) {
    std::lock_guard<std::mutex> lk(feedMx_);
    requireClearAnchor_ = on;
}

bool OrderBookManager::bookReadable(const std::string& symbol) const {
    std::lock_guard<std::mutex> lk(feedMx_);
    if (!requireClearAnchor_) return true;
    auto it = feed_.find(symbol);
    return it != feed_.end() && it->second.anchored;
}

void OrderBookManager::noteChangeTime(const std::string& symbol, uint64_t tsNs) {
    if (tsNs == 0) return;
    {
        std::lock_guard<std::mutex> lk(feedMx_);
        feed_[symbol].lastChangeTsNs = tsNs;
    }
    if (asOfOn_()) {
        SymbolSlot& slot = symbolSlot_(symbol);
        AsOfAnnouncer announce{*this, symbol, &slot};   // ENC-1909
        stampAsOf_(slot, tsNs);                         // ENC-1894
    }
}

bool OrderBookManager::isStale(const std::string& symbol) const {
    std::lock_guard<std::mutex> lk(feedMx_);
    auto it = feed_.find(symbol); if (it == feed_.end()) return false;
    return it->second.stale;
}
OrderBookManager::FeedState OrderBookManager::getFeedState(const std::string& symbol) const {
    std::lock_guard<std::mutex> lk(feedMx_);
    auto it = feed_.find(symbol); if (it == feed_.end()) return FeedState{};
    return it->second;
}
bool OrderBookManager::gate_(const std::string& symbol) const {
    std::lock_guard<std::mutex> lk(feedMx_);
    auto it = feed_.find(symbol); if (it == feed_.end()) return false;
    return it->second.stale;
}

// ---------- Resolver ----------
void OrderBookManager::resolverSetCapacity(size_t cap) {
    std::lock_guard<std::mutex> lk(resolverMx_);
    for (auto& kv : resolver_) kv.second.setCap(cap);
}
void OrderBookManager::resolverPut(const std::string& symbol, const std::string& venueKey, const OrderKey& key) {
    std::lock_guard<std::mutex> lk(resolverMx_);
    resolver_[symbol].put(venueKey, key);
}
std::optional<OrderKey> OrderBookManager::resolverGet(const std::string& symbol, const std::string& venueKey) const {
    std::lock_guard<std::mutex> lk(resolverMx_);
    auto it = resolver_.find(symbol); if (it == resolver_.end()) return std::nullopt;
    return it->second.cget(venueKey);
}

// ---------- Event bus ----------
uint64_t OrderBookManager::subscribeDeltas(const std::string& symbol, DeltaHandler handler) {
    std::lock_guard<std::mutex> lk(subsMx_);
    uint64_t id = nextSubId_++;
    subs_[symbol][id] = std::move(handler);
    return id;
}
void OrderBookManager::unsubscribeDeltas(const std::string& symbol, uint64_t subId) {
    std::lock_guard<std::mutex> lk(subsMx_);
    auto it = subs_.find(symbol);
    if (it == subs_.end()) return;
    it->second.erase(subId);
}

uint64_t OrderBookManager::maybePublishDelta_(const std::string& symbol,
                                              const std::vector<LevelDelta>& levels,
                                              std::optional<std::pair<Price,uint64_t>> newBid,
                                              std::optional<std::pair<Price,uint64_t>> newAsk) {
    if (levels.empty() && !newBid && !newAsk) return 0;

    BookDelta d;
    d.symbol = symbol;
    d.levels = levels;
    d.bid = newBid;
    d.ask = newAsk;

    // metrics
    metrics_.incDeltasPublished();

    // fan-out (pubSeq_ and subs_ both under subsMx_)
    std::unordered_map<uint64_t, DeltaHandler> handlersCopy;
    {
        std::lock_guard<std::mutex> lk(subsMx_);
        d.seq = ++pubSeq_[symbol];
        auto it = subs_.find(symbol);
        if (it != subs_.end()) handlersCopy = it->second;
    }
    for (auto& kv : handlersCopy) kv.second(d);
    return d.seq;
}

// ENC-1645 review F3: the per-symbol locks this thread holds across a
// mutation, including its delta publish. A subscribeDeltas handler runs with
// its symbol's lock held, so topOfBook() of that symbol from the handler must
// not lock again (std::mutex is not recursive: it self-deadlocked), and a
// same-symbol mutation from the handler is refused instead of hanging.
namespace {
thread_local std::vector<const std::mutex*> tlHeldSymbolLocks;

bool heldByThisThread(const std::mutex* m) {
    for (const auto* h : tlHeldSymbolLocks) if (h == m) return true;
    return false;
}

struct HeldSymbolLock {
    explicit HeldSymbolLock(const std::mutex* m) { tlHeldSymbolLocks.push_back(m); }
    ~HeldSymbolLock() { tlHeldSymbolLocks.pop_back(); }
    HeldSymbolLock(const HeldSymbolLock&) = delete;
    HeldSymbolLock& operator=(const HeldSymbolLock&) = delete;
};
} // namespace

// Per-symbol lock accessor (M6). Lazily creates a stable mutex per symbol.
OrderBookManager::SymbolSlot& OrderBookManager::symbolSlot_(const std::string& symbol) const {
    std::lock_guard<std::mutex> lk(symbolLocksMx_);
    auto& slot = symbolLocks_[symbol];
    if (!slot) slot = std::make_unique<SymbolSlot>();
    return *slot;
}

void OrderBookManager::onClear(const std::string& symbol, uint32_t newEpoch, uint64_t tsNs) {
    // Serialized with every mutation of this symbol (M6), so no mutation's
    // before/after window straddles the clear. Like every mutator, a
    // subscribeDeltas handler re-entering its own symbol throws, not hangs.
    std::mutex& symMx = symbolSlot_(symbol).mu;
    if (heldByThisThread(&symMx)) {
        throw std::logic_error("OrderBookManager: a subscribeDeltas handler for '" + symbol +
                               "' re-entered a clear of the same symbol");
    }
    AsOfAnnouncer announce{*this, symbol};   // ENC-1909: after the lock below
    std::scoped_lock symLk(symMx);
    HeldSymbolLock held(&symMx);
    // ENC-1894: the Clear is journalled as every level it removes, so a read
    // as of a time before it still sees the book it emptied.
    RawBook before;
    if (asOfOn_()) before = captureRaw_(book(symbol));
    book(symbol).clearAll();
    {
        std::lock_guard<std::mutex> lk(feedMx_);
        auto& st = feed_[symbol];
        if (!st.anchored) st.anchorTsNs = tsNs;   // ENC-1894: the first Clear's time
        st.epoch = newEpoch; st.stale = false; st.lastSeq = 0; st.anchored = true;
        // The Clear's own time, or none for an untimed Clear: either way a
        // function of the data from the Clear on, never of where a replay began.
        st.lastChangeTsNs = tsNs;
    }
    {
        // ob.meta.seq counts the deltas published since the Clear, so it is a
        // function of the data from the Clear on, not of where a replay began.
        std::lock_guard<std::mutex> lk(subsMx_);
        pubSeq_[symbol] = 0;
    }
    if (asOfOn_()) {
        std::vector<AsOfChange> changes;
        diffRaw_(before, RawBook{}, changes);
        journal_(symbolSlot_(symbol), std::move(changes), static_cast<int64_t>(tsNs),
                 /*pending=*/false, MetaChange{uint64_t{0}, newEpoch, tsNs});
    }
    metrics_.incSeqReset();
}

// ---------- As-of history (ENC-1894) ----------
void OrderBookManager::setAsOfHistory(int64_t retentionNs) {
    asOfRetentionNs_ = retentionNs > 0 ? retentionNs : 0;
}

OrderBookManager::RawBook OrderBookManager::captureRaw_(const OrderBook& b) {
    RawBook out;
    for (Side s : {Side::Bid, Side::Ask})
        for (bool agg : {false, true})
            b.forEachRawLevel(s, SIZE_MAX, agg, [&](Price p, const OrderBook::RawLevel& l) {
                out.emplace(RawKey{s, agg, p.ticks}, l);
            });
    return out;
}

void OrderBookManager::diffRaw_(const RawBook& before, const RawBook& after,
                                std::vector<AsOfChange>& out) {
    auto push = [&](const RawKey& k, const OrderBook::RawLevel& a, const OrderBook::RawLevel& b) {
        const int64_t ds = static_cast<int64_t>(b.size) - static_cast<int64_t>(a.size);
        const int64_t dn = static_cast<int64_t>(b.orders) - static_cast<int64_t>(a.orders);
        if (ds != 0 || dn != 0)
            out.push_back(AsOfChange{Price{k.ticks}, ds, dn, k.side, k.aggregated});
    };
    const OrderBook::RawLevel none{};
    auto ib = before.begin();
    auto ia = after.begin();
    while (ib != before.end() || ia != after.end()) {
        if (ia == after.end() || (ib != before.end() && ib->first < ia->first)) {
            push(ib->first, ib->second, none); ++ib;
        } else if (ib == before.end() || ia->first < ib->first) {
            push(ia->first, none, ia->second); ++ia;
        } else {
            push(ib->first, ib->second, ia->second); ++ib; ++ia;
        }
    }
}

void OrderBookManager::journal_(SymbolSlot& slot, std::vector<AsOfChange>&& changes,
                                int64_t tsNs, bool pending, const MetaChange& meta) {
    AsOfJournal& j = slot.asOf;
    // An entry no stamp came for before this one keeps the time it was given:
    // only the newest entry is ever stamped.
    if (!j.entries.empty() && j.entries.back().pending) {
        j.entries.back().pending = false;
        finished_(slot, j.entries.back().ts);   // ENC-1909: finished, unstamped
    }
    AsOfEntry e;
    if (pending || tsNs == 0) {
        e.ts = j.lastTs;
    } else {
        e.ts = tsNs;
        j.lastTs = tsNs;
        if (tsNs > j.newestTs) j.newestTs = tsNs;
    }
    e.pending = pending;
    e.prefixMax = j.entries.empty() ? e.ts : std::max(j.entries.back().prefixMax, e.ts);
    e.changeStart = j.changesBase + j.changes.size();
    e.nChanges = static_cast<uint32_t>(changes.size());
    for (auto& c : changes) j.changes.push_back(c);
    if (meta.seq) j.curSeq = *meta.seq;
    if (meta.epoch) j.curEpoch = *meta.epoch;
    if (meta.lastChangeTsNs) j.curLastChangeTsNs = *meta.lastChangeTsNs;
    e.seq = j.curSeq;
    e.epoch = j.curEpoch;
    e.lastChangeTsNs = j.curLastChangeTsNs;
    if (!e.pending) finished_(slot, e.ts);   // ENC-1909
    j.entries.push_back(e);
    trimAsOf_(j);
}

void OrderBookManager::journalReplace_(const std::string& symbol, const RawBook& before,
                                       uint64_t pubSeq) {
    if (!asOfOn_()) return;
    std::vector<AsOfChange> changes;
    diffRaw_(before, captureRaw_(book(symbol)), changes);
    MetaChange meta;
    if (pubSeq) meta.seq = pubSeq;
    journal_(symbolSlot_(symbol), std::move(changes), 0, /*pending=*/false, meta);
}

void OrderBookManager::journalEpoch_(const std::string& symbol, uint32_t newEpoch) {
    SymbolSlot& slot = symbolSlot_(symbol);
    MetaChange meta;
    meta.epoch = newEpoch;
    if (heldByThisThread(&slot.mu)) {
        journal_(slot, {}, 0, /*pending=*/false, meta);
        return;
    }
    std::scoped_lock lk(slot.mu);
    journal_(slot, {}, 0, /*pending=*/false, meta);
}

void OrderBookManager::trimAsOf_(AsOfJournal& j) const {
    if (!asOfOn_()) return;
    // An untimed entry (time 0: no event time seen yet, e.g. ITCH before its
    // session date) is never taken back out for any T > 0, so it is always
    // droppable; a timed one once it is older than the retention.
    const int64_t cutoff = j.newestTs > 0 ? j.newestTs - asOfRetentionNs_ : 0;
    // The newest entry is never dropped: it may still be awaiting its stamp.
    while (j.entries.size() > 1) {
        const AsOfEntry& f = j.entries.front();
        if (f.pending || (f.ts > 0 && f.ts >= cutoff)) break;
        if (f.ts > j.floorTs) j.floorTs = f.ts;
        j.baseSeq = f.seq; j.baseEpoch = f.epoch; j.baseLastChangeTsNs = f.lastChangeTsNs;
        for (uint32_t i = 0; i < f.nChanges; ++i) j.changes.pop_front();
        j.changesBase += f.nChanges;
        j.entries.pop_front();
        ++j.entriesBase;   // ENC-1909
    }
}

void OrderBookManager::stampAsOf_(SymbolSlot& slot, uint64_t tsNs) {
    auto stamp = [&] {
        AsOfJournal& j = slot.asOf;
        const int64_t t = static_cast<int64_t>(tsNs);
        j.lastTs = t;
        if (t > j.newestTs) j.newestTs = t;
        j.curLastChangeTsNs = tsNs;   // noteChangeTime moves the live value too
        if (!j.entries.empty() && j.entries.back().pending) {
            AsOfEntry& e = j.entries.back();
            e.ts = t;
            e.pending = false;
            e.lastChangeTsNs = tsNs;
            j.curLastChangeTsNs = tsNs;
            const std::size_t n = j.entries.size();
            e.prefixMax = (n > 1) ? std::max(j.entries[n - 2].prefixMax, t) : t;
            finished_(slot, t);   // ENC-1909
        }
        trimAsOf_(j);
    };
    if (heldByThisThread(&slot.mu)) { stamp(); return; }
    std::scoped_lock lk(slot.mu);
    stamp();
}

int64_t OrderBookManager::asOfFloorNs(const std::string& symbol) const {
    SymbolSlot& slot = symbolSlot_(symbol);
    if (heldByThisThread(&slot.mu)) return slot.asOf.floorTs;
    std::scoped_lock lk(slot.mu);
    return slot.asOf.floorTs;
}

size_t OrderBookManager::asOfEntryCount(const std::string& symbol) const {
    SymbolSlot& slot = symbolSlot_(symbol);
    if (heldByThisThread(&slot.mu)) return slot.asOf.entries.size();
    std::scoped_lock lk(slot.mu);
    return slot.asOf.entries.size();
}

bool OrderBookManager::bookReadableAsOf(const std::string& symbol, int64_t asOfNs) const {
    std::lock_guard<std::mutex> lk(feedMx_);
    if (!requireClearAnchor_) return true;
    auto it = feed_.find(symbol);
    if (it == feed_.end() || !it->second.anchored) return false;
    return static_cast<int64_t>(it->second.anchorTsNs) <= asOfNs;
}

DepthView OrderBookManager::buildDepthViewAsOf(const std::string& symbol, size_t levels,
                                               LadderView view, int64_t asOfNs) const {
    return depthViewAsOf_(symbol, levels, view, asOfNs, std::nullopt);
}

DepthView OrderBookManager::buildDepthViewAsOf(const std::string& symbol, size_t levels,
                                               LadderView view, int64_t asOfNs,
                                               uint64_t knownThrough) const {
    return depthViewAsOf_(symbol, levels, view, asOfNs, knownThrough);
}

// ---------- As known at a mark (ENC-1909) ----------
uint64_t OrderBookManager::asOfKnownMark(const std::string& symbol) const {
    SymbolSlot& slot = symbolSlot_(symbol);
    std::unique_lock<std::mutex> lk(slot.mu, std::defer_lock);
    if (!heldByThisThread(&slot.mu)) lk.lock();
    const AsOfJournal& j = slot.asOf;
    // Only the newest entry can be pending; it is not finished, so not known.
    const bool newestPending = !j.entries.empty() && j.entries.back().pending;
    return j.entriesBase + j.entries.size() - (newestPending ? 1 : 0);
}

uint64_t OrderBookManager::subscribeAsOfChanges(const std::string& symbol,
                                                AsOfChangeFn fn) const {
    uint64_t id = 0;
    {
        std::lock_guard<std::mutex> lk(asOfSubsMx_);
        id = asOfSubNext_++;
        asOfSubs_[symbol].emplace(id, std::move(fn));
        asOfSubCount_.fetch_add(1, std::memory_order_release);
    }
    // Recording starts now, from nothing: a change finished before this
    // subscription is never announced to it.
    SymbolSlot& slot = symbolSlot_(symbol);
    std::unique_lock<std::mutex> lk(slot.mu, std::defer_lock);
    if (!heldByThisThread(&slot.mu)) lk.lock();
    if (slot.asOfSubs.fetch_add(1, std::memory_order_acq_rel) == 0)
        slot.asOf.unannouncedTs = INT64_MAX;
    return id;
}

void OrderBookManager::unsubscribeAsOfChanges(const std::string& symbol, uint64_t id) const {
    {
        std::lock_guard<std::mutex> lk(asOfSubsMx_);
        auto it = asOfSubs_.find(symbol);
        if (it == asOfSubs_.end() || it->second.erase(id) == 0) return;
        if (it->second.empty()) asOfSubs_.erase(it);
        asOfSubCount_.fetch_sub(1, std::memory_order_release);
    }
    symbolSlot_(symbol).asOfSubs.fetch_sub(1, std::memory_order_acq_rel);
}

void OrderBookManager::announceAsOf_(const std::string& symbol,
                                     SymbolSlot* slotIn) const noexcept {
    // The common case: nobody listens, and nothing is locked.
    if (asOfSubCount_.load(std::memory_order_acquire) == 0) return;
    try {
        SymbolSlot& slot = slotIn ? *slotIn : symbolSlot_(symbol);
        // Nobody listens to THIS symbol: no lock either.
        if (slot.asOfSubs.load(std::memory_order_acquire) == 0) return;
        // Re-entered from a handler holding the lock: the outer call announces.
        if (heldByThisThread(&slot.mu)) return;
        int64_t ts = INT64_MAX;
        {
            std::scoped_lock lk(slot.mu);
            ts = slot.asOf.unannouncedTs;
            slot.asOf.unannouncedTs = INT64_MAX;
        }
        if (ts == INT64_MAX) return;
        std::vector<AsOfChangeFn> fns;
        {
            std::lock_guard<std::mutex> lk(asOfSubsMx_);
            auto it = asOfSubs_.find(symbol);
            if (it == asOfSubs_.end()) return;
            for (const auto& [id, fn] : it->second) fns.push_back(fn);
        }
        for (const auto& fn : fns) {
            try { fn(ts); } catch (...) {}
        }
    } catch (...) {
    }
}

DepthView OrderBookManager::depthViewAsOf_(const std::string& symbol, size_t levels,
                                           LadderView view, int64_t asOfNs,
                                           std::optional<uint64_t> knownThrough) const {
    if (!asOfOn_())
        throw std::logic_error("OrderBookManager: no as-of history is kept (setAsOfHistory)");

    SymbolSlot& slot = symbolSlot_(symbol);
    std::unique_lock<std::mutex> lk(slot.mu, std::defer_lock);
    if (!heldByThisThread(&slot.mu)) lk.lock();
    const AsOfJournal& j = slot.asOf;

    if (asOfNs < j.floorTs)
        throw std::out_of_range("OrderBookManager: as-of time " + std::to_string(asOfNs) +
                                " is older than the history kept for '" + symbol +
                                "' (floor " + std::to_string(j.floorTs) + ")");
    // ENC-1909: a change after the mark that the retention dropped can no
    // longer be taken back out.
    if (knownThrough && *knownThrough < j.entriesBase)
        throw std::out_of_range("OrderBookManager: the mark " + std::to_string(*knownThrough) +
                                " for '" + symbol + "' is older than the history kept (" +
                                std::to_string(j.entriesBase) + ")");

    // Undo every entry stamped later than T. prefixMax is non-decreasing, so
    // once it is <= T nothing earlier is later than T. The newest entry at or
    // before T (in arrival order) gives ob.meta.
    struct Undo { int64_t dSize = 0; int64_t dOrders = 0; };
    std::map<int64_t, Undo> undo[2][2];   // [side][aggregated] by ticks
    DepthView out;
    out.symbol = symbol;
    bool haveMeta = false;
    auto takeMeta = [&](const AsOfEntry& e) {
        out.seq = e.seq; out.epoch = e.epoch; out.lastChangeTsNs = e.lastChangeTsNs; haveMeta = true;
    };
    std::size_t i = j.entries.size();
    while (i > 0) {
        const AsOfEntry& e = j.entries[i - 1];
        auto takeBack = [&] {
            for (uint32_t c = 0; c < e.nChanges; ++c) {
                const AsOfChange& ch = j.changes[e.changeStart - j.changesBase + c];
                Undo& u = undo[ch.side == Side::Bid ? 0 : 1][ch.aggregated ? 1 : 0][ch.price.ticks];
                u.dSize += ch.dSize;
                u.dOrders += ch.dOrders;
            }
        };
        // A change applied but not yet stamped (IngressApplier stamps it just
        // after the mutation) has no event time yet: never read ahead of it.
        if (e.pending) { takeBack(); --i; continue; }
        // ENC-1909: a change the mark did not know, whatever its time.
        if (knownThrough && j.entriesBase + (i - 1) >= *knownThrough) {
            takeBack(); --i; continue;
        }
        if (e.prefixMax <= asOfNs) { if (!haveMeta) takeMeta(e); break; }
        if (e.ts > asOfNs) {
            takeBack();
        } else if (!haveMeta) {
            takeMeta(e);
        }
        --i;
    }
    if (!haveMeta) {
        out.seq = j.baseSeq; out.epoch = j.baseEpoch; out.lastChangeTsNs = j.baseLastChangeTsNs;
    }

    const OrderBook* b = findBook_(symbol);
    if (!b) return out;

    // One raw ladder as of T: the current top (levels + touched) levels, with
    // every touched level set to its current state minus the undone changes.
    // A level no undo touches is the same now and as of T, so the as-of top
    // `levels` lies within the current top `levels + touched`.
    auto ladderAsOf = [&](Side s, bool agg, size_t n, std::vector<LevelView>* outLevels) -> bool {
        const auto& u = undo[s == Side::Bid ? 0 : 1][agg ? 1 : 0];
        std::map<int64_t, LevelView> lv;
        int64_t count = static_cast<int64_t>(b->rawLevelCount(s, agg));
        if (outLevels) {
            const size_t want = (n > SIZE_MAX - u.size()) ? SIZE_MAX : n + u.size();
            b->forEachRawLevel(s, want, agg, [&](Price p, const OrderBook::RawLevel& l) {
                lv[p.ticks] = LevelView{p, l.size, l.orders};
            });
        }
        for (const auto& [ticks, d] : u) {
            const auto cur = b->rawLevel(s, Price{ticks}, agg);
            const int64_t size = static_cast<int64_t>(cur.size) - d.dSize;
            const int64_t ord  = static_cast<int64_t>(cur.orders) - d.dOrders;
            const bool was = cur.size > 0;
            const bool is  = size > 0;
            if (was && !is) --count;
            if (!was && is) ++count;
            if (outLevels) {
                if (is) lv[ticks] = LevelView{Price{ticks}, static_cast<uint64_t>(size),
                                              static_cast<uint32_t>(ord > 0 ? ord : 0)};
                else    lv.erase(ticks);
            }
        }
        if (outLevels) {
            // Best first: bids high to low, asks low to high.
            if (s == Side::Bid) {
                for (auto it = lv.rbegin(); it != lv.rend() && outLevels->size() < n; ++it)
                    outLevels->push_back(it->second);
            } else {
                for (auto it = lv.begin(); it != lv.end() && outLevels->size() < n; ++it)
                    outLevels->push_back(it->second);
            }
        }
        return count > 0;
    };

    // The view's fallback (OrderBook::forEachLevelView), judged as of T.
    for (Side s : {Side::Bid, Side::Ask}) {
        const bool perNonEmpty = ladderAsOf(s, false, 0, nullptr);
        const bool usePerOrder = (view == LadderView::PerOrder)
                                     ? perNonEmpty
                                     : !ladderAsOf(s, true, 0, nullptr);
        auto& dst = (s == Side::Bid) ? out.bids : out.asks;
        ladderAsOf(s, !usePerOrder, levels, &dst);
    }
    return out;
}

TopOfBook OrderBookManager::readTob_(const std::string& symbol, const OrderBook& b) const {
    TopOfBook t;
    if (auto p = b.bestBid()) {
        t.bid.present = true; t.bid.price = *p; t.bid.priceD = toDouble(symbol, *p);
        t.bid.size = b.bestBidSize();
    }
    if (auto p = b.bestAsk()) {
        t.ask.present = true; t.ask.price = *p; t.ask.priceD = toDouble(symbol, *p);
        t.ask.size = b.bestAskSize();
    }
    return t;
}

// before/after wrapper that computes level & TOB changes
template <typename Fn>
bool OrderBookManager::mutateWithDelta_(const std::string& symbol,
                                        const std::vector<std::pair<Side,Price>>& candidates,
                                        Fn&& mutator, TobChange* tobOut) {
    // M6: serialize the entire before/mutate/after window per symbol so two
    // strands mutating the same symbol cannot interleave their TOB probes,
    // level deltas, or pubSeq_ assignment. Held across maybePublishDelta_ as
    // well, which keeps pubSeq_ monotonic w.r.t. mutation order. Lock ordering
    // is symbolLock_ -> OrderBook::m_, so there is no deadlock with the book's
    // internal lock. A delta handler that re-enters a mutation of the same
    // symbol would self-deadlock here; it throws instead (review F3).
    SymbolSlot& slot = symbolSlot_(symbol);
    std::mutex& symMx = slot.mu;
    if (heldByThisThread(&symMx)) {
        throw std::logic_error("OrderBookManager: a subscribeDeltas handler for '" + symbol +
                               "' re-entered a mutation of the same symbol (its lock is held "
                               "across the delta publish)");
    }
    AsOfAnnouncer announce{*this, symbol, &slot};   // ENC-1909: after the lock below
    std::scoped_lock symLk(symMx);
    HeldSymbolLock held(&symMx);

    OrderBook& b = book(symbol);

    // Pre-TOB
    auto preBid = b.bestBid();
    uint64_t preBidSz = b.bestBidSize();
    auto preAsk = b.bestAsk();
    uint64_t preAskSz = b.bestAskSize();

    // Probes
    // ENC-1894: with as-of history on, each probe also holds both raw
    // ladders' level before the mutation, for the journal.
    const bool journalOn = asOfOn_();
    struct Probe { Side s; Price p; uint64_t before; OrderBook::RawLevel per, agg; };
    std::vector<Probe> probes; probes.reserve(candidates.size());
    auto addProbe = [&](Side s, Price p){
        for (const auto& pr : probes) if (pr.s==s && pr.p.ticks==p.ticks) return;
        Probe pr{s, p, b.levelSize(s,p), {}, {}};
        if (journalOn) std::tie(pr.per, pr.agg) = b.rawLevels(s, p);
        probes.push_back(pr);
    };
    for (auto& c : candidates) addProbe(c.first, c.second);

    // D3: the observed pre-TOB is the same read the delta logic uses.
    if (tobOut) {
        tobOut->pre = readTob_(symbol, b);
        tobOut->post = tobOut->pre;
    }

    // Mutate
    bool changed = mutator();
    if (!changed) return false;
    // F1: one sequence per changed mutation, under the symbol's lock.
    const uint64_t mutationSeq = ++slot.mutationSeq;
    if (tobOut) tobOut->mutationSeq = mutationSeq;

    // Post-TOB
    auto postBid = b.bestBid();
    uint64_t postBidSz = b.bestBidSize();
    auto postAsk = b.bestAsk();
    uint64_t postAskSz = b.bestAskSize();
    if (tobOut) tobOut->post = readTob_(symbol, b);

    // Level deltas
    std::vector<LevelDelta> levels;
    levels.reserve(probes.size());
    for (auto& pr : probes) {
        uint64_t after = b.levelSize(pr.s, pr.p);
        if (after != pr.before) levels.push_back(LevelDelta{ pr.s, pr.p, after });
    }

    // TOB deltas
    std::optional<std::pair<Price,uint64_t>> nbid, nask;
    const bool bidChanged = (preBid.has_value() != postBid.has_value()) ||
                            (preBid && postBid && (preBid->ticks != postBid->ticks || preBidSz != postBidSz));
    const bool askChanged = (preAsk.has_value() != postAsk.has_value()) ||
                            (preAsk && postAsk && (preAsk->ticks != postAsk->ticks || preAskSz != postAskSz));
    if (postBid && bidChanged) nbid = std::make_pair(*postBid, postBidSz);
    if (postAsk && askChanged) nask = std::make_pair(*postAsk, postAskSz);

    const uint64_t pubSeq = maybePublishDelta_(symbol, levels, nbid, nask);

    if (journalOn) {
        // Pending: IngressApplier stamps it with noteChangeTime() just after.
        std::vector<AsOfChange> changes;
        auto push = [&](Side s, Price p, bool agg, const OrderBook::RawLevel& a,
                        const OrderBook::RawLevel& now) {
            const int64_t ds = static_cast<int64_t>(now.size) - static_cast<int64_t>(a.size);
            const int64_t dn = static_cast<int64_t>(now.orders) - static_cast<int64_t>(a.orders);
            if (ds != 0 || dn != 0) changes.push_back(AsOfChange{p, ds, dn, s, agg});
        };
        for (const auto& pr : probes) {
            const auto now = b.rawLevels(pr.s, pr.p);
            push(pr.s, pr.p, false, pr.per, now.first);
            push(pr.s, pr.p, true, pr.agg, now.second);
        }
        MetaChange meta;
        if (pubSeq) meta.seq = pubSeq;
        journal_(slot, std::move(changes), 0, /*pending=*/true, meta);
    }
    return true;
}

// ---------- Adds ----------
// The levels an add can change: its own, and (ENC-1894) the level of a resting
// order with the same id, which OrderBook::addImpl cancels first. Without the
// second the published delta and the as-of journal would miss that level.
std::vector<std::pair<Side,Price>> OrderBookManager::addCandidates_(
        const std::string& symbol, const Order& o, FeedScope scope, bool idMissing) {
    std::vector<std::pair<Side,Price>> c{ {o.side, o.price} };
    if (!idMissing && o.id != 0) {
        Side s; Price p;
        if (book(symbol).locate(OrderKey{o.id, scope.feedId, scope.epoch, false}, s, p))
            c.emplace_back(s, p);
    }
    return c;
}

OrderKey OrderBookManager::onAddGetKey(const std::string& symbol, uint64_t id, Side side, double price, uint64_t size,
                                       uint64_t priority, FeedScope scope, bool idMissing,
                                       TobChange* tob) {
    if (gate_(symbol)) { metrics_.incDroppedStale(); return OrderKey{0,scope.feedId,scope.epoch,true}; }
    if (!validSide(side) || !validatePrice_(symbol, price) || !validateSize_(size)) { metrics_.incDroppedMalformed(); return {}; }
    metrics_.incAdds();

    Order o; o.id=id; o.side=side; o.price=toTicks(symbol,price); o.size=size; o.priority=priority;
    auto candidates = addCandidates_(symbol, o, scope, idMissing);
    OrderKey outKey{};
    mutateWithDelta_(symbol, candidates, [&]{
        outKey = book(symbol).applyAddGetKey(o, scope, idMissing);
        return true;
    }, tob);
    return outKey;
}

bool OrderBookManager::onAdd(const std::string& symbol, uint64_t id, Side side, double price, uint64_t size,
                             uint64_t priority, FeedScope scope, bool idMissing,
                             TobChange* tob) {
    if (gate_(symbol)) { metrics_.incDroppedStale(); return false; }
    if (!validSide(side) || !validatePrice_(symbol, price) || !validateSize_(size)) { metrics_.incDroppedMalformed(); return false; }
    metrics_.incAdds();

    Order o; o.id=id; o.side=side; o.price=toTicks(symbol,price); o.size=size; o.priority=priority;
    auto candidates = addCandidates_(symbol, o, scope, idMissing);
    return mutateWithDelta_(symbol, candidates, [&]{ return book(symbol).applyAdd(o, scope, idMissing); }, tob);
}

// ---------- Update/Delete/Priority ----------
bool OrderBookManager::onUpdate(const std::string& symbol, uint64_t id, FeedScope scope,
                                std::optional<double> newPrice, std::optional<uint64_t> newSize,
                                bool synthetic, TobChange* tob) {
    if (gate_(symbol)) { metrics_.incDroppedStale(); return false; }
    if (!newPrice && !newSize) { metrics_.incDroppedMalformed(); return false; }
    if (newPrice && !validatePrice_(symbol, *newPrice)) { metrics_.incDroppedMalformed(); return false; }
    if (newSize && !validateSize_(*newSize)) { metrics_.incDroppedMalformed(); return false; }
    metrics_.incUpdates();

    std::optional<Price> p; if (newPrice) p = toTicks(symbol, *newPrice);
    OrderKey key{ id, scope.feedId, scope.epoch, synthetic };

    Side oldSide; Price oldPrice;
    std::vector<std::pair<Side,Price>> candidates;
    if (book(symbol).locate(key, oldSide, oldPrice)) candidates.emplace_back(oldSide, oldPrice);
    if (newPrice) candidates.emplace_back(oldSide, toTicks(symbol, *newPrice));
    return mutateWithDelta_(symbol, candidates, [&]{ return book(symbol).applyUpdate(key, p, newSize); }, tob);
}

bool OrderBookManager::onUpdate(const std::string& symbol, const OrderKey& key,
                                std::optional<double> newPrice, std::optional<uint64_t> newSize,
                                TobChange* tob) {
    if (gate_(symbol)) { metrics_.incDroppedStale(); return false; }
    if (!newPrice && !newSize) { metrics_.incDroppedMalformed(); return false; }
    if (newPrice && !validatePrice_(symbol, *newPrice)) { metrics_.incDroppedMalformed(); return false; }
    if (newSize && !validateSize_(*newSize)) { metrics_.incDroppedMalformed(); return false; }
    metrics_.incUpdates();

    Side oldSide; Price oldPrice;
    std::vector<std::pair<Side,Price>> candidates;
    if (book(symbol).locate(key, oldSide, oldPrice)) candidates.emplace_back(oldSide, oldPrice);
    if (newPrice) candidates.emplace_back(oldSide, toTicks(symbol, *newPrice));

    std::optional<Price> p; if (newPrice) p = toTicks(symbol, *newPrice);
    return mutateWithDelta_(symbol, candidates, [&]{ return book(symbol).applyUpdate(key, p, newSize); }, tob);
}

bool OrderBookManager::onDelete(const std::string& symbol, uint64_t id, FeedScope scope, bool synthetic,
                                TobChange* tob) {
    if (gate_(symbol)) { metrics_.incDroppedStale(); return false; }
    metrics_.incDeletes();
    OrderKey key{ id, scope.feedId, scope.epoch, synthetic };

    Side s; Price p; std::vector<std::pair<Side,Price>> candidates;
    if (book(symbol).locate(key, s, p)) candidates.emplace_back(s, p);
    return mutateWithDelta_(symbol, candidates, [&]{ return book(symbol).applyDelete(key); }, tob);
}
bool OrderBookManager::onDelete(const std::string& symbol, const OrderKey& key, TobChange* tob) {
    if (gate_(symbol)) { metrics_.incDroppedStale(); return false; }
    metrics_.incDeletes();
    Side s; Price p; std::vector<std::pair<Side,Price>> candidates;
    if (book(symbol).locate(key, s, p)) candidates.emplace_back(s, p);
    return mutateWithDelta_(symbol, candidates, [&]{ return book(symbol).applyDelete(key); }, tob);
}

bool OrderBookManager::onPriority(const std::string& symbol, uint64_t id, FeedScope scope, uint64_t newPriority, bool synthetic,
                                  TobChange* tob) {
    if (gate_(symbol)) { metrics_.incDroppedStale(); return false; }
    metrics_.incPriorities();
    OrderKey key{ id, scope.feedId, scope.epoch, synthetic };
    return mutateWithDelta_(symbol, {}, [&]{ return book(symbol).applyPriority(key, newPriority); }, tob);
}
bool OrderBookManager::onPriority(const std::string& symbol, const OrderKey& key, uint64_t newPriority,
                                  TobChange* tob) {
    if (gate_(symbol)) { metrics_.incDroppedStale(); return false; }
    metrics_.incPriorities();
    return mutateWithDelta_(symbol, {}, [&]{ return book(symbol).applyPriority(key, newPriority); }, tob);
}

// ---------- Venue-key wrappers ----------
bool OrderBookManager::onAddWithVenueKey(const std::string& symbol, const std::string& venueKey,
                                         uint64_t id, Side side, double price, uint64_t size,
                                         uint64_t priority, FeedScope scope, bool idMissing) {
    // Validation and metrics are handled inside onAddGetKey — don't duplicate.
    auto k = onAddGetKey(symbol, id, side, price, size, priority, scope, idMissing);
    if (k.id == 0 && k.feedId == 0 && k.epoch == 0) return false; // rejected
    resolverPut(symbol, venueKey, k);
    return true;
}
bool OrderBookManager::onUpdateByVenueKey(const std::string& symbol, const std::string& venueKey,
                                          std::optional<double> newPrice, std::optional<uint64_t> newSize) {
    if (gate_(symbol)) { metrics_.incDroppedStale(); return false; }
    auto k = resolverGet(symbol, venueKey); if (!k) { metrics_.incDroppedMalformed(); return false; }
    return onUpdate(symbol, *k, newPrice, newSize);
}
bool OrderBookManager::onDeleteByVenueKey(const std::string& symbol, const std::string& venueKey) {
    if (gate_(symbol)) { metrics_.incDroppedStale(); return false; }
    auto k = resolverGet(symbol, venueKey); if (!k) { metrics_.incDroppedMalformed(); return false; }
    return onDelete(symbol, *k);
}

// ---------- Trades ----------
bool OrderBookManager::onTrade(const std::string& symbol, double tradePrice, uint64_t size, Aggressor aggr,
                               TobChange* tob) {
    if (gate_(symbol)) { metrics_.incDroppedStale(); return false; }
    if (!validatePrice_(symbol, tradePrice) || !validateSize_(size)) { metrics_.incDroppedMalformed(); return false; }
    metrics_.incEvents();

    Price tp = toTicks(symbol, tradePrice);
    OrderBook& b = book(symbol);
    std::vector<std::pair<Side,Price>> candidates;
    if (b.levelSize(Side::Bid, tp) > 0) candidates.emplace_back(Side::Bid, tp);
    if (b.levelSize(Side::Ask, tp) > 0) candidates.emplace_back(Side::Ask, tp);
    return mutateWithDelta_(symbol, candidates, [&]{ return b.applyTrade(tp, size, aggr); }, tob);
}

// ---------- Snapshots / summaries ----------
void OrderBookManager::onSnapshotPerOrder(const std::string& symbol, const std::vector<Order>& tickOrders,
                                          std::optional<uint64_t> snapshotSeq) {
    // ENC-1894: serialized with the symbol's mutations, and journalled as the
    // level changes the replacement made (untimed: the last stamped time).
    std::mutex& symMx = symbolSlot_(symbol).mu;
    if (heldByThisThread(&symMx))
        throw std::logic_error("OrderBookManager: a subscribeDeltas handler for '" + symbol +
                               "' re-entered a snapshot of the same symbol");
    AsOfAnnouncer announce{*this, symbol};   // ENC-1909: after the lock below
    std::scoped_lock symLk(symMx);
    HeldSymbolLock held(&symMx);
    RawBook before;
    if (asOfOn_()) before = captureRaw_(book(symbol));
    book(symbol).applySnapshotPerOrder(tickOrders);
    {
        std::lock_guard<std::mutex> lk(feedMx_);
        auto& st = feed_[symbol];
        st.stale = false;
        if (snapshotSeq) st.lastSeq = *snapshotSeq;
    }
    metrics_.incSnapshots();

    auto bb = book(symbol).bestBid(); uint64_t bbs = book(symbol).bestBidSize();
    auto ba = book(symbol).bestAsk(); uint64_t bas = book(symbol).bestAskSize();
    std::optional<std::pair<Price,uint64_t>> nbid = bb ? std::make_pair(*bb,bbs) : std::optional<std::pair<Price,uint64_t>>{};
    std::optional<std::pair<Price,uint64_t>> nask = ba ? std::make_pair(*ba,bas) : std::optional<std::pair<Price,uint64_t>>{};
    const uint64_t pubSeq = maybePublishDelta_(symbol, {}, nbid, nask);
    journalReplace_(symbol, before, pubSeq);
}
void OrderBookManager::onSnapshotAggregated(const std::string& symbol, const std::vector<LevelSnapshotEntryD>& levelsD,
                                            std::optional<uint64_t> snapshotSeq) {
    std::vector<LevelSnapshotEntry> levels; levels.reserve(levelsD.size());
    for (const auto& e : levelsD) levels.push_back(LevelSnapshotEntry{ e.side, toTicks(symbol, e.price), e.totalSize, e.orderCount });
    // ENC-1894: as onSnapshotPerOrder.
    std::mutex& symMx = symbolSlot_(symbol).mu;
    if (heldByThisThread(&symMx))
        throw std::logic_error("OrderBookManager: a subscribeDeltas handler for '" + symbol +
                               "' re-entered a snapshot of the same symbol");
    AsOfAnnouncer announce{*this, symbol};   // ENC-1909: after the lock below
    std::scoped_lock symLk(symMx);
    HeldSymbolLock held(&symMx);
    RawBook before;
    if (asOfOn_()) before = captureRaw_(book(symbol));
    book(symbol).applySnapshotAggregated(levels);
    {
        std::lock_guard<std::mutex> lk(feedMx_);
        auto& st = feed_[symbol]; st.stale = false; if (snapshotSeq) st.lastSeq = *snapshotSeq;
    }
    metrics_.incSnapshots();

    auto bb = book(symbol).bestBid(); uint64_t bbs = book(symbol).bestBidSize();
    auto ba = book(symbol).bestAsk(); uint64_t bas = book(symbol).bestAskSize();
    std::optional<std::pair<Price,uint64_t>> nbid = bb ? std::make_pair(*bb,bbs) : std::optional<std::pair<Price,uint64_t>>{};
    std::optional<std::pair<Price,uint64_t>> nask = ba ? std::make_pair(*ba,bas) : std::optional<std::pair<Price,uint64_t>>{};
    const uint64_t pubSeq = maybePublishDelta_(symbol, {}, nbid, nask);
    journalReplace_(symbol, before, pubSeq);
}
bool OrderBookManager::onLevelSummary(const std::string& symbol, Side side, double price, uint64_t totalSize,
                                      std::optional<uint32_t> orderCount, TobChange* tob) {
    if (gate_(symbol)) { metrics_.incDroppedStale(); return false; }
    if (!validSide(side) || !validatePrice_(symbol, price)) { metrics_.incDroppedMalformed(); return false; }
    metrics_.incSummaries();

    Price p = toTicks(symbol, price);
    auto candidates = std::vector<std::pair<Side,Price>>{ {side,p} };
    return mutateWithDelta_(symbol, candidates, [&]{ return book(symbol).applyLevelSummary(side, p, totalSize, orderCount); }, tob);
}

// ---------- Queries ----------
std::optional<double> OrderBookManager::bestBid(const std::string& symbol) const {
    const OrderBook* b = findBook_(symbol);
    if (!b) return std::nullopt;
    auto p = b->bestBid(); if (!p) return std::nullopt; return toDouble(symbol, *p);
}
std::optional<double> OrderBookManager::bestAsk(const std::string& symbol) const {
    const OrderBook* b = findBook_(symbol);
    if (!b) return std::nullopt;
    auto p = b->bestAsk(); if (!p) return std::nullopt; return toDouble(symbol, *p);
}
uint64_t OrderBookManager::bestBidSize(const std::string& symbol) const {
    const OrderBook* b = findBook_(symbol);
    return b ? b->bestBidSize() : 0;
}
uint64_t OrderBookManager::bestAskSize(const std::string& symbol) const {
    const OrderBook* b = findBook_(symbol);
    return b ? b->bestAskSize() : 0;
}
TopOfBook OrderBookManager::topOfBook(const std::string& symbol) const {
    const OrderBook* b = findBook_(symbol);
    if (!b) return TopOfBook{};
    std::mutex& symMx = symbolLock_(symbol);
    // From a subscribeDeltas handler of this symbol the lock is already held
    // by this thread (review F3): read under it rather than re-locking.
    if (heldByThisThread(&symMx)) return readTob_(symbol, *b);
    std::scoped_lock symLk(symMx);
    return readTob_(symbol, *b);
}
TobChange OrderBookManager::tobNow(const std::string& symbol) const {
    TobChange t;
    SymbolSlot& slot = symbolSlot_(symbol);
    const OrderBook* b = findBook_(symbol);
    auto read = [&] {
        if (b) t.pre = readTob_(symbol, *b);
        t.post = t.pre;
        t.mutationSeq = slot.mutationSeq;
    };
    if (heldByThisThread(&slot.mu)) { read(); return t; }   // from a delta handler (F3)
    std::scoped_lock symLk(slot.mu);
    read();
    return t;
}
void OrderBookManager::depthN(const std::string& symbol, size_t n,
                              std::vector<std::pair<double,uint64_t>>& bids,
                              std::vector<std::pair<double,uint64_t>>& asks) const {
    bids.clear(); asks.clear();
    const OrderBook* b = findBook_(symbol);
    if (!b) return;
    b->forEachLevel(Side::Bid, n, [&](Price p, uint64_t sz){ bids.emplace_back(toDouble(symbol, p), sz); });
    b->forEachLevel(Side::Ask, n, [&](Price p, uint64_t sz){ asks.emplace_back(toDouble(symbol, p), sz); });
}

// ---------- Snapshot builder ----------
DepthSnapshot OrderBookManager::buildSnapshot(const std::string& symbol, size_t levels) const {
    DepthSnapshot snap;
    snap.symbol = symbol;
    {
        std::lock_guard<std::mutex> lk(feedMx_);
        auto it = feed_.find(symbol);
        snap.epoch = (it == feed_.end()) ? 0 : it->second.epoch;
    }
    {
        std::lock_guard<std::mutex> lk(subsMx_);
        snap.seq = pubSeq_.count(symbol) ? pubSeq_.at(symbol) : 0;
    }

    const OrderBook* b = findBook_(symbol);
    if (b) {
        b->forEachLevel(Side::Bid, levels, [&](Price p, uint64_t sz){ snap.bids.emplace_back(p, sz); });
        b->forEachLevel(Side::Ask, levels, [&](Price p, uint64_t sz){ snap.asks.emplace_back(p, sz); });
    }
    return snap;
}

DepthView OrderBookManager::buildDepthView(const std::string& symbol, size_t levels,
                                           LadderView view) const {
    DepthView out;
    out.symbol = symbol;
    {
        std::lock_guard<std::mutex> lk(feedMx_);
        auto it = feed_.find(symbol);
        out.epoch = (it == feed_.end()) ? 0 : it->second.epoch;
        out.lastChangeTsNs = (it == feed_.end()) ? 0 : it->second.lastChangeTsNs;
    }
    {
        std::lock_guard<std::mutex> lk(subsMx_);
        auto it = pubSeq_.find(symbol);
        out.seq = (it == pubSeq_.end()) ? 0 : it->second;
    }

    const OrderBook* b = findBook_(symbol);
    if (b) {
        b->forEachLevelView(Side::Bid, levels, view, [&](const LevelView& l){ out.bids.push_back(l); });
        b->forEachLevelView(Side::Ask, levels, view, [&](const LevelView& l){ out.asks.push_back(l); });
    }
    return out;
}

// ---------- Admin / Observability ----------
MetricsSnapshot OrderBookManager::getStats() const { return metrics_.snapshot(); }

bool OrderBookManager::assertInvariants(const std::string& symbol, std::string* whyNot) const {
    const OrderBook* b = findBook_(symbol);
    if (!b) { if (whyNot) *whyNot = "book not found"; return false; }
    return b->checkInvariants(whyNot);
}

std::string OrderBookManager::dumpLadder(const std::string& symbol, size_t maxLevelsPerSide) const {
    std::ostringstream oss;
    oss << "=== DUMP " << symbol << " ===\n";
    {
        std::lock_guard<std::mutex> lk(feedMx_);
        auto it = feed_.find(symbol);
        if (it != feed_.end())
            oss << "epoch=" << it->second.epoch << " stale=" << (it->second.stale ? "true":"false")
                << " feedSeq=" << it->second.lastSeq << "\n";
    }

    const OrderBook* b = findBook_(symbol);

    // Bids
    oss << "[BIDS]\n";
    size_t count = 0;
    if (b) b->forEachLevel(Side::Bid, maxLevelsPerSide, [&](Price p, uint64_t sz){
        oss << std::fixed << std::setprecision(10)
            << "  " << std::setw(12) << toDouble(symbol, p) << "  x " << sz << "\n";
        ++count;
    });
    if (count == 0) oss << "  (empty)\n";

    // Asks
    oss << "[ASKS]\n"; count = 0;
    if (b) b->forEachLevel(Side::Ask, maxLevelsPerSide, [&](Price p, uint64_t sz){
        oss << std::fixed << std::setprecision(10)
            << "  " << std::setw(12) << toDouble(symbol, p) << "  x " << sz << "\n";
        ++count;
    });
    if (count == 0) oss << "  (empty)\n";

    return oss.str();
}

} // namespace krn
