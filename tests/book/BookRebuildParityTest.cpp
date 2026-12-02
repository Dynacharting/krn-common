// ENC-1757 (chart fill SPEC specs/2026-12-01-chart-fill/SPEC.md D-u, D-p): the
// market book plugin rebuilds its book from raw MBO, never a snapshot.
//
// THE ACCEPTANCE. A book started mid-session, with its declared warm-up
// replayed, produces book readings identical to one that ran from the session
// start, over the same data.
//
// THE DATA. Three weeks of one symbol's `book_events` rows, generated in the
// shape the NVDA XNAS.ITCH files have once ingested (measured 2026-12-02 over
// 2026-10-16..27): each Monday opens with a plain Clear; every other day has
// no Clear (its vendor opening block went to `book_snapshots`, and equals the
// book carried over from the day before), so orders rest across days. Every
// message is a real venue shape: Add, partial cancel (Update), price modify,
// Delete, replace (Delete + Add), an execution (T + F + the removal row) and a
// hidden print (a lone T).
//
// THE TWO BOOKS. Each is the plugin's real replay path: RecordAdapter ->
// IngressApplier -> OrderBookManager, read through the `ob` provider the
// connector registers (makeBookProvider), over many `ob.*` keys (top of book,
// levels, per-price depth for the heat map, cumulative, imbalance, VWAP,
// ranges, the aggregated view, and meta: seq, epoch, level counts, last change).
//
//   reference  replays from the stream's first row, the session-opening Clear
//   warm       replays from (region start - the declared warm-up span), which
//              lands mid-week, mid-day, holding none of the resting orders
//
// From the region start on, after every message, every key must be equal
// (NaN only where both are NaN). Before the warm book passes a Clear every key
// must be NaN (no data), never a partial book.

#include "krn/book/OrderBookManager.hpp"
#include "krn/engine/SymbolTable.hpp"
#include "krn/feed/IngressApplier.hpp"
#include "krn/feed/RecordAdapter.hpp"
#include "krn/market/BookProvider.hpp"
#include "krn/market/MarketConfig.hpp"

#include <gtest/gtest.h>

#include <cmath>
#include <cstdint>
#include <cstring>
#include <map>
#include <memory>
#include <optional>
#include <random>
#include <stdexcept>
#include <string>
#include <vector>

using namespace krn;
using namespace krn::feed;

namespace {

constexpr int64_t kSec  = 1'000'000'000LL;
constexpr int64_t kHour = 3600 * kSec;
constexpr int64_t kDay  = 24 * kHour;
// Monday 2026-11-02T00:00:00Z.
constexpr int64_t kWeek0 = 1'793'577'600LL * kSec;
const std::string kSym = "NVDA";

// ---------------------------------------------------------------------------
// The stream: messages of `book_events` rows.
// ---------------------------------------------------------------------------
struct Message {
    int64_t                ts = 0;
    std::vector<MboRecord> rows;
    bool                   clear = false;
    // Orders resting after this message that were added on an earlier day
    // (the carry-over a mid-week start cannot know about).
    std::size_t            carried = 0;
};

int64_t fixedOf(int64_t cents) { return cents * (kRecordPriceScale / 100); }

class Stream {
public:
    explicit Stream(uint32_t seed) : rng_(seed) {}

    std::vector<Message> build(int weeks, int msgsPerDay) {
        for (int w = 0; w < weeks; ++w) {
            for (int d = 0; d < 7; ++d) {
                const int64_t day = kWeek0 + (w * 7 + d) * kDay;
                if (d == 0) clear(day + 7 * kHour + 4 * 60 * kSec, uint32_t(w + 1));
                if (d >= 5) continue;   // no trading at the weekend
                const int64_t open = day + 8 * kHour, close = day + 22 * kHour;
                const int64_t step = (close - open) / msgsPerDay;
                for (int i = 0; i < msgsPerDay; ++i)
                    message(open + i * step + int64_t(rng_() % uint64_t(step / 2)), day);
            }
        }
        return std::move(out_);
    }

private:
    struct Resting { RecordSide side; int64_t cents; uint64_t size; int64_t addedDay; };

    MboRecord rec(RecordBookAction a, int64_t ts, uint64_t id, RecordSide side,
                  int64_t cents, uint64_t size) {
        MboRecord r;
        r.tsEventNs = ts; r.providerSeq = seq_; r.symbolId = 1;
        r.action = a; r.side = side; r.orderId = id; r.size = size;
        r.price = cents == 0 ? kRecordNoPrice : fixedOf(cents);
        return r;
    }

    void push(Message m, int64_t day) {
        ++seq_;
        std::size_t carried = 0;
        for (const auto& [id, o] : book_) if (o.addedDay < day) ++carried;
        m.carried = carried;
        out_.push_back(std::move(m));
    }

    void clear(int64_t ts, uint32_t epoch) {
        Message m;
        m.ts = ts; m.clear = true;
        MboRecord r = rec(RecordBookAction::Clear, ts, 0, RecordSide::None, 0, 0);
        r.epoch = epoch;
        m.rows.push_back(r);
        book_.clear();
        push(std::move(m), ts - ts % kDay);
    }

    std::optional<uint64_t> pick() {
        if (book_.empty()) return std::nullopt;
        auto it = book_.begin();
        std::advance(it, long(rng_() % book_.size()));
        return it->first;
    }

    // The best resting order on `side`, as an execution would hit it.
    std::optional<uint64_t> best(RecordSide side) {
        std::optional<uint64_t> id;
        int64_t px = 0;
        for (const auto& [oid, o] : book_) {
            if (o.side != side) continue;
            const bool better = side == RecordSide::Bid ? o.cents > px : (px == 0 || o.cents < px);
            if (!id || better) { id = oid; px = o.cents; }
        }
        return id;
    }

    void add(Message& m, int64_t day) {
        const RecordSide side = rng_() % 2 ? RecordSide::Bid : RecordSide::Ask;
        const int64_t off = 1 + int64_t(rng_() % 25);
        int64_t cents = side == RecordSide::Bid ? mid_ - off : mid_ + off;
        // One add in ten rests at a whole-dollar wall below/above the market
        // (what a depth heat map shows, and what `ob.at.*` keys address).
        if (rng_() % 10 == 0) cents = side == RecordSide::Bid ? 17'900 : 18'100;
        const uint64_t size = 1 + rng_() % 500;
        const uint64_t id = nextId_++;
        m.rows.push_back(rec(RecordBookAction::Add, m.ts, id, side, cents, size));
        book_[id] = {side, cents, size, day};
    }

    void message(int64_t ts, int64_t day) {
        Message m;
        m.ts = ts;
        if (rng_() % 50 == 0) mid_ += int64_t(rng_() % 7) - 3;   // drift
        const unsigned roll = unsigned(rng_() % 100);
        if (roll < 40 || book_.size() < 20) {
            add(m, day);
        } else if (roll < 52) {                                   // partial cancel
            const uint64_t id = *pick();
            auto& o = book_[id];
            if (o.size > 1) {
                o.size -= 1 + rng_() % (o.size - 1);
                m.rows.push_back(rec(RecordBookAction::Update, ts, id, o.side, 0, o.size));
            } else {
                m.rows.push_back(rec(RecordBookAction::Delete, ts, id, o.side, o.cents, o.size));
                book_.erase(id);
            }
        } else if (roll < 58) {                                   // price modify
            const uint64_t id = *pick();
            auto& o = book_[id];
            o.cents += o.side == RecordSide::Bid ? -1 : 1;
            m.rows.push_back(rec(RecordBookAction::Update, ts, id, o.side, o.cents, o.size));
        } else if (roll < 74) {                                   // delete
            const uint64_t id = *pick();
            // Every seventh order is a long-lived one: it rests until a Clear.
            if (id % 7 == 0) { add(m, day); }
            else {
                const auto o = book_[id];
                m.rows.push_back(rec(RecordBookAction::Delete, ts, id, o.side, o.cents, o.size));
                book_.erase(id);
            }
        } else if (roll < 80) {                                   // replace
            const uint64_t id = *pick();
            const auto o = book_[id];
            m.rows.push_back(rec(RecordBookAction::Delete, ts, id, o.side, o.cents, o.size));
            book_.erase(id);
            const uint64_t nid = nextId_++;
            const int64_t cents = o.cents + (o.side == RecordSide::Bid ? 1 : -1);
            m.rows.push_back(rec(RecordBookAction::Add, ts, nid, o.side, cents, o.size));
            book_[nid] = {o.side, cents, o.size, day};
        } else if (roll < 95) {                                   // execution
            const RecordSide side = rng_() % 2 ? RecordSide::Bid : RecordSide::Ask;
            const auto id = best(side);
            if (!id) { add(m, day); }
            else {
                auto& o = book_[*id];
                const uint64_t qty = 1 + rng_() % o.size;
                MboRecord t = rec(RecordBookAction::Trade, ts, 0, side, o.cents, qty);
                t.aggressor = side == RecordSide::Bid ? Aggressor::Sell : Aggressor::Buy;
                MboRecord f = t;
                f.orderId = *id;
                MboRecord removal = qty == o.size
                    ? rec(RecordBookAction::Delete, ts, *id, side, o.cents, o.size)
                    : rec(RecordBookAction::Update, ts, *id, side, 0, o.size - qty);
                // The store does not order a message's rows: removal first.
                m.rows.push_back(removal);
                m.rows.push_back(f);
                m.rows.push_back(t);
                if (qty == o.size) book_.erase(*id); else o.size -= qty;
            }
        } else {                                                  // hidden print
            MboRecord t = rec(RecordBookAction::Trade, ts, 0, RecordSide::None, mid_, 1 + rng_() % 100);
            t.aggressor = Aggressor::Buy;
            m.rows.push_back(t);
        }
        push(std::move(m), day);
    }

    std::mt19937_64                rng_;
    std::map<uint64_t, Resting>    book_;
    std::vector<Message>           out_;
    uint64_t                       nextId_ = 1;
    uint64_t                       seq_    = 1;
    int64_t                        mid_    = 18'000;   // $180.00
};

// ---------------------------------------------------------------------------
// One replay of the plugin's book, read through its `ob` provider.
// ---------------------------------------------------------------------------
const std::vector<std::string>& keys() {
    static const std::vector<std::string> k = {
        "ob.best.bid.price", "ob.best.bid.size", "ob.best.ask.price", "ob.best.ask.size",
        "ob.spread", "ob.mid",
        "ob.level.bid.1.price", "ob.level.bid.3.size", "ob.level.bid.5.orders",
        "ob.level.ask.2.price", "ob.level.ask.4.size", "ob.level.ask.5.notional",
        "ob.at.bid.179.size", "ob.at.ask.181.size", "ob.at.bid.179.orders",
        "ob.cum.bid.levels.10.size", "ob.cum.ask.levels.10.notional",
        "ob.imbalance.levels.1-10", "ob.vwap.bid.levels.1-10", "ob.vwap.ask.levels.1-10",
        "ob.range.bid.levels.1-5.sum.size", "ob.range.ask.levels.1-5.count",
        "ob.range.bid.price.179-180.sum.size",
        "ob.best.bid.price.agg", "ob.level.ask.3.size.agg",
        "ob.meta.seq", "ob.meta.epoch", "ob.meta.levels.bid", "ob.meta.levels.ask",
        "ob.meta.last_change_ms", "ob.meta.is_stale",
    };
    return k;
}

struct Replay {
    std::shared_ptr<OrderBookManager> books = std::make_shared<OrderBookManager>();
    IngressApplier                    applier{nullptr, books.get()};
    krn::data::SymbolTable            symbols;
    std::unique_ptr<RecordAdapter>    adapter;
    market::BookProvider              reader = market::makeBookProvider(books);

    Replay() {
        symbols.intern(kSym);
        adapter = std::make_unique<RecordAdapter>(applier, symbols);
    }
    void apply(const Message& m) {
        for (const auto& r : m.rows) adapter->onMbo(r);
        adapter->flush();
    }
    std::vector<double> read() const {
        std::vector<double> v;
        for (const auto& k : keys()) v.push_back(reader.get(kSym, k));
        return v;
    }
};

bool same(double a, double b) {
    return (std::isnan(a) && std::isnan(b)) || std::memcmp(&a, &b, sizeof a) == 0;
}

std::size_t firstAtOrAfter(const std::vector<Message>& s, int64_t ts) {
    std::size_t i = 0;
    while (i < s.size() && s[i].ts < ts) ++i;
    return i;
}

struct Outcome {
    std::size_t compared   = 0;   // messages compared from the region start on
    std::size_t noDataMsgs = 0;   // warm messages read before its first Clear
    std::size_t finite     = 0;   // finite readings among those compared
    std::vector<std::size_t> finitePerKey = std::vector<std::size_t>(keys().size(), 0);
};

// Replays the reference from the stream's start and the warm book from
// `regionTs - warmupNs`, and checks the acceptance from `regionTs` on. A
// region the warm-up does not reach a Clear for is answered as no data until
// the next Clear, then equal.
Outcome checkRegion(const std::vector<Message>& s, int64_t regionTs, int64_t warmupNs) {
    Outcome out;
    const std::size_t region = firstAtOrAfter(s, regionTs);
    const std::size_t warm0  = firstAtOrAfter(s, regionTs - warmupNs);
    EXPECT_GT(region, warm0) << "the warm-up must hold some data";
    EXPECT_GT(warm0, 0u) << "the warm book must start mid-stream, not with the reference";

    Replay ref, warm;
    bool warmAnchored = false;
    for (std::size_t i = 0; i < s.size(); ++i) {
        ref.apply(s[i]);
        if (i < warm0) continue;
        warm.apply(s[i]);
        warmAnchored = warmAnchored || s[i].clear;
        const auto w = warm.read();
        if (!warmAnchored) {
            ++out.noDataMsgs;
            for (std::size_t k = 0; k < w.size(); ++k)
                if (!std::isnan(w[k])) {
                    ADD_FAILURE() << "message " << i << ": " << keys()[k]
                                  << " read " << w[k] << " before the warm book's first Clear";
                    return out;
                }
            continue;
        }
        if (i < region) continue;
        const auto r = ref.read();
        ++out.compared;
        for (std::size_t k = 0; k < r.size(); ++k) {
            if (!std::isnan(r[k])) { ++out.finite; ++out.finitePerKey[k]; }
            if (!same(r[k], w[k])) {
                ADD_FAILURE() << "message " << i << " (" << (s[i].ts - kWeek0) / kHour
                              << " h into the stream): " << keys()[k] << " reference "
                              << r[k] << " warm " << w[k];
                return out;
            }
        }
    }
    return out;
}

int64_t declaredWarmupNs() {
    return int64_t(market::MarketConfig{}.bookWarmupHours) * kHour;
}

} // namespace

// The acceptance, with the plugin's declared warm-up, at region starts across
// the week: mid-day, the session open, the weekend, and the worst case, just
// before a Monday's Clear (the warm-up must reach back to the previous one).
TEST(BookRebuildParityTest, DeclaredWarmupMatchesTheBookFromTheSessionStart) {
    for (uint32_t seed : {1u, 7u, 1757u}) {
        SCOPED_TRACE("seed " + std::to_string(seed));
        const auto s = Stream(seed).build(4, 200);
        const int64_t w1 = kWeek0 + 14 * kDay, w2 = kWeek0 + 21 * kDay;
        for (int64_t regionTs : {w1 + 2 * kDay + 10 * kHour + 30 * 60 * kSec,   // Wed 10:30
                                 w1 + 4 * kDay + 8 * kHour,                     // Fri open
                                 w1 + 5 * kDay + 12 * kHour,                    // Sat
                                 w2 + 7 * kHour,                                // Mon, before its Clear
                                 w2 + 3 * kDay + 15 * kHour}) {                 // Thu 15:00
            SCOPED_TRACE("region at " + std::to_string((regionTs - kWeek0) / kHour) + " h");
            const std::size_t at = firstAtOrAfter(s, regionTs);
            ASSERT_LT(at, s.size());
            // Not vacuous: the book at the region start holds orders added on an
            // earlier day, which a replay begun that day would never see (unless
            // the region's first message is itself a Monday's Clear).
            if (!s[at].clear) {
                EXPECT_GT(s[at].carried, 0u);
            }
            const Outcome o = checkRegion(s, regionTs, declaredWarmupNs());
            if (::testing::Test::HasFailure()) return;
            EXPECT_GT(o.compared, 100u);
            EXPECT_GT(o.finite, o.compared * keys().size() / 2) << "most readings are real values";
            for (std::size_t k = 0; k < keys().size(); ++k)
                EXPECT_GT(o.finitePerKey[k], 0u) << keys()[k] << " never read a value";
        }
    }
}

// A warm-up that reaches no Clear reads as no data, never a partial book, and
// is exact again from the next Clear on (SPEC D-p: no data is no data).
TEST(BookRebuildParityTest, WarmupWithNoClearReadsAsNoData) {
    const auto s = Stream(42).build(3, 300);
    const int64_t w1 = kWeek0 + 7 * kDay;
    const int64_t regionTs = w1 + 3 * kDay + 12 * kHour;   // Thu 12:00
    const Outcome o = checkRegion(s, regionTs, 48 * kHour);
    EXPECT_GT(o.noDataMsgs, 300u) << "Tue 12:00 to the next Monday's Clear";
    EXPECT_GT(o.compared, 100u);
    // Equal because both read real values, not because both read nothing.
    EXPECT_GT(o.finite, o.compared * keys().size() / 2);
}

// Positive control: the comparison can see a wrong book. Read UNGATED (the
// manager's raw ladder), a book started mid-week differs from the reference
// before its first Clear: it is missing the resting orders it never saw.
TEST(BookRebuildParityTest, ControlAMidWeekBookIsWrongBeforeItsClear) {
    const auto s = Stream(1).build(2, 300);
    const std::size_t warm0 = firstAtOrAfter(s, kWeek0 + 2 * kDay + 10 * kHour);
    Replay ref, warm;
    std::size_t differ = 0;
    for (std::size_t i = 0; i < s.size(); ++i) {
        ref.apply(s[i]);
        if (i < warm0) continue;
        if (s[i].clear) break;
        warm.apply(s[i]);
        const auto a = ref.books->buildDepthView(kSym, 1000, LadderView::PerOrder);
        const auto b = warm.books->buildDepthView(kSym, 1000, LadderView::PerOrder);
        std::size_t ao = 0, bo = 0;
        for (const auto& l : a.bids) ao += l.orders;
        for (const auto& l : b.bids) bo += l.orders;
        if (ao != bo) ++differ;
        EXPECT_FALSE(warm.books->bookReadable(kSym));
        EXPECT_TRUE(ref.books->bookReadable(kSym));
    }
    EXPECT_GT(differ, 0u);
}

// The live paths never require the anchor: a book fed without the record
// adapter is readable from its first event, exactly as before.
TEST(BookRebuildParityTest, LiveBookNeedsNoClear) {
    auto books = std::make_shared<OrderBookManager>();
    IngressApplier applier{nullptr, books.get()};
    std::vector<FeedEvent> f{ObAddEvent{kSym, 7, Side::Bid, 180.00, 100, 0,
                                        std::nullopt, 0, std::nullopt}};
    applier.apply(f);
    const auto reader = market::makeBookProvider(books);
    EXPECT_TRUE(books->bookReadable(kSym));
    EXPECT_DOUBLE_EQ(reader.get(kSym, "ob.best.bid.price"), 180.00);
}

// An untimed Clear leaves no earlier change time behind (it would depend on
// where the replay began), and a delta handler that clears its own symbol
// throws instead of deadlocking, as every other mutator does.
TEST(BookRebuildParityTest, ClearEdgeCases) {
    OrderBookManager books;
    books.onAdd(kSym, 7, Side::Bid, 180.00, 100, 0);
    books.noteChangeTime(kSym, 123'456'789);
    books.onClear(kSym, 3, 0);
    EXPECT_EQ(books.getFeedState(kSym).lastChangeTsNs, 0u);
    EXPECT_EQ(books.getFeedState(kSym).epoch, 3u);

    bool threw = false;
    books.subscribeDeltas(kSym, [&](const BookDelta&) {
        try { books.onClear(kSym, 4, 1); } catch (const std::logic_error&) { threw = true; }
    });
    books.onAdd(kSym, 8, Side::Bid, 180.00, 100, 0);
    EXPECT_TRUE(threw);
}
