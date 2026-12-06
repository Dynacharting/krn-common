// ENC-1768 (chart fill SPEC specs/2026-12-01-chart-fill/SPEC.md D-i, §2.4
// item 4): RecordAdapter, stored L1 records -> FeedEvents -> IngressApplier.
//
// THE ACCEPTANCE IS LIVE = REPLAY. One script of venue events is driven down
// two paths into two independent rigs (OrderBookManager + pool-less
// Dispatcher + flow observer, all real):
//
//   live    the event as ITCH JSON -> ItchAdapter -> IngressApplier::apply
//   replay  the event as the book_events rows krn-data stores for it ->
//           RecordAdapter::onMbo -> IngressApplier::apply
//
// and the two rigs must agree on the book (every level: price, size, order
// count) after every message, on every print the flow observer sees (price,
// size, aggressor, resting order, event time), on which mutations are
// executions, and on every trade tick the engine receives.
//
// THE RECORDED SHAPE. `mboRowsFor` writes the rows krn-data's DatabentoAdapter
// (default config) emits for Databento's XNAS.ITCH MBO, which is the shape
// measured on the L1 sample (MSFT 2022-06-10): an execution is a `T` row
// (order_id 0) and an `F` row (the resting order) at the same ts_event and
// provider_seq, in either order, plus the Cancel that takes the fill off the
// book (Delete, or Update to the remainder); a hidden print is a lone `T` with
// no side. Rows inside one message are shuffled, because the store's sort key
// (ts_event, provider_seq) does not order them.
//
// KNOWN, DELIBERATE DIFFERENCES (asserted, so a change to either is seen):
//   * the trade tick's event time: replay carries ts_event; the live ITCH path
//     has none until the feed sends its session date (ENC-1827), and none is
//     sent in this test (the dated case is ItchAtomicsTest 7b-7f)
//     (ENC-1817, Nick 2026-12-01 21:36Z).
//   * a cancel's cause: live says Cancel/Replace, a book_events row says
//     nothing, so replay says Unknown. Execution must agree exactly.

#include "krn/AtomicStore.hpp"
#include "krn/Dispatcher.hpp"
#include "krn/StreamValue.hpp"
#include "krn/book/OrderBookManager.hpp"
#include "krn/engine/SymbolTable.hpp"
#include "krn/feed/FeedEvent.hpp"
#include "krn/feed/IFlowObserver.hpp"
#include "krn/feed/IngressApplier.hpp"
#include "krn/feed/ItchAdapter.hpp"
#include "krn/feed/RecordAdapter.hpp"
#include "krn/nodes/INode.hpp"

#include <gtest/gtest.h>
#include <rapidjson/document.h>

#include <algorithm>
#include <cmath>
#include <cstdint>
#include <cstdio>
#include <map>
#include <memory>
#include <optional>
#include <random>
#include <sstream>
#include <stdexcept>
#include <string>
#include <variant>
#include <vector>

using namespace krn;
using namespace krn::feed;

namespace {

constexpr uint64_t kSec      = 1'000'000'000ULL;
constexpr uint64_t kMidnight = 1'794'873'600ULL * kSec;   // 2026-11-17T00:00:00Z
constexpr uint64_t kOpen     = 34'200 * kSec;             // 09:30 since midnight
const std::string  kSym      = "NVDA";

// ---------------------------------------------------------------------------
// The script: venue events, ITCH vocabulary.
// ---------------------------------------------------------------------------
struct VenueEvent {
    enum Kind { Add, Execute, Cancel, Delete, Replace, Hidden } kind;
    uint64_t sinceMidnight;   // ITCH timestamp
    uint64_t ref     = 0;     // order (Replace: the original)
    uint64_t newRef  = 0;     // Replace: the new order
    Side     side    = Side::Bid;
    int64_t  cents   = 0;     // price in cents (Add, Replace, Hidden)
    uint64_t shares  = 0;
};

std::string priceText(int64_t cents) {
    char buf[32];
    std::snprintf(buf, sizeof buf, "%lld.%02lld", static_cast<long long>(cents / 100),
                  static_cast<long long>(cents % 100));
    return buf;
}

int64_t fixedOf(int64_t cents) { return cents * 10'000'000LL; }   // 1e-9 scale

std::string itchJson(const VenueEvent& e) {
    const std::string ts = std::to_string(e.sinceMidnight);
    switch (e.kind) {
        case VenueEvent::Add:
            return R"({"type":"add_order","stock":")" + kSym + R"(","timestamp":)" + ts +
                   R"(,"orderRef":)" + std::to_string(e.ref) + R"(,"side":")" +
                   (e.side == Side::Bid ? "B" : "S") + R"(","shares":)" +
                   std::to_string(e.shares) + R"(,"price":")" + priceText(e.cents) + R"("})";
        case VenueEvent::Execute:
            return R"({"type":"order_executed","timestamp":)" + ts + R"(,"orderRef":)" +
                   std::to_string(e.ref) + R"(,"shares":)" + std::to_string(e.shares) + "}";
        case VenueEvent::Cancel:
            return R"({"type":"order_cancel","timestamp":)" + ts + R"(,"orderRef":)" +
                   std::to_string(e.ref) + R"(,"shares":)" + std::to_string(e.shares) + "}";
        case VenueEvent::Delete:
            return R"({"type":"order_delete","timestamp":)" + ts + R"(,"orderRef":)" +
                   std::to_string(e.ref) + "}";
        case VenueEvent::Replace:
            return R"({"type":"order_replace","timestamp":)" + ts + R"(,"origOrderRef":)" +
                   std::to_string(e.ref) + R"(,"orderRef":)" + std::to_string(e.newRef) +
                   R"(,"shares":)" + std::to_string(e.shares) + R"(,"price":")" +
                   priceText(e.cents) + R"("})";
        case VenueEvent::Hidden:
            return R"({"type":"trade","stock":")" + kSym + R"(","timestamp":)" + ts +
                   R"(,"side":"B","shares":)" + std::to_string(e.shares) + R"(,"price":")" +
                   priceText(e.cents) + R"("})";
    }
    return {};
}

// The resting orders as the recorder (Databento + krn-data's adapter) tracks
// them, to write each message's rows.
struct Resting { Side side; int64_t cents; uint64_t remaining; };

// The book_events rows for one venue event, as krn-data stores them.
std::vector<MboRecord> mboRowsFor(const VenueEvent& e, std::map<uint64_t, Resting>& book,
                                  uint32_t symId, uint64_t providerSeq, std::mt19937& rng) {
    std::vector<MboRecord> rows;
    MboRecord h;
    h.tsEventNs   = static_cast<int64_t>(kMidnight + e.sinceMidnight);
    h.providerSeq = providerSeq;
    h.symbolId    = symId;
    h.priority    = providerSeq;
    auto rside = [](Side s) { return s == Side::Bid ? RecordSide::Bid : RecordSide::Ask; };
    auto taker = [](Side resting) {
        return resting == Side::Bid ? Aggressor::Sell : Aggressor::Buy;
    };
    // DatabentoAdapter's applyRemoval: Delete (size = removed) or Update (size =
    // the remainder), both at the order's price, on the resting side.
    auto removal = [&](uint64_t ref, uint64_t removed) {
        auto it = book.find(ref);
        MboRecord r = h;
        r.side    = rside(it->second.side);
        r.price   = fixedOf(it->second.cents);
        r.orderId = ref;
        if (removed >= it->second.remaining) {
            r.action = RecordBookAction::Delete;
            r.size   = removed;
            book.erase(it);
        } else {
            it->second.remaining -= removed;
            r.action = RecordBookAction::Update;
            r.size   = it->second.remaining;
        }
        rows.push_back(r);
    };
    auto add = [&](uint64_t ref, Side side, int64_t cents, uint64_t shares) {
        MboRecord r = h;
        r.action  = RecordBookAction::Add;
        r.side    = rside(side);
        r.price   = fixedOf(cents);
        r.size    = shares;
        r.orderId = ref;
        rows.push_back(r);
        book[ref] = Resting{side, cents, shares};
    };

    switch (e.kind) {
        case VenueEvent::Add:
            add(e.ref, e.side, e.cents, e.shares);
            break;
        case VenueEvent::Execute: {
            const Resting o = book.at(e.ref);
            MboRecord t = h;   // T: the aggressor, no order id
            t.action    = RecordBookAction::Trade;
            t.side      = rside(o.side);
            t.aggressor = taker(o.side);
            t.price     = fixedOf(o.cents);
            t.size      = e.shares;
            MboRecord f = t;   // F: the resting order
            f.orderId   = e.ref;
            rows.push_back(t);
            rows.push_back(f);
            removal(e.ref, e.shares);   // the Cancel that takes the fill off
            break;
        }
        case VenueEvent::Cancel:
            removal(e.ref, e.shares);
            break;
        case VenueEvent::Delete:
            removal(e.ref, book.at(e.ref).remaining);
            break;
        case VenueEvent::Replace: {
            const Resting o = book.at(e.ref);
            removal(e.ref, o.remaining);
            add(e.newRef, o.side, e.cents, e.shares);
            break;
        }
        case VenueEvent::Hidden: {
            MboRecord t = h;   // a lone T, no side
            t.action = RecordBookAction::Trade;
            t.side   = RecordSide::None;
            t.price  = fixedOf(e.cents);
            t.size   = e.shares;
            rows.push_back(t);
            break;
        }
    }
    // The store does not order rows inside one (ts_event, provider_seq), so
    // every message is shuffled, a Replace's delete and add included.
    std::shuffle(rows.begin(), rows.end(), rng);
    return rows;
}

// ---------------------------------------------------------------------------
// The rig: a real book, a real pool-less Dispatcher, a recording observer.
// ---------------------------------------------------------------------------
struct TickSeen {
    std::string field;
    double      value;
    int64_t     eventTimeNs;
};

class TickTap final : public INode {
public:
    TickTap(std::string field, std::vector<TickSeen>* out) : field_(std::move(field)), out_(out) {}
    void onValue(const StreamValue& sv) override {
        double v = std::nan("");
        if (const auto* d = std::get_if<double>(&sv.value)) v = *d;
        else if (const auto* i = std::get_if<int>(&sv.value)) v = *i;
        out_->push_back(TickSeen{field_, v, sv.eventTimeNs});
    }
    void shutdown() noexcept override {}

private:
    std::string            field_;
    std::vector<TickSeen>* out_;
};

struct Observed {
    std::string kind;                 // add / update / delete / print / reset / ticksize
    uint64_t    orderId = 0;
    bool        execution = false;
    // prints
    double      price = 0;
    uint64_t    size = 0;
    Aggressor   aggressor = Aggressor::Unknown;
    std::optional<uint64_t> resting;
    uint64_t    tsNs = 0;
    bool        bookNeutral = false;
};

class Recorder final : public IFlowObserver {
public:
    void onFlowEvent(const FlowObservation& o) override {
        Observed ob;
        std::visit([&](const auto& e) {
            using T = std::decay_t<decltype(e)>;
            if constexpr (std::is_same_v<T, ObAddEvent>) {
                ob.kind = "add"; ob.orderId = e.orderId; ob.tsNs = e.tsNs;
            } else if constexpr (std::is_same_v<T, ObUpdateEvent>) {
                ob.kind = "update"; ob.orderId = e.orderId; ob.tsNs = e.tsNs;
                ob.execution = e.cause == MutationCause::Execution;
            } else if constexpr (std::is_same_v<T, ObDeleteEvent>) {
                ob.kind = "delete"; ob.orderId = e.orderId; ob.tsNs = e.tsNs;
                ob.execution = e.cause == MutationCause::Execution;
            } else if constexpr (std::is_same_v<T, ObTradeEvent>) {
                ob.kind = "print"; ob.price = e.price; ob.size = e.size;
                ob.aggressor = e.aggressor; ob.resting = e.restingOrderId;
                ob.tsNs = e.timestampNs; ob.bookNeutral = e.bookNeutral;
            } else {
                ob.kind = "other";
            }
        }, o.event);
        seen.push_back(ob);
    }
    void onBookReset(const ObResetEvent&) override {}
    std::vector<Observed> seen;
};

struct Rig {
    AtomicStore                           store;
    Dispatcher                            disp{nullptr, &store};
    OrderBookManager                      mgr;
    std::shared_ptr<FlowObserverRegistry> reg = std::make_shared<FlowObserverRegistry>();
    std::shared_ptr<Recorder>             rec = std::make_shared<Recorder>();
    IngressApplier                        applier{&disp, &mgr, reg};
    std::vector<TickSeen>                 ticks;
    std::shared_ptr<TickTap>              px  = std::make_shared<TickTap>("lastPrice", &ticks);
    std::shared_ptr<TickTap>              vol = std::make_shared<TickTap>("volume", &ticks);

    Rig() {
        reg->add(rec);
        disp.registerListener(kSym, "lastPrice", px);
        disp.registerListener(kSym, "volume", vol);
    }
};

// ENC-1817: the live ITCH adapter reads no clock and no session date is sent here (ENC-1827),
// so its events have no epoch time (tsNs 0) until ENC-1827. The parity below
// therefore compares everything but time, and checks each side's time apart.
ItchAdapter liveItch() { return ItchAdapter{}; }

// The book as a comparable string: every level, best first, in price units
// (rounded to 1e-6, so a different tick size cannot hide or fake a match),
// with its total size and order count.
std::string bookOf(const OrderBookManager& mgr) {
    std::ostringstream os;
    const DepthView v = mgr.buildDepthView(kSym, 100'000, LadderView::PerOrder);
    auto side = [&](const char* name, const std::vector<LevelView>& lv) {
        os << name << ':';
        for (const auto& l : lv) {
            os << ' ' << std::llround(mgr.toDouble(kSym, l.price) * 1e6) << 'x' << l.size
               << '/' << l.orders;
        }
        os << '\n';
    };
    side("bids", v.bids);
    side("asks", v.asks);
    return os.str();
}

std::string describe(const Observed& o) {
    std::ostringstream os;
    os << o.kind;
    if (o.kind == "print") {
        os << ' ' << std::llround(o.price * 1e6) << 'x' << o.size << " aggr="
           << int(o.aggressor) << " rest=" << (o.resting ? std::to_string(*o.resting) : "-")
           << " neutral=" << o.bookNeutral;
    } else {
        os << " #" << o.orderId << (o.execution ? " exec" : "");
    }
    return os.str();
}

// The script generator: a random but valid venue session around one price.
std::vector<VenueEvent> randomSession(uint32_t seed, size_t n) {
    std::mt19937 rng(seed);
    std::vector<VenueEvent> out;
    std::map<uint64_t, Resting> live;   // the script's own view, to stay valid
    uint64_t nextRef = 1000;
    uint64_t ts = kOpen;
    auto pick = [&](size_t k) { return std::uniform_int_distribution<size_t>(0, k - 1)(rng); };
    auto anyOrder = [&]() {
        auto it = live.begin();
        std::advance(it, static_cast<long>(pick(live.size())));
        return it;
    };
    for (size_t i = 0; i < n; ++i) {
        ts += 1 + pick(5'000'000);   // strictly increasing event time
        VenueEvent e{VenueEvent::Add, ts};
        const size_t roll = live.size() < 8 ? 0 : pick(100);
        if (roll < 40) {
            e.kind   = VenueEvent::Add;
            e.ref    = nextRef++;
            e.side   = pick(2) ? Side::Bid : Side::Ask;
            // bids at or below 100.00, asks at or above 100.01: an uncrossed book
            e.cents  = e.side == Side::Bid ? 10000 - int64_t(pick(20))
                                           : 10001 + int64_t(pick(20));
            e.shares = 1 + pick(500);
            live[e.ref] = Resting{e.side, e.cents, e.shares};
        } else if (roll < 62) {
            auto it  = anyOrder();
            e.kind   = VenueEvent::Execute;
            e.ref    = it->first;
            e.shares = pick(3) == 0 ? it->second.remaining   // full fill
                                    : 1 + pick(it->second.remaining);
            if (e.shares >= it->second.remaining) live.erase(it);
            else it->second.remaining -= e.shares;
        } else if (roll < 74) {
            auto it  = anyOrder();
            e.kind   = VenueEvent::Cancel;
            e.ref    = it->first;
            e.shares = 1 + pick(it->second.remaining);
            if (e.shares >= it->second.remaining) live.erase(it);
            else it->second.remaining -= e.shares;
        } else if (roll < 84) {
            auto it = anyOrder();
            e.kind  = VenueEvent::Delete;
            e.ref   = it->first;
            live.erase(it);
        } else if (roll < 94) {
            auto it  = anyOrder();
            e.kind   = VenueEvent::Replace;
            e.ref    = it->first;
            e.newRef = nextRef++;
            const Side s = it->second.side;
            e.cents  = s == Side::Bid ? 10000 - int64_t(pick(20)) : 10001 + int64_t(pick(20));
            e.shares = 1 + pick(500);
            live.erase(it);
            live[e.newRef] = Resting{s, e.cents, e.shares};
        } else {
            e.kind   = VenueEvent::Hidden;
            e.cents  = 9990 + int64_t(pick(30));
            e.shares = 1 + pick(300);
        }
        out.push_back(e);
    }
    return out;
}

// Drive one script down both paths; compare after every message.
void expectLiveEqualsReplay(const std::vector<VenueEvent>& script, uint32_t shuffleSeed) {
    Rig live, replay;
    ItchAdapter itch = liveItch();
    krn::data::SymbolTable symbols;
    const uint32_t symId = symbols.intern(kSym);
    RecordAdapter adapter(replay.applier, symbols);
    std::map<uint64_t, Resting> recorderBook;
    std::mt19937 rng(shuffleSeed);
    uint64_t providerSeq = 5'000'000;

    for (size_t i = 0; i < script.size(); ++i) {
        const VenueEvent& e = script[i];
        auto frame = itch.translate(itchJson(e));
        live.applier.apply(frame);

        // A channel sequence, not a per-symbol one: it jumps.
        providerSeq += 1 + (i % 7);
        for (const auto& r : mboRowsFor(e, recorderBook, symId, providerSeq, rng)) {
            adapter.onMbo(r);
        }
        adapter.flush();   // the next message would flush it; flushing now lets us compare

        ASSERT_EQ(bookOf(live.mgr), bookOf(replay.mgr))
            << "book diverged after message " << i << ": " << itchJson(e);
    }

    EXPECT_FALSE(live.mgr.isStale(kSym));
    EXPECT_FALSE(replay.mgr.isStale(kSym));
    EXPECT_TRUE(replay.mgr.assertInvariants(kSym));

    // Every observed event: same kind, order, executions; prints field for field.
    ASSERT_EQ(live.rec->seen.size(), replay.rec->seen.size());
    size_t prints = 0;
    for (size_t i = 0; i < live.rec->seen.size(); ++i) {
        Observed a = live.rec->seen[i];
        Observed b = replay.rec->seen[i];
        EXPECT_EQ(describe(a), describe(b)) << "observation " << i;
        EXPECT_EQ(a.tsNs, 0u) << "live ITCH is undated without a session date (ENC-1827), observation " << i;
        EXPECT_GT(b.tsNs, kMidnight) << "replay carries the record's event time, observation " << i;
        if (a.kind == "print") {
            ++prints;
            EXPECT_TRUE(b.bookNeutral) << "an MBO-derived trade must be book-neutral";
        }
    }
    EXPECT_GT(prints, 0u);

    // Trade ticks: same values in the same order; replay carries event time.
    ASSERT_EQ(live.ticks.size(), replay.ticks.size());
    ASSERT_GT(live.ticks.size(), 0u);
    for (size_t i = 0; i < live.ticks.size(); ++i) {
        EXPECT_EQ(live.ticks[i].field, replay.ticks[i].field) << i;
        EXPECT_EQ(live.ticks[i].value, replay.ticks[i].value) << i;   // bit-equal
        EXPECT_EQ(live.ticks[i].eventTimeNs, 0) << "live ITCH is undated without a session date (ENC-1827)";
        EXPECT_GT(replay.ticks[i].eventTimeNs, static_cast<int64_t>(kMidnight)) << i;
    }
    EXPECT_EQ(adapter.stats().trades * 2, replay.ticks.size());
    EXPECT_EQ(adapter.stats().refusedNoSide, 0u);
    EXPECT_EQ(adapter.stats().unknownSymbol, 0u);
}

MboRecord row(RecordBookAction a, uint64_t orderId, RecordSide side, int64_t cents,
              uint64_t size, uint64_t seq = 1, int64_t ts = int64_t(kMidnight + kOpen)) {
    MboRecord r;
    r.tsEventNs = ts; r.providerSeq = seq; r.symbolId = 1;
    r.action = a; r.side = side; r.price = fixedOf(cents); r.size = size; r.orderId = orderId;
    return r;
}

} // namespace

// ===========================================================================
// The acceptance: live = replay over the same venue events.
// ===========================================================================

TEST(RecordAdapterParityTest, HandWrittenSessionMatchesLive) {
    const uint64_t t = kOpen;
    const std::vector<VenueEvent> script = {
        {VenueEvent::Add,     t + 1, 11, 0, Side::Bid, 10000, 300},
        {VenueEvent::Add,     t + 2, 12, 0, Side::Bid, 10000, 200},
        {VenueEvent::Add,     t + 3, 21, 0, Side::Ask, 10002, 100},
        {VenueEvent::Execute, t + 4, 11, 0, Side::Bid, 0, 120},    // partial fill
        {VenueEvent::Execute, t + 5, 21, 0, Side::Ask, 0, 100},    // full fill
        {VenueEvent::Hidden,  t + 6, 0, 0, Side::Bid, 10001, 50},  // hidden print
        {VenueEvent::Cancel,  t + 7, 12, 0, Side::Bid, 0, 50},     // partial cancel
        {VenueEvent::Replace, t + 8, 12, 13, Side::Bid, 9999, 400},
        {VenueEvent::Execute, t + 9, 11, 0, Side::Bid, 0, 180},    // the rest of 11
        {VenueEvent::Delete,  t + 10, 13, 0, Side::Bid, 0, 0},
    };
    expectLiveEqualsReplay(script, 7);
}

TEST(RecordAdapterParityTest, RandomSessionsMatchLive) {
    for (uint32_t seed : {1u, 2u, 3u, 42u, 1768u}) {
        SCOPED_TRACE("seed " + std::to_string(seed));
        expectLiveEqualsReplay(randomSession(seed, 3000), seed * 31 + 7);
        if (::testing::Test::HasFatalFailure()) return;
    }
}

// ===========================================================================
// A derived trade leaves the book unchanged.
// ===========================================================================

TEST(RecordAdapterTest, DerivedTradeLeavesTheBookUnchanged) {
    Rig rig;
    krn::data::SymbolTable symbols;
    ASSERT_EQ(symbols.intern(kSym), 1u);
    RecordAdapter adapter(rig.applier, symbols);
    adapter.onMbo(row(RecordBookAction::Add, 7, RecordSide::Ask, 10001, 100, 1));
    adapter.onMbo(row(RecordBookAction::Add, 8, RecordSide::Bid, 10000, 100, 2));
    adapter.flush();
    const std::string before = bookOf(rig.mgr);

    // An execution's T and F, with no removal row: only prints.
    MboRecord t = row(RecordBookAction::Trade, 0, RecordSide::Ask, 10001, 60, 3);
    t.aggressor = Aggressor::Buy;
    MboRecord f = t;
    f.orderId = 7;
    adapter.onMbo(f);
    adapter.onMbo(t);
    adapter.flush();

    EXPECT_EQ(bookOf(rig.mgr), before) << "the print consumed the book";
    EXPECT_EQ(adapter.stats().trades, 1u);
    EXPECT_EQ(adapter.stats().pairedFills, 1u);
    ASSERT_FALSE(rig.rec->seen.empty());
    const Observed& p = rig.rec->seen.back();
    EXPECT_EQ(p.kind, "print");
    EXPECT_TRUE(p.bookNeutral);
    ASSERT_TRUE(p.resting.has_value());
    EXPECT_EQ(*p.resting, 7u);
    EXPECT_EQ(p.aggressor, Aggressor::Buy);
    ASSERT_EQ(rig.ticks.size(), 2u);   // lastPrice + volume, once
    EXPECT_EQ(rig.ticks[0].eventTimeNs, int64_t(kMidnight + kOpen));

    // Positive control: the same print, NOT book-neutral, does consume the
    // book, so the comparison above can see a change.
    std::vector<FeedEvent> consuming{ObTradeEvent{kSym, 100.01, 60, Aggressor::Buy, 0,
                                                  /*bookNeutral=*/false, std::nullopt,
                                                  std::nullopt, std::nullopt}};
    rig.applier.apply(consuming);
    EXPECT_NE(bookOf(rig.mgr), before);
}

TEST(RecordAdapterTest, TwoExecutionsInOneMessagePairByPriceAndSize) {
    Rig rig;
    krn::data::SymbolTable symbols;
    symbols.intern(kSym);
    RecordAdapter adapter(rig.applier, symbols);
    adapter.onMbo(row(RecordBookAction::Add, 7, RecordSide::Ask, 10001, 100, 1));
    adapter.onMbo(row(RecordBookAction::Add, 8, RecordSide::Ask, 10002, 100, 2));
    adapter.flush();

    auto print = [](uint64_t orderId, int64_t cents, uint64_t size) {
        MboRecord r = row(RecordBookAction::Trade, orderId, RecordSide::Ask, cents, size, 3);
        r.aggressor = Aggressor::Buy;
        return r;
    };
    // F rows first and in the opposite order from their T rows.
    adapter.onMbo(print(8, 10002, 25));
    adapter.onMbo(print(7, 10001, 60));
    adapter.onMbo(print(0, 10001, 60));
    adapter.onMbo(print(0, 10002, 25));
    adapter.flush();

    EXPECT_EQ(adapter.stats().trades, 2u);
    EXPECT_EQ(adapter.stats().pairedFills, 2u);
    std::vector<Observed> prints;
    for (const auto& o : rig.rec->seen) if (o.kind == "print") prints.push_back(o);
    ASSERT_EQ(prints.size(), 2u);
    EXPECT_EQ(prints[0].size, 60u);
    EXPECT_EQ(prints[0].resting, std::optional<uint64_t>(7));
    EXPECT_EQ(prints[1].size, 25u);
    EXPECT_EQ(prints[1].resting, std::optional<uint64_t>(8));
}

TEST(RecordAdapterTest, ReplaceAppliesDeleteBeforeAddWhateverTheRowOrder) {
    Rig rig;
    krn::data::SymbolTable symbols;
    symbols.intern(kSym);
    RecordAdapter adapter(rig.applier, symbols);
    adapter.onMbo(row(RecordBookAction::Add, 7, RecordSide::Bid, 10000, 100, 1));
    adapter.flush();
    // The add of the new order comes back from the store before the delete.
    adapter.onMbo(row(RecordBookAction::Add, 9, RecordSide::Bid, 9999, 50, 2));
    adapter.onMbo(row(RecordBookAction::Delete, 7, RecordSide::Bid, 10000, 100, 2));
    adapter.flush();
    ASSERT_EQ(rig.rec->seen.size(), 3u);
    EXPECT_EQ(rig.rec->seen[1].kind, "delete");
    EXPECT_EQ(rig.rec->seen[2].kind, "add");
}

TEST(RecordAdapterTest, ExecutionTakenOffOnceThroughItsRemovalRow) {
    Rig rig;
    krn::data::SymbolTable symbols;
    symbols.intern(kSym);
    RecordAdapter adapter(rig.applier, symbols);
    adapter.onMbo(row(RecordBookAction::Add, 7, RecordSide::Ask, 10001, 100, 1));
    adapter.flush();

    MboRecord t = row(RecordBookAction::Trade, 0, RecordSide::Ask, 10001, 60, 2);
    t.aggressor = Aggressor::Buy;
    MboRecord f = t;
    f.orderId = 7;
    MboRecord c = row(RecordBookAction::Update, 7, RecordSide::Ask, 10001, 40, 2);
    adapter.onMbo(t);
    adapter.onMbo(c);
    adapter.onMbo(f);
    adapter.flush();

    const DepthView v = rig.mgr.buildDepthView(kSym, 10, LadderView::PerOrder);
    ASSERT_EQ(v.asks.size(), 1u);
    EXPECT_EQ(v.asks[0].size, 40u) << "100 - 60, taken off once";
    // The removal is observed as an execution, before its print (the live order).
    ASSERT_EQ(rig.rec->seen.size(), 3u);
    EXPECT_EQ(rig.rec->seen[1].kind, "update");
    EXPECT_TRUE(rig.rec->seen[1].execution);
    EXPECT_EQ(rig.rec->seen[2].kind, "print");
}

// ENC-2022: at a cross, each displayed order filled is its own message, an F
// plus its Delete and no T; the cross print is a separate lone-T message. The
// F-only message is a book change, not a print.
TEST(RecordAdapterTest, CrossFillWithNoTIsBookOnlyNotAPrint) {
    Rig rig;
    krn::data::SymbolTable symbols;
    symbols.intern(kSym);
    RecordAdapter adapter(rig.applier, symbols);
    adapter.onMbo(row(RecordBookAction::Add, 7, RecordSide::Ask, 10001, 100, 1));
    adapter.onMbo(row(RecordBookAction::Add, 8, RecordSide::Bid, 10000, 50, 2));
    adapter.flush();
    const std::size_t seenBefore = rig.rec->seen.size();

    // Message 3: order 7 filled in the cross, F + Delete, no T (Delete first,
    // as the store may return it).
    MboRecord f = row(RecordBookAction::Trade, 7, RecordSide::Ask, 10001, 100, 3);
    f.aggressor = Aggressor::Unknown;
    adapter.onMbo(row(RecordBookAction::Delete, 7, RecordSide::Ask, 10001, 100, 3));
    adapter.onMbo(f);
    adapter.flush();

    EXPECT_EQ(adapter.stats().trades, 0u) << "an F-only message derived a trade";
    EXPECT_EQ(adapter.stats().bookOnlyFills, 1u);
    EXPECT_TRUE(rig.ticks.empty()) << "an F-only message reached the engine as a tick";
    ASSERT_EQ(rig.rec->seen.size(), seenBefore + 1);
    EXPECT_EQ(rig.rec->seen.back().kind, "delete");
    EXPECT_TRUE(rig.rec->seen.back().execution) << "the removal is still a fill";
    const DepthView v = rig.mgr.buildDepthView(kSym, 10, LadderView::PerOrder);
    EXPECT_TRUE(v.asks.empty()) << "the F-only message must still take the order off";
    ASSERT_EQ(v.bids.size(), 1u);

    // Message 4: the cross print, a lone T with no side and no order id. It
    // is the one trade, carrying all the crossed shares.
    MboRecord cross = row(RecordBookAction::Trade, 0, RecordSide::None, 10001, 100, 4);
    adapter.onMbo(cross);
    adapter.flush();
    EXPECT_EQ(adapter.stats().trades, 1u);
    std::vector<Observed> prints;
    for (const auto& o : rig.rec->seen) if (o.kind == "print") prints.push_back(o);
    ASSERT_EQ(prints.size(), 1u);
    EXPECT_EQ(prints[0].size, 100u);
    EXPECT_EQ(rig.ticks.size(), 2u);   // lastPrice + volume, once

    // Control: an unpaired F in a message that DOES carry a T is still a print.
    adapter.onMbo(row(RecordBookAction::Add, 9, RecordSide::Ask, 10003, 30, 5));
    adapter.flush();
    MboRecord t2 = row(RecordBookAction::Trade, 0, RecordSide::None, 10002, 10, 6);
    MboRecord f2 = row(RecordBookAction::Trade, 9, RecordSide::Ask, 10003, 30, 6);
    adapter.onMbo(t2);
    adapter.onMbo(f2);
    adapter.onMbo(row(RecordBookAction::Delete, 9, RecordSide::Ask, 10003, 30, 6));
    adapter.flush();
    EXPECT_EQ(adapter.stats().trades, 3u);
    EXPECT_EQ(adapter.stats().bookOnlyFills, 1u);
}

// ===========================================================================
// Framing, refusals and the one-table rule.
// ===========================================================================

TEST(RecordAdapterTest, OneFramePerVenueMessage) {
    Rig rig;
    krn::data::SymbolTable symbols;
    symbols.intern(kSym);
    RecordAdapter adapter(rig.applier, symbols);
    adapter.onMbo(row(RecordBookAction::Add, 1, RecordSide::Bid, 10000, 10, 1));
    adapter.onMbo(row(RecordBookAction::Add, 2, RecordSide::Bid, 10000, 10, 1));   // same message
    adapter.onMbo(row(RecordBookAction::Add, 3, RecordSide::Bid, 10000, 10, 2));   // new seq
    adapter.onMbo(row(RecordBookAction::Add, 4, RecordSide::Bid, 10000, 10, 2,
                      int64_t(kMidnight + kOpen + 1)));                            // new ts
    EXPECT_EQ(adapter.stats().frames, 2u) << "the last message is still buffered";
    adapter.flush();
    EXPECT_EQ(adapter.stats().frames, 3u);
    adapter.flush();   // idempotent
    EXPECT_EQ(adapter.stats().frames, 3u);
    EXPECT_EQ(rig.mgr.buildDepthView(kSym, 10, LadderView::PerOrder).bids.at(0).orders, 4u);
}

TEST(RecordAdapterTest, ProviderSeqGapsNeverGateTheBook) {
    Rig rig;
    krn::data::SymbolTable symbols;
    symbols.intern(kSym);
    RecordAdapter adapter(rig.applier, symbols);
    adapter.onMbo(row(RecordBookAction::Add, 1, RecordSide::Bid, 10000, 10, 100));
    adapter.onMbo(row(RecordBookAction::Add, 2, RecordSide::Bid, 10000, 10, 9'000));
    adapter.onMbo(row(RecordBookAction::Add, 3, RecordSide::Bid, 10000, 10, 50));   // backwards
    adapter.flush();
    EXPECT_FALSE(rig.mgr.isStale(kSym));
    EXPECT_EQ(rig.mgr.buildDepthView(kSym, 10, LadderView::PerOrder).bids.at(0).orders, 3u);
}

TEST(RecordAdapterTest, RefusesWhatItCannotPlace) {
    Rig rig;
    krn::data::SymbolTable symbols;
    symbols.intern(kSym);
    RecordAdapter adapter(rig.applier, symbols);
    adapter.onMbo(row(RecordBookAction::Add, 1, RecordSide::None, 10000, 10, 1));
    MboRecord noPx = row(RecordBookAction::Add, 2, RecordSide::Bid, 0, 10, 2);
    noPx.price = kRecordNoPrice;
    adapter.onMbo(noPx);
    MboRecord unknown = row(RecordBookAction::Add, 3, RecordSide::Bid, 10000, 10, 3);
    unknown.symbolId = 99;
    adapter.onMbo(unknown);
    adapter.flush();
    EXPECT_EQ(adapter.stats().refusedNoSide, 1u);
    EXPECT_EQ(adapter.stats().refusedNoPrice, 1u);
    EXPECT_EQ(adapter.stats().unknownSymbol, 1u);
    EXPECT_TRUE(rig.mgr.buildDepthView(kSym, 10, LadderView::PerOrder).bids.empty());
}

TEST(RecordAdapterTest, ClearAndTickSizeRows) {
    Rig rig;
    krn::data::SymbolTable symbols;
    symbols.intern(kSym);
    RecordAdapter adapter(rig.applier, symbols);
    adapter.onMbo(row(RecordBookAction::TickSize, 0, RecordSide::None, 1, 0, 1));   // 0.01
    adapter.onMbo(row(RecordBookAction::Add, 1, RecordSide::Bid, 10000, 10, 2));
    adapter.flush();
    EXPECT_DOUBLE_EQ(rig.mgr.getTickSize(kSym), 0.01);
    EXPECT_FALSE(rig.mgr.buildDepthView(kSym, 10, LadderView::PerOrder).bids.empty());
    // ENC-1757 (SPEC D-u): before its first Clear a replayed book holds only
    // what the replay has seen, so it is not readable (the ob provider reads
    // it as no data), although it is applied.
    EXPECT_FALSE(rig.mgr.bookReadable(kSym));
    // A Clear says the book is EMPTY: it is emptied, takes the new epoch and
    // the Clear's time, and keeps applying with no snapshot. It is not stale.
    MboRecord clear = row(RecordBookAction::Clear, 0, RecordSide::None, 0, 0, 3,
                          int64_t(kMidnight + kOpen + 5));
    clear.epoch = 1;
    adapter.onMbo(clear);
    adapter.flush();
    EXPECT_FALSE(rig.mgr.isStale(kSym));
    EXPECT_TRUE(rig.mgr.bookReadable(kSym));
    EXPECT_EQ(rig.mgr.getFeedState(kSym).epoch, 1u);
    EXPECT_EQ(rig.mgr.getFeedState(kSym).lastChangeTsNs, kMidnight + kOpen + 5);
    EXPECT_TRUE(rig.mgr.buildDepthView(kSym, 10, LadderView::PerOrder).bids.empty())
        << "the Clear empties the book";
    EXPECT_DOUBLE_EQ(rig.mgr.getTickSize(kSym), 0.01) << "the tick size is kept";
    adapter.onMbo(row(RecordBookAction::Add, 2, RecordSide::Bid, 9999, 10, 4,
                      int64_t(kMidnight + kOpen + 6)));
    adapter.flush();
    const DepthView after = rig.mgr.buildDepthView(kSym, 10, LadderView::PerOrder);
    ASSERT_EQ(after.bids.size(), 1u) << "the Add after a Clear is applied";
    EXPECT_EQ(after.bids[0].size, 10u);
    EXPECT_EQ(after.bids[0].orders, 1u);
    // Trade ticks are never gated: an MBO-derived-trades tree still fills.
    MboRecord t = row(RecordBookAction::Trade, 0, RecordSide::None, 10000, 5, 5);
    adapter.onMbo(t);
    adapter.flush();
    EXPECT_EQ(rig.ticks.size(), 2u);
}

TEST(RecordAdapterTest, TradesRowIsAPrintAndATickNeverABookChange) {
    Rig rig;
    krn::data::SymbolTable symbols;
    symbols.intern(kSym);
    RecordAdapter adapter(rig.applier, symbols);
    std::vector<FeedEvent> seed{ObAddEvent{kSym, 7, Side::Ask, 100.01, 100, 0,
                                           std::nullopt, 0, std::nullopt}};
    rig.applier.apply(seed);
    ASSERT_FALSE(rig.mgr.buildDepthView(kSym, 10, LadderView::PerOrder).asks.empty());
    const std::string before = bookOf(rig.mgr);

    TradeRecord tr;
    tr.tsEventNs = int64_t(kMidnight + kOpen);
    tr.symbolId  = 1;
    tr.price     = fixedOf(10001);
    tr.size      = 60;
    tr.aggressor = Aggressor::Buy;
    adapter.onTrade(tr);

    EXPECT_EQ(bookOf(rig.mgr), before);
    ASSERT_EQ(rig.ticks.size(), 2u);
    EXPECT_EQ(rig.ticks[0].field, "lastPrice");
    EXPECT_DOUBLE_EQ(rig.ticks[0].value, 100.01);
    EXPECT_EQ(rig.ticks[0].eventTimeNs, int64_t(kMidnight + kOpen));
    EXPECT_EQ(rig.ticks[1].field, "volume");
    EXPECT_DOUBLE_EQ(rig.ticks[1].value, 60.0);
}

TEST(RecordAdapterTest, NeverBothTables) {
    OrderBookManager mgr;
    IngressApplier applier(nullptr, &mgr);
    krn::data::SymbolTable symbols;
    symbols.intern(kSym);
    {
        RecordAdapter a(applier, symbols);
        a.onMbo(row(RecordBookAction::Add, 1, RecordSide::Bid, 10000, 10, 1));
        TradeRecord tr;
        tr.symbolId = 1;
        tr.price = fixedOf(10000);
        EXPECT_THROW(a.onTrade(tr), std::logic_error);
    }
    {
        RecordAdapter b(applier, symbols);
        TradeRecord tr;
        tr.symbolId = 1;
        tr.price = fixedOf(10000);
        b.onTrade(tr);
        EXPECT_THROW(b.onMbo(row(RecordBookAction::Add, 1, RecordSide::Bid, 10000, 10, 1)),
                     std::logic_error);
    }
}

TEST(RecordAdapterTest, PriceConversionIsBitEqualToTheLiveParse) {
    for (int64_t cents : {1LL, 99LL, 10001LL, 26576LL, 99999999LL}) {
        const double live = std::strtod(priceText(cents).c_str(), nullptr);
        EXPECT_EQ(RecordAdapter::toDouble(fixedOf(cents)), live) << priceText(cents);
    }
}
