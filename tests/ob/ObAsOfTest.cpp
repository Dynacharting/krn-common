// ENC-1894 (chart-fill SPEC M6, D-u; krn ENC-1844, ENC-1892): the `ob`
// provider's as-of lookup over the rebuilt book.
//
// OrderBookManager journals every change to a book, stamped with its event
// time, and answers the book AS OF event time T from the changes at times
// <= T only (buildDepthViewAsOf); BookProvider::getAsOf is the
// `AsOfProviderFn` the market plugin registers for `ob`. Covered here:
//
//  * ObAsOfJournal: after a random MBO stream (adds, updates, price moves,
//    deletes, trades, L2 summaries, Clears), the book as of every time the
//    stream passed equals the book captured live at that time — every level,
//    both ladder views, and ob.meta.
//  * ObAsOfLate: a late-arriving change is counted at its own event time.
//  * ObAsOfBound: a time older than the history kept throws (the engine's
//    read is then empty), never a newer book.
//  * ObAsOfAnchor: a replayed book reads as no data as of a time before its
//    first Clear, and as the book the Clear emptied as of a time before it.
//  * ObAsOfBars: THE ACCEPTANCE. Through a real Dispatcher and BucketTime, a
//    bar — also one re-fired for a straggler — reads the book as of its own
//    last event time, not the newer book, live and replay alike.

#include "krn/AtomicStore.hpp"
#include "krn/Dispatcher.hpp"
#include "krn/Event.hpp"
#include "krn/StreamValue.hpp"
#include "krn/TreeBuilder.hpp"
#include "krn/atomic/AtomicProviderRegistry.hpp"
#include "krn/book/OrderBookManager.hpp"
#include "krn/market/BookProvider.hpp"
#include "krn/nodes/INode.hpp"
#include "krn/nodes/Responder.hpp"

#include <gtest/gtest.h>
#include <rapidjson/document.h>

#include <algorithm>
#include <atomic>
#include <cmath>
#include <cstdint>
#include <map>
#include <memory>
#include <random>
#include <stdexcept>
#include <string>
#include <variant>
#include <vector>

using namespace krn;

namespace {

constexpr const char* kSym = "NVDA";
constexpr double kTick = 0.01;
constexpr std::int64_t kMsNs = 1'000'000;
constexpr std::int64_t kT0Ns = 1'789'862'400'000LL * kMsNs;   // a UTC midnight
constexpr std::size_t kDeep = 1'000;                          // every level

std::shared_ptr<OrderBookManager> newBooks(std::int64_t retentionNs) {
  auto m = std::make_shared<OrderBookManager>();
  m->setTickSize(kSym, kTick);
  m->setAsOfHistory(retentionNs);
  return m;
}

struct ViewPair { DepthView per, agg; };

ViewPair liveViews(const OrderBookManager& m) {
  return {m.buildDepthView(kSym, kDeep, LadderView::PerOrder),
          m.buildDepthView(kSym, kDeep, LadderView::Aggregated)};
}

ViewPair asOfViews(const OrderBookManager& m, std::int64_t t) {
  return {m.buildDepthViewAsOf(kSym, kDeep, LadderView::PerOrder, t),
          m.buildDepthViewAsOf(kSym, kDeep, LadderView::Aggregated, t)};
}

std::string describe(const std::vector<LevelView>& v) {
  std::string s;
  for (const auto& l : v)
    s += " " + std::to_string(l.price.ticks) + "x" + std::to_string(l.size) + "/" +
         std::to_string(l.orders);
  return s.empty() ? " (empty)" : s;
}

void expectSameLevels(const std::vector<LevelView>& want, const std::vector<LevelView>& got,
                      const std::string& what) {
  bool same = want.size() == got.size();
  for (std::size_t i = 0; same && i < want.size(); ++i)
    same = want[i].price.ticks == got[i].price.ticks && want[i].size == got[i].size &&
           want[i].orders == got[i].orders;
  EXPECT_TRUE(same) << what << "\n  want" << describe(want) << "\n  got " << describe(got);
}

void expectSameView(const DepthView& want, const DepthView& got, const std::string& what,
                    bool withMeta = true) {
  expectSameLevels(want.bids, got.bids, what + " bids");
  expectSameLevels(want.asks, got.asks, what + " asks");
  if (!withMeta) return;
  EXPECT_EQ(want.seq, got.seq) << what << " ob.meta.seq";
  EXPECT_EQ(want.epoch, got.epoch) << what << " ob.meta.epoch";
  EXPECT_EQ(want.lastChangeTsNs, got.lastChangeTsNs) << what << " ob.meta.last_change";
}

// A random MBO stream driven straight into the manager, as IngressApplier
// does: the mutation, then noteChangeTime(ts) when it changed the book.
class Stream {
public:
  Stream(OrderBookManager& m, unsigned seed) : m_(m), rng_(seed) {}

  // One message at `ts`. Returns true when it changed the book.
  bool step(std::int64_t ts) {
    const int r = pick(0, 99);
    bool ok = false;
    if (r < 2) {                                   // a Clear (the D-u reset)
      m_.onClear(kSym, ++epoch_, static_cast<std::uint64_t>(ts));
      live_.clear();
      return true;
    }
    if (r < 45 || live_.empty()) {                 // add
      const Side s = pick(0, 1) ? Side::Bid : Side::Ask;
      const double px = price(s);
      const std::uint64_t id = nextId_++;
      ok = m_.onAdd(kSym, id, s, px, static_cast<std::uint64_t>(pick(1, 500)), id);
      if (ok) live_.push_back(Live{id, s});
    } else if (r < 60) {                           // size change
      const auto& o = live_[pickIndex()];
      ok = m_.onUpdate(kSym, o.id, FeedScope{}, std::nullopt,
                       static_cast<std::uint64_t>(pick(1, 500)));
    } else if (r < 70) {                           // price move
      const auto& o = live_[pickIndex()];
      ok = m_.onUpdate(kSym, o.id, FeedScope{}, price(o.side), std::nullopt);
    } else if (r < 90) {                           // delete
      const std::size_t i = pickIndex();
      ok = m_.onDelete(kSym, live_[i].id, FeedScope{});
      live_.erase(live_.begin() + static_cast<std::ptrdiff_t>(i));
    } else if (r < 95) {                           // a consuming trade
      const auto bb = m_.bestBid(kSym);
      if (bb) ok = m_.onTrade(kSym, *bb, static_cast<std::uint64_t>(pick(1, 300)),
                              Aggressor::Sell);
      // orders it fully filled stay in live_; a later delete of one fails.
    } else {                                       // an L2 summary
      const Side s = pick(0, 1) ? Side::Bid : Side::Ask;
      ok = m_.onLevelSummary(kSym, s, price(s), static_cast<std::uint64_t>(pick(0, 900)),
                             static_cast<std::uint32_t>(pick(0, 9)));
    }
    if (ok) m_.noteChangeTime(kSym, static_cast<std::uint64_t>(ts));
    return ok;
  }

private:
  struct Live { std::uint64_t id; Side side; };
  int pick(int lo, int hi) { return std::uniform_int_distribution<int>(lo, hi)(rng_); }
  std::size_t pickIndex() { return static_cast<std::size_t>(pick(0, int(live_.size()) - 1)); }
  double price(Side s) {
    const int t = (s == Side::Bid) ? pick(9'980, 10'000) : pick(10'001, 10'020);
    return t * kTick;
  }

  OrderBookManager& m_;
  std::mt19937 rng_;
  std::vector<Live> live_;
  std::uint64_t nextId_ = 1;
  std::uint32_t epoch_ = 0;
};

} // namespace

// After every group of messages sharing an event time, capture the live book;
// at the end, the book as of each of those times equals its capture.
TEST(ObAsOfJournal, TheBookAsOfEveryPastTimeEqualsTheBookLiveThen) {
  for (unsigned seed : {1u, 7u, 42u}) {
    SCOPED_TRACE("seed " + std::to_string(seed));
    auto m = newBooks(/*retentionNs=*/3'600'000'000'000LL);
    Stream s(*m, seed);
    std::mt19937 rng(seed * 31u);
    std::map<std::int64_t, ViewPair> captured;
    std::int64_t ts = kT0Ns;
    for (int i = 0; i < 1'500; ++i) {
      // 1..4 messages at one time, then the clock moves on.
      const int n = std::uniform_int_distribution<int>(1, 4)(rng);
      for (int k = 0; k < n; ++k) s.step(ts);
      captured[ts] = liveViews(*m);
      ts += std::uniform_int_distribution<std::int64_t>(1, 50)(rng) * kMsNs;
    }
    std::size_t checked = 0;
    for (const auto& [t, want] : captured) {
      const auto got = asOfViews(*m, t);
      expectSameView(want.per, got.per, "per as of " + std::to_string(t));
      expectSameView(want.agg, got.agg, "agg as of " + std::to_string(t));
      if (::testing::Test::HasFailure()) return;
      ++checked;
    }
    EXPECT_EQ(checked, 1'500u);
    // Between two message times the book is the earlier one's.
    const auto last = std::prev(captured.end(), 2);
    expectSameView(last->second.per, asOfViews(*m, last->first + 1).per, "between times");
  }
}

// A change that arrives late counts at its own event time: the book as of T
// holds exactly the changes at times <= T, whatever order they came in.
TEST(ObAsOfLate, ALateAddCountsAtItsOwnEventTime) {
  auto m = newBooks(3'600'000'000'000LL);
  struct Add { std::int64_t ts; std::uint64_t id; Side side; int ticks; std::uint64_t size; };
  // Arrival order: 300 arrives after 400 and 500; 450 after 600.
  const std::vector<Add> arrival = {
    {kT0Ns + 100, 1, Side::Bid, 9'990, 10}, {kT0Ns + 200, 2, Side::Ask, 10'010, 20},
    {kT0Ns + 400, 3, Side::Bid, 9'995, 30}, {kT0Ns + 500, 4, Side::Bid, 9'990, 40},
    {kT0Ns + 300, 5, Side::Bid, 9'998, 50}, {kT0Ns + 600, 6, Side::Ask, 10'005, 60},
    {kT0Ns + 450, 7, Side::Ask, 10'002, 70},
  };
  for (const auto& a : arrival) {
    ASSERT_TRUE(m->onAdd(kSym, a.id, a.side, a.ticks * kTick, a.size, a.id));
    m->noteChangeTime(kSym, static_cast<std::uint64_t>(a.ts));
  }
  for (std::int64_t t : {100, 200, 299, 300, 350, 400, 449, 450, 500, 600}) {
    SCOPED_TRACE("as of +" + std::to_string(t));
    auto only = newBooks(3'600'000'000'000LL);
    for (const auto& a : arrival)
      if (a.ts <= kT0Ns + t) {
        ASSERT_TRUE(only->onAdd(kSym, a.id, a.side, a.ticks * kTick, a.size, a.id));
        only->noteChangeTime(kSym, static_cast<std::uint64_t>(a.ts));
      }
    const auto want = liveViews(*only);
    const auto got = asOfViews(*m, kT0Ns + t);
    expectSameView(want.per, got.per, "per", /*withMeta=*/false);
    expectSameView(want.agg, got.agg, "agg", /*withMeta=*/false);
  }
}

// The history bound: changes older than the retention behind the newest are
// dropped, and a time below the floor throws rather than read a newer book.
TEST(ObAsOfBound, ATimeOlderThanTheHistoryKeptThrows) {
  const std::int64_t keep = 1'000 * kMsNs;   // one second of event time
  auto m = newBooks(keep);
  Stream s(*m, 5);
  std::map<std::int64_t, ViewPair> captured;
  std::int64_t ts = kT0Ns;
  for (int i = 0; i < 2'000; ++i) {
    s.step(ts);
    captured[ts] = liveViews(*m);
    ts += 10 * kMsNs;   // 20 s of event time in all
  }
  const std::int64_t newest = std::prev(captured.end())->first;
  const std::int64_t floor = m->asOfFloorNs(kSym);
  EXPECT_GT(floor, kT0Ns) << "history was trimmed";
  EXPECT_LE(floor, newest - keep) << "everything within the retention is kept";
  EXPECT_GE(floor, newest - keep - 10 * kMsNs) << "nothing far older than it is kept";
  for (const auto& [t, want] : captured) {
    if (t < floor) {
      EXPECT_THROW(m->buildDepthViewAsOf(kSym, 10, LadderView::PerOrder, t), std::out_of_range)
          << "as of " << t << " is below the floor " << floor;
    } else {
      expectSameView(want.per, asOfViews(*m, t).per, "kept, as of " + std::to_string(t));
    }
  }

  // Through the provider and the engine's registry: a throw, so a miss (the
  // read is empty), never the newest book.
  const auto bp = market::makeBookProvider(m);
  EXPECT_THROW(bp.getAsOf(kSym, "ob.best.bid.price", floor - 1), std::out_of_range);
  const std::string ns = "obasofbound";
  AtomicProviderRegistry::registerNamespace(ns,
      [bp](const std::string& sym, const std::string& k) { return bp.get(sym, "ob" + k.substr(k.find('.'))); },
      [bp](const std::string& sym, const std::string& k, std::int64_t t) {
        return bp.getAsOf(sym, "ob" + k.substr(k.find('.')), t);
      },
      engine::ComponentFillFn{});
  EXPECT_FALSE(AtomicProviderRegistry::tryResolveAsOf(kSym, ns + ".best.bid.price", floor - 1));
  EXPECT_TRUE(AtomicProviderRegistry::tryResolveAsOf(kSym, ns + ".best.bid.price", newest));
  AtomicProviderRegistry::forgetNamespaceForTest(ns);

  // No history kept at all: every as-of read throws.
  auto off = newBooks(0);
  EXPECT_THROW(off->buildDepthViewAsOf(kSym, 10, LadderView::PerOrder, kT0Ns), std::logic_error);
  EXPECT_THROW(market::makeBookProvider(off).getAsOf(kSym, "ob.best.bid.price", kT0Ns),
               std::logic_error);
}

// A replayed book (clear anchor required, ENC-1757) reads as no data as of a
// time before its first Clear; as of a time before a later Clear it reads the
// book that Clear emptied.
TEST(ObAsOfAnchor, BeforeTheFirstClearIsNoDataAndBeforeALaterOneIsTheOldBook) {
  auto m = newBooks(3'600'000'000'000LL);
  m->setRequireClearAnchor(true);
  const auto bp = market::makeBookProvider(m);
  auto add = [&](std::int64_t t, std::uint64_t id, int ticks) {
    ASSERT_TRUE(m->onAdd(kSym, id, Side::Bid, ticks * kTick, 10, id));
    m->noteChangeTime(kSym, static_cast<std::uint64_t>(kT0Ns + t));
  };
  add(10, 1, 9'000);                                  // partial: before any Clear
  m->onClear(kSym, 1, static_cast<std::uint64_t>(kT0Ns + 100));
  add(110, 2, 9'100);
  add(120, 3, 9'200);
  m->onClear(kSym, 2, static_cast<std::uint64_t>(kT0Ns + 200));
  add(210, 4, 9'300);

  EXPECT_TRUE(std::isnan(bp.getAsOf(kSym, "ob.best.bid.price", kT0Ns + 50)))
      << "before the first Clear the replayed book is no data";
  EXPECT_TRUE(std::isnan(bp.getAsOf(kSym, "ob.best.bid.price", kT0Ns + 100)))
      << "at the Clear the book is empty";
  EXPECT_DOUBLE_EQ(bp.getAsOf(kSym, "ob.best.bid.price", kT0Ns + 115), 91.0);
  EXPECT_DOUBLE_EQ(bp.getAsOf(kSym, "ob.best.bid.price", kT0Ns + 199), 92.0)
      << "as of before the second Clear: the book it emptied";
  EXPECT_DOUBLE_EQ(bp.getAsOf(kSym, "ob.meta.levels.bid", kT0Ns + 199), 2.0);
  EXPECT_DOUBLE_EQ(bp.getAsOf(kSym, "ob.meta.epoch", kT0Ns + 199), 1.0);
  EXPECT_DOUBLE_EQ(bp.getAsOf(kSym, "ob.meta.last_change_ms", kT0Ns + 199),
                   double((kT0Ns + 120) / kMsNs));
  EXPECT_DOUBLE_EQ(bp.getAsOf(kSym, "ob.best.bid.price", kT0Ns + 250), 93.0);
  EXPECT_DOUBLE_EQ(bp.getAsOf(kSym, "ob.meta.epoch", kT0Ns + 250), 2.0);
  EXPECT_DOUBLE_EQ(bp.get(kSym, "ob.best.bid.price"), 93.0);
}

// ---- Edge cases (ENC-1894 review) ----

namespace {
std::uint64_t at(std::int64_t ms) { return static_cast<std::uint64_t>(kT0Ns + ms * kMsNs); }
std::int64_t atI(std::int64_t ms) { return kT0Ns + ms * kMsNs; }
void addBid(OrderBookManager& m, std::uint64_t id, int ticks, std::int64_t ms) {
  ASSERT_TRUE(m.onAdd(kSym, id, Side::Bid, ticks * kTick, 10, id));
  m.noteChangeTime(kSym, at(ms));
}
} // namespace

// A change is in the book a moment before IngressApplier stamps its event
// time. In that window an as-of read must not see it (look-ahead).
TEST(ObAsOfEdge, AChangeNotYetStampedIsNotReadAhead) {
  auto m = newBooks(3'600'000'000'000LL);
  const auto bp = market::makeBookProvider(m);
  addBid(*m, 1, 9'000, 10'000);
  ASSERT_TRUE(m->onAdd(kSym, 2, Side::Bid, 99.0, 10, 2));   // stamped below, at 61s
  EXPECT_DOUBLE_EQ(bp.getAsOf(kSym, "ob.best.bid.price", atI(30'000)), 90.0);
  EXPECT_DOUBLE_EQ(bp.getAsOf(kSym, "ob.meta.levels.bid", atI(30'000)), 1.0);
  EXPECT_DOUBLE_EQ(bp.get(kSym, "ob.best.bid.price"), 99.0) << "the live read sees it";
  m->noteChangeTime(kSym, at(61'000));
  EXPECT_DOUBLE_EQ(bp.getAsOf(kSym, "ob.best.bid.price", atI(30'000)), 90.0);
  EXPECT_DOUBLE_EQ(bp.getAsOf(kSym, "ob.best.bid.price", atI(61'000)), 99.0);
}

// Untimed changes (time 0: ITCH before its session date) are never taken back
// out for any T > 0, so they are not kept: the journal stays bounded.
TEST(ObAsOfEdge, UntimedChangesAreNotKept) {
  auto m = newBooks(60'000 * kMsNs);
  for (std::uint64_t id = 1; id <= 20'000; ++id) {
    ASSERT_TRUE(m->onAdd(kSym, id, Side::Bid, 90.0, 10, id));
    m->noteChangeTime(kSym, 0);
    ASSERT_TRUE(m->onDelete(kSym, id, FeedScope{}));
    m->noteChangeTime(kSym, 0);
  }
  EXPECT_LE(m->asOfEntryCount(kSym), 2u);
  // Timed ones after them are kept, and read correctly.
  addBid(*m, 50'000, 9'100, 1'000);
  EXPECT_DOUBLE_EQ(market::makeBookProvider(m).getAsOf(kSym, "ob.best.bid.price", atI(1'000)),
                   91.0);
}

// A shallow read as of T whose top was changed after T: the as-of top-N comes
// from below the current top-N (levels added above it, one inside it removed).
TEST(ObAsOfEdge, AShallowReadBelowTheCurrentTop) {
  auto m = newBooks(3'600'000'000'000LL);
  addBid(*m, 1, 10'000, 1);
  addBid(*m, 2, 9'900, 2);
  addBid(*m, 3, 9'800, 3);
  addBid(*m, 4, 10'200, 10);
  addBid(*m, 5, 10'100, 11);
  ASSERT_TRUE(m->onDelete(kSym, 2, FeedScope{}));
  m->noteChangeTime(kSym, at(12));
  const auto v = m->buildDepthViewAsOf(kSym, 2, LadderView::PerOrder, atI(3));
  ASSERT_EQ(v.bids.size(), 2u);
  EXPECT_EQ(v.bids[0].price.ticks, 10'000);
  EXPECT_EQ(v.bids[1].price.ticks, 9'900);
  const auto now = m->buildDepthViewAsOf(kSym, 2, LadderView::PerOrder, atI(12));
  ASSERT_EQ(now.bids.size(), 2u);
  EXPECT_EQ(now.bids[0].price.ticks, 10'200);
  EXPECT_EQ(now.bids[1].price.ticks, 10'100);
}

// An add with the id of a resting order replaces it (OrderBook::addImpl): the
// level the old order left is journalled too.
TEST(ObAsOfEdge, AnAddReplacingARestingIdJournalsBothLevels) {
  auto m = newBooks(3'600'000'000'000LL);
  addBid(*m, 7, 9'000, 1);
  addBid(*m, 7, 9'100, 2);   // same id, new price
  const auto live = liveViews(*m);
  ASSERT_EQ(live.per.bids.size(), 1u);
  const auto before = m->buildDepthViewAsOf(kSym, kDeep, LadderView::PerOrder, atI(1));
  ASSERT_EQ(before.bids.size(), 1u);
  EXPECT_EQ(before.bids[0].price.ticks, 9'000);
  expectSameView(live.per, asOfViews(*m, atI(2)).per, "after the re-add");
}

// Snapshots replace a ladder wholesale (untimed: at the last stamped time).
TEST(ObAsOfEdge, SnapshotsAreJournalled) {
  auto m = newBooks(3'600'000'000'000LL);
  addBid(*m, 1, 9'000, 1);
  addBid(*m, 2, 9'100, 2);
  auto ref = newBooks(3'600'000'000'000LL);
  addBid(*ref, 1, 9'000, 1);
  const auto wantAtOne = liveViews(*ref);

  Order o; o.id = 9; o.side = Side::Bid; o.price = Price{9'500}; o.size = 30; o.priority = 9;
  m->onSnapshotPerOrder(kSym, {o});
  m->onSnapshotAggregated(kSym, {{Side::Ask, 101.0, 70, 3u}});
  const auto afterSnaps = liveViews(*m);
  addBid(*m, 3, 9'200, 5);
  const auto atFive = liveViews(*m);

  expectSameView(wantAtOne.per, asOfViews(*m, atI(1)).per, "before the snapshots", false);
  expectSameView(wantAtOne.agg, asOfViews(*m, atI(1)).agg, "before the snapshots", false);
  expectSameView(afterSnaps.per, asOfViews(*m, atI(2)).per, "snapshots at the last time");
  expectSameView(afterSnaps.agg, asOfViews(*m, atI(2)).agg, "snapshots at the last time");
  expectSameView(atFive.per, asOfViews(*m, atI(5)).per, "after");
}

// onReset moves the epoch with no level change; ob.meta.epoch follows it.
TEST(ObAsOfEdge, AResetsEpochIsReadAsOfTheNewestTime) {
  auto m = newBooks(3'600'000'000'000LL);
  addBid(*m, 1, 9'000, 1);
  m->onReset(kSym, 4);
  EXPECT_EQ(m->buildDepthViewAsOf(kSym, 1, LadderView::PerOrder, atI(1)).epoch, 4u);
  EXPECT_EQ(m->buildDepthView(kSym, 1, LadderView::PerOrder).epoch, 4u);
}

// ---- THE ACCEPTANCE: bars through a real Dispatcher and BucketTime ----

namespace {

struct Sent { std::int64_t bucketMs; std::int64_t watermarkNs; double value; };

// One market message in time: a trade tick (the bar clock) or a book change.
struct Msg {
  std::int64_t ms;          // after kT0
  bool tick;
  int bidTicks = 0;         // book change: a bid order at this price ...
  std::uint64_t id = 0;     // ... with this id; bidTicks == 0 deletes `id`
};

// Bars of the best bid, sampled under BucketTime. `ns` is a test namespace
// served by BookProvider (key "ns.rest" read as "ob.rest").
std::string barsJson(const std::string& ns) {
  return std::string(R"({"key":1,"streamKey":"NVDA","field":"px",
    "node":{"type":"BucketTime","ms":60000,
            "child":{"type":"AtomicAccessor","streamKey":"NVDA","field":")") +
         ns + R"(.best.bid.price"}}})";
}

std::vector<Sent> runBars(const std::vector<Msg>& msgs, bool withAsOf) {
  static std::atomic<int> n{0};
  const std::string ns = "obasofbars" + std::to_string(n.fetch_add(1));
  auto books = newBooks(3'600'000'000'000LL);
  const auto bp = market::makeBookProvider(books);
  auto asOb = [](const std::string& k) { return "ob" + k.substr(k.find('.')); };
  AtomicProviderRegistry::ProviderFn plain =
      [bp, asOb](const std::string& s, const std::string& k) { return bp.get(s, asOb(k)); };
  if (withAsOf) {
    AtomicProviderRegistry::registerNamespace(ns, plain,
        [bp, asOb](const std::string& s, const std::string& k, std::int64_t t) {
          return bp.getAsOf(s, asOb(k), t);
        },
        engine::ComponentFillFn{});
  } else {
    AtomicProviderRegistry::registerNamespace(ns, plain);
  }

  AtomicStore store;
  Dispatcher disp(/*threadPool=*/nullptr, &store);
  tree::Deps deps;
  deps.store = &store;
  deps.dispatcher = &disp;
  std::vector<Sent> sent;
  auto responder = std::make_shared<nodes::Responder>(
      [&sent](const server::RequestKey&, const StreamValue& sv) {
        const double* d = std::get_if<double>(&sv.value);
        sent.push_back(Sent{sv.bucketStartMs ? sv.bucketStartMs - kT0Ns / kMsNs : -1,
                            sv.watermarkNs, d ? *d : std::nan("")});
      },
      server::RequestKey{1});
  rapidjson::Document d;
  const std::string json = barsJson(ns);
  d.Parse(json.c_str());
  EXPECT_FALSE(d.HasParseError()) << json;
  auto chain = tree::buildForRequest(d, deps, responder);
  for (const auto& msg : msgs) {
    const std::int64_t t = kT0Ns + msg.ms * kMsNs;
    if (msg.tick) {
      auto payload = std::make_shared<rapidjson::Document>();
      payload->SetObject();
      payload->AddMember("px", 100.0, payload->GetAllocator());
      Event ev;
      ev.symbol = kSym;
      ev.payload = payload;
      ev.eventTimeNs = t;
      disp.onTick(ev);
    } else {
      const bool ok = msg.bidTicks
          ? books->onAdd(kSym, msg.id, Side::Bid, msg.bidTicks * kTick, 10, msg.id)
          : books->onDelete(kSym, msg.id, FeedScope{});
      EXPECT_TRUE(ok);
      books->noteChangeTime(kSym, static_cast<std::uint64_t>(t));
    }
  }
  for (auto& node : chain.keepAlive) if (node) node->shutdown();
  if (chain.head) chain.head->shutdown();
  AtomicProviderRegistry::forgetNamespaceForTest(ns);
  return sent;
}

std::map<std::int64_t, double> merged(const std::vector<Sent>& sent) {
  std::map<std::int64_t, Sent> m;
  for (const auto& s : sent) {
    auto it = m.find(s.bucketMs);
    if (it == m.end() || s.watermarkNs > it->second.watermarkNs) m[s.bucketMs] = s;
  }
  std::map<std::int64_t, double> out;
  for (const auto& [k, s] : m) out[k] = s.value;
  return out;
}

// Live arrival: the best bid is 90 from 10s, 91 from 45s, and 99 from 61s
// (minute 1). Minute 0 closes on the 62s tick, after the 61s change is in the
// book; then a 50s tick arrives late and re-fires minute 0. 120s closes
// minute 1.
const std::vector<Msg> kLive = {
  {0, true}, {10'000, false, 9'000, 1}, {30'000, true}, {45'000, false, 9'100, 2},
  {61'000, false, 9'900, 3}, {62'000, true}, {50'000, true}, {120'000, true},
};

std::vector<Msg> inEventTimeOrder(std::vector<Msg> v) {
  std::stable_sort(v.begin(), v.end(), [](const Msg& a, const Msg& b) { return a.ms < b.ms; });
  return v;
}

} // namespace

TEST(ObAsOfBars, ABarReadsTheBookAsOfItsOwnLastEventTimeNotTheNewerBook) {
  const auto sent = runBars(kLive, /*withAsOf=*/true);
  std::vector<double> minute0;
  for (const auto& s : sent) if (s.bucketMs == 0) minute0.push_back(s.value);
  ASSERT_EQ(minute0.size(), 2u) << "minute 0 closes once and re-fires for the 50s straggler";
  EXPECT_DOUBLE_EQ(minute0[0], 90.0)
      << "minute 0 read the book as of its last event (30s), not the 61s book (99)";
  EXPECT_DOUBLE_EQ(minute0[1], 91.0)
      << "the re-fired minute 0 read the book as of 50s, not the newer book (99)";
  const auto live = merged(sent);
  ASSERT_EQ(live.size(), 2u);
  EXPECT_DOUBLE_EQ(live.at(0), 91.0);
  EXPECT_DOUBLE_EQ(live.at(60'000), 99.0);

  // Replay: the same messages in event-time order, as a fill reads L1.
  EXPECT_EQ(merged(runBars(inEventTimeOrder(kLive), true)), live) << "live equals the fill";
}

// The control: the same provider with no as-of lookup reads the newest book,
// so minute 0 shows minute 1's bid. This is what ENC-1894 removes.
TEST(ObAsOfBars, ControlWithoutTheAsOfLookupMinuteZeroReadsTheNewerBook) {
  const auto live = merged(runBars(kLive, /*withAsOf=*/false));
  ASSERT_EQ(live.size(), 2u);
  EXPECT_DOUBLE_EQ(live.at(0), 99.0);
}

namespace {
constexpr std::int64_t kNsPerSec = 1'000'000'000;
}

// ENC-1909: as of T AS KNOWN AT A MARK. A change that arrives after the mark
// is taken back out whatever its time (here one stamped before T), an
// unstamped change is never known, and a finished change is announced to the
// symbol's subscribers with its time, after the lock is released.
TEST(ObAsOfKnown, AMarkHidesWhatArrivedAfterItAndTheChangeIsAnnounced) {
  auto m = newBooks(60 * 60 * kNsPerSec);
  std::vector<std::int64_t> heard;
  const auto sub = m->subscribeAsOfChanges(kSym, [&](std::int64_t ts) {
    // No lock of the manager is held: a read from the callback works.
    (void)m->asOfKnownMark(kSym);
    heard.push_back(ts);
  });
  ASSERT_TRUE(m->onAdd(kSym, 1, Side::Bid, 100.00, 10, 0));
  m->noteChangeTime(kSym, kT0Ns + 1 * kNsPerSec);
  ASSERT_EQ(heard, std::vector<std::int64_t>{kT0Ns + 1 * kNsPerSec});

  // Applied, not yet stamped: not known at a mark taken now.
  ASSERT_TRUE(m->onAdd(kSym, 2, Side::Bid, 100.00, 5, 0));
  const auto mark = m->asOfKnownMark(kSym);
  m->noteChangeTime(kSym, kT0Ns + 2 * kNsPerSec);
  // Late: stamped before T, arriving after the mark.
  ASSERT_TRUE(m->onAdd(kSym, 3, Side::Bid, 100.00, 7, 0));
  m->noteChangeTime(kSym, kT0Ns + 3 * kNsPerSec);
  EXPECT_EQ(heard.size(), 3u);
  EXPECT_EQ(heard.back(), kT0Ns + 3 * kNsPerSec);

  const std::int64_t t = kT0Ns + 10 * kNsPerSec;
  const auto known = m->buildDepthViewAsOf(kSym, kDeep, LadderView::PerOrder, t, mark);
  ASSERT_EQ(known.bids.size(), 1u);
  EXPECT_EQ(known.bids[0].size, 10u) << "a change after the mark was read";
  const auto now = m->buildDepthViewAsOf(kSym, kDeep, LadderView::PerOrder, t);
  ASSERT_EQ(now.bids.size(), 1u);
  EXPECT_EQ(now.bids[0].size, 22u);
  // A mark taken now knows all three.
  const auto all = m->buildDepthViewAsOf(kSym, kDeep, LadderView::PerOrder, t,
                                         m->asOfKnownMark(kSym));
  EXPECT_EQ(all.bids.at(0).size, 22u);

  m->unsubscribeAsOfChanges(kSym, sub);
  ASSERT_TRUE(m->onAdd(kSym, 4, Side::Ask, 100.05, 1, 0));
  m->noteChangeTime(kSym, kT0Ns + 4 * kNsPerSec);
  EXPECT_EQ(heard.size(), 3u) << "announced after unsubscribe";
}

// A mark whose later changes the retention dropped cannot be answered: the
// read throws rather than answer with a book it can no longer take back.
TEST(ObAsOfKnown, AMarkOlderThanTheHistoryKeptThrows) {
  auto m = newBooks(10 * kNsPerSec);
  ASSERT_TRUE(m->onAdd(kSym, 1, Side::Bid, 100.00, 10, 0));
  m->noteChangeTime(kSym, kT0Ns + 1 * kNsPerSec);
  const auto mark = m->asOfKnownMark(kSym);
  for (int i = 2; i < 40; ++i) {
    ASSERT_TRUE(m->onAdd(kSym, static_cast<std::uint64_t>(i), Side::Bid, 100.00, 1, 0));
    m->noteChangeTime(kSym, kT0Ns + i * kNsPerSec);
  }
  EXPECT_THROW((void)m->buildDepthViewAsOf(kSym, kDeep, LadderView::PerOrder,
                                           kT0Ns + 39 * kNsPerSec, mark),
               std::out_of_range);
}
