// ENC-1817 (design from ENC-1028): `bid`, `ask` and `spread` on the ITCH path,
// asserted against messages the hosted feed actually sent
// (tests/feed/itch_live_capture.ndjson, see the .README beside it).
//
// What these pin:
//
//  1. WHERE BID/ASK COME FROM. No ITCH message type carries a top-of-book
//     field, so they come from the reconstructed book, sampled when the tick
//     is dispatched (IngressApplier::injectTopOfBook). A tap computer
//     re-reads the book inside compute() and requires exact agreement, so
//     this is an assertion about real book state rather than a constant.
//
//  2. ABSENT IS NEVER ZERO. 0 is a plausible price. A side with no liquidity,
//     a stale book, or a symbol with no book leaves `bid`/`ask`/`spread`
//     unset (AtomicStore::get answers nullopt). Conversely a reported 0 is a
//     value and is stored.
//
//  3. NO TIMESTAMP WITHOUT A DATE FROM THE DATA. ITCH stamps nanoseconds since
//     midnight and the feed carries no date, so the `timestamp` atomic stays
//     absent on this path until a data-borne date source exists.
//
// `spread` is asserted as `ask - bid` exactly, never `> 0`: feed-simulator
// publishes crossing add_order frames (see the README).

#include "krn/AtomicStore.hpp"
#include "krn/Dispatcher.hpp"
#include "krn/Event.hpp"
#include "krn/FunctionRegistry.hpp"
#include "krn/market/MarketTA.hpp"
#include "krn/StreamValue.hpp"
#include "krn/book/OrderBookManager.hpp"
#include "krn/engine/IEventComputer.hpp"
#include "krn/feed/FeedEvent.hpp"
#include "krn/feed/IngressApplier.hpp"
#include "krn/feed/ItchAdapter.hpp"
#include "krn/market/MarketFieldMap.hpp"
#include "krn/nodes/INode.hpp"
#include "krn/rt/ThreadPool.hpp"
#include "krn/util/Config.hpp"

#include <gtest/gtest.h>
#include <rapidjson/document.h>

#include <cmath>
#include <cstdint>
#include <fstream>
#include <memory>
#include <mutex>
#include <optional>
#include <set>
#include <string>
#include <variant>
#include <vector>

using namespace krn;

namespace {

constexpr const char* kSymbol = "BLITZ";   // the capture's one symbol

// A fixed clock for the adapter's flow-event dating, so nothing here reads the
// wall clock. 2026-10-04T12:35:00Z, the capture's time.
constexpr std::uint64_t kSec      = 1'000'000'000ULL;
constexpr std::uint64_t kCaptureT = (1'791'072'000ULL + 45'300ULL) * kSec;

feed::ItchAdapter fixedClockAdapter() {
  feed::ItchAdapter::Options o;
  o.wallClockNs = [] { return kCaptureT; };
  return feed::ItchAdapter(std::move(o));
}

// A missing fixture is a failure, never a skip: a skipped data test reads as
// a pass in ctest's summary.
std::vector<std::string> loadCapture() {
  const std::string path =
      std::string(KRN_COMMON_SOURCE_DIR) + "/tests/feed/itch_live_capture.ndjson";
  std::ifstream in(path);
  if (!in) {
    ADD_FAILURE() << "fixture not found: " << path;
    return {};
  }
  std::vector<std::string> lines;
  std::string line;
  while (std::getline(in, line)) {
    if (!line.empty()) lines.push_back(line);
  }
  return lines;
}

std::string typeOf(const std::string& line) {
  rapidjson::Document d;
  d.Parse(line.c_str());
  if (d.HasParseError() || !d.IsObject() || !d.HasMember("type") || !d["type"].IsString())
    return {};
  return d["type"].GetString();
}

// Observes every tick the real path dispatches and re-reads the book at that
// instant. Dispatcher::onTick runs computers synchronously on the caller.
struct TickObs {
  std::optional<double> bid, ask;          // what the tick carried
  std::optional<double> bookBid, bookAsk;  // the book at dispatch time
};

class TickTap : public engine::IEventComputer {
public:
  explicit TickTap(const OrderBookManager* obm) : obm_(obm) {}
  std::string_view eventType() const override { return "tick"; }
  void compute(const std::string& symbol, const engine::FieldSource& f,
               engine::ComputeContext&) override {
    TickObs o;
    double v = 0.0;
    // NaN is "this side was reported and is now unknown" (test 10).
    if (f.tryGetNumber("bid", v) && !std::isnan(v)) o.bid = v;
    if (f.tryGetNumber("ask", v) && !std::isnan(v)) o.ask = v;
    o.bookBid = obm_->bestBid(symbol);
    o.bookAsk = obm_->bestAsk(symbol);
    std::lock_guard<std::mutex> lk(mx_);
    obs_.push_back(o);
  }
  std::vector<TickObs> snapshot() const {
    std::lock_guard<std::mutex> lk(mx_);
    return obs_;
  }
private:
  const OrderBookManager* obm_;
  mutable std::mutex      mx_;
  std::vector<TickObs>    obs_;
};

// The real ingress below the socket: ItchAdapter -> IngressApplier ->
// OrderBookManager + Dispatcher -> MarketTickComputer with the production
// default MarketFieldMap (nothing configured by hand).
struct Harness {
  util::Config                 cfg;
  AtomicStore                  store;
  rt::ThreadPool               pool{2};
  OrderBookManager             obm;
  std::unique_ptr<Dispatcher>  dispatcher;
  TickTap*                     tap = nullptr;
  feed::ItchAdapter            adapter = fixedClockAdapter();
  std::unique_ptr<feed::IngressApplier> applier;

  explicit Harness(bool namespaceByField = false) {
    registerBuiltinFunctions();
    cfg.atomicKeyNamespaceByField = namespaceByField;
    dispatcher = std::make_unique<Dispatcher>(&pool, &store, cfg);
    dispatcher->addComputer(std::make_unique<MarketTickComputer>(cfg, market::MarketFieldMap{}));
    auto t = std::make_unique<TickTap>(&obm);
    tap = t.get();
    dispatcher->addComputer(std::move(t));
    applier = std::make_unique<feed::IngressApplier>(dispatcher.get(), &obm);
  }

  void feed(const std::vector<std::string>& lines) {
    for (const auto& l : lines) {
      auto events = adapter.translate(l);
      applier->apply(events);
    }
    pool.drain();
  }

  std::optional<double> num(const char* field) const {
    auto v = store.get(kSymbol, field);
    if (!v || !std::holds_alternative<double>(*v)) return std::nullopt;
    return std::get<double>(*v);
  }
};

class RecordingNode : public INode {
public:
  void onValue(const StreamValue&) override {
    std::lock_guard<std::mutex> lk(mx_);
    ++n_;
  }
  void shutdown() noexcept override {}
  int count() const {
    std::lock_guard<std::mutex> lk(mx_);
    return n_;
  }
private:
  mutable std::mutex mx_;
  int n_ = 0;
};

} // namespace

// 1. bid/ask are the reconstructed book's best at tick time, and move.
TEST(ItchAtomicsTest, BidAskAreTheReconstructedBooksBestAtTickTime) {
  const auto lines = loadCapture();
  ASSERT_FALSE(lines.empty());

  Harness h;
  h.feed(lines);
  const auto obs = h.tap->snapshot();
  ASSERT_GT(obs.size(), 10u) << "too few ticks from the capture";

  std::size_t twoSided = 0;
  std::set<double> bids;
  for (const auto& o : obs) {
    EXPECT_EQ(o.bid.has_value(), o.bookBid.has_value());
    EXPECT_EQ(o.ask.has_value(), o.bookAsk.has_value());
    if (o.bid && o.bookBid) { EXPECT_DOUBLE_EQ(*o.bid, *o.bookBid); bids.insert(*o.bid); }
    if (o.ask && o.bookAsk) EXPECT_DOUBLE_EQ(*o.ask, *o.bookAsk);
    if (o.bid && o.ask) ++twoSided;
  }
  EXPECT_GT(twoSided, 10u) << "almost no two-sided tick";
  EXPECT_GT(bids.size(), 3u) << "the bid never moved: a constant, not book data";
  for (double b : bids) EXPECT_GT(b, 1.0) << "bid " << b << " is not a price";

  // The stored atomics equal the last tick's, and spread is exactly ask - bid.
  const TickObs& last = obs.back();
  ASSERT_TRUE(last.bid && last.ask) << "the capture's last tick is one-sided";
  const auto bid = h.num("bid"), ask = h.num("ask"), spr = h.num("spread");
  ASSERT_TRUE(bid && ask && spr) << "bid/ask/spread atomics were not written";
  EXPECT_DOUBLE_EQ(*bid, *last.bid);
  EXPECT_DOUBLE_EQ(*ask, *last.ask);
  EXPECT_DOUBLE_EQ(*spr, *ask - *bid);
}

// 2. The premise behind (1): no captured ITCH frame carries a top-of-book field.
TEST(ItchAtomicsTest, NoItchMessageTypeCarriesABidOrAnAsk) {
  const auto lines = loadCapture();
  ASSERT_FALSE(lines.empty());
  std::set<std::string> types;
  for (const auto& l : lines) {
    rapidjson::Document d;
    d.Parse(l.c_str());
    ASSERT_FALSE(d.HasParseError()) << l;
    ASSERT_TRUE(d.IsObject());
    types.insert(typeOf(l));
    for (const char* k : {"bid", "ask", "bidPrice", "askPrice", "bestBid", "bestAsk", "spread"})
      EXPECT_FALSE(d.HasMember(k)) << "a captured frame carries `" << k << "`: " << l;
  }
  EXPECT_GE(types.size(), 5u) << "capture covers too few message types";
}

// 3. Real `trade` frames with every book-building frame withheld: ticks reach
//    the store, the book is empty, and bid/ask/spread are absent, not 0.
TEST(ItchAtomicsTest, AbsentBookLeavesBidAskUnsetRatherThanZero) {
  std::vector<std::string> trades;
  for (const auto& l : loadCapture())
    if (typeOf(l) == "trade") trades.push_back(l);
  ASSERT_GT(trades.size(), 10u);

  Harness h;
  h.feed(trades);
  const auto last = h.num("lastPrice");
  ASSERT_TRUE(last.has_value()) << "no tick reached the store; absence proves nothing";
  EXPECT_GT(*last, 1.0);
  for (const char* f : {"bid", "ask", "spread"})
    EXPECT_FALSE(h.store.get(kSymbol, f).has_value()) << "`" << f << "` written with no book";
  for (const auto& o : h.tap->snapshot()) {
    EXPECT_FALSE(o.bid.has_value());
    EXPECT_FALSE(o.ask.has_value());
  }
}

// 4. One-sided book: the present side is written, the other and spread are not.
TEST(ItchAtomicsTest, OneSidedBookWritesOnlyThePresentSide) {
  Harness h;
  std::vector<feed::FeedEvent> frame;
  frame.push_back(feed::ObAddEvent{"ONE", 1, Side::Bid, 10.25, 100, 0});
  auto tick = std::make_shared<rapidjson::Document>();
  tick->SetObject();
  tick->AddMember("lastPrice", 10.30, tick->GetAllocator());
  frame.push_back(feed::TickEvent{"ONE", tick});
  h.applier->apply(frame);
  h.pool.drain();

  const auto bid = h.store.get("ONE", "bid");
  ASSERT_TRUE(bid.has_value());
  EXPECT_DOUBLE_EQ(std::get<double>(*bid), 10.25);
  EXPECT_FALSE(h.store.get("ONE", "ask").has_value());
  EXPECT_FALSE(h.store.get("ONE", "spread").has_value());
}

// 5. A stale (gap-gated) book's top is not current, so nothing is injected.
TEST(ItchAtomicsTest, StaleBookInjectsNothing) {
  Harness h;
  {
    std::vector<feed::FeedEvent> frame;
    frame.push_back(feed::ObAddEvent{"STL", 1, Side::Bid, 20.00, 100, 0});
    frame.push_back(feed::ObAddEvent{"STL", 2, Side::Ask, 20.10, 100, 0});
    h.applier->apply(frame);
  }
  ASSERT_TRUE(h.obm.bestBid("STL").has_value());
  ASSERT_TRUE(h.obm.onSeq("STL", 1));
  ASSERT_FALSE(h.obm.onSeq("STL", 5));   // gap -> stale
  ASSERT_TRUE(h.obm.isStale("STL"));

  std::vector<feed::FeedEvent> frame;
  auto tick = std::make_shared<rapidjson::Document>();
  tick->SetObject();
  tick->AddMember("lastPrice", 20.05, tick->GetAllocator());
  frame.push_back(feed::TickEvent{"STL", tick});
  h.applier->apply(frame);
  h.pool.drain();

  ASSERT_TRUE(h.store.get("STL", "lastPrice").has_value());
  for (const char* f : {"bid", "ask", "spread"})
    EXPECT_FALSE(h.store.get("STL", f).has_value()) << "`" << f << "` from a stale book";
}

// 6. A source that already reports bid/ask keeps its own values, and a
//    reported 0 is a value, not "absent".
TEST(ItchAtomicsTest, ReportedBidAskWinAndZeroIsAValue) {
  Harness h;
  {
    std::vector<feed::FeedEvent> frame;
    frame.push_back(feed::ObAddEvent{"REP", 1, Side::Bid, 5.00, 100, 0});
    frame.push_back(feed::ObAddEvent{"REP", 2, Side::Ask, 5.50, 100, 0});
    h.applier->apply(frame);
  }
  std::vector<feed::FeedEvent> frame;
  auto tick = std::make_shared<rapidjson::Document>();
  tick->SetObject();
  auto& a = tick->GetAllocator();
  tick->AddMember("lastPrice", 5.20, a);
  tick->AddMember("bid", 0.0, a);
  tick->AddMember("ask", 5.25, a);
  frame.push_back(feed::TickEvent{"REP", tick});
  h.applier->apply(frame);
  h.pool.drain();

  const auto bid = h.store.get("REP", "bid");
  const auto ask = h.store.get("REP", "ask");
  const auto spr = h.store.get("REP", "spread");
  ASSERT_TRUE(bid.has_value()) << "a reported 0 bid was treated as absent";
  ASSERT_TRUE(ask.has_value());
  ASSERT_TRUE(spr.has_value());
  EXPECT_DOUBLE_EQ(std::get<double>(*bid), 0.0);
  EXPECT_DOUBLE_EQ(std::get<double>(*ask), 5.25);
  EXPECT_DOUBLE_EQ(std::get<double>(*spr), 5.25);
}

// 7. The feed carries no date, so no `timestamp` atomic is written on the
//    ITCH path: absent, never a wall-clock or 1970-based guess.
TEST(ItchAtomicsTest, TimestampStaysAbsentWithoutADataDate) {
  const auto lines = loadCapture();
  ASSERT_FALSE(lines.empty());
  Harness h;
  h.feed(lines);
  ASSERT_TRUE(h.store.get(kSymbol, "lastPrice").has_value());
  EXPECT_FALSE(h.store.get(kSymbol, "timestamp").has_value());
}

// 8. Known defect, pinned: bare `spread` collides with the FunctionMap builtin
//    of the same name. A Listener on bare `spread`, with any subscribed field
//    the tick carries (here `lastPrice`), makes
//    Dispatcher::computeAndStoreAtomics compute the builtin over that field's
//    history and set() it under bare `spread`, after MarketTickComputer wrote
//    `ask - bid`. The mitigation, atomicKeyNamespaceByField, stores the builtin
//    as `lastPrice.spread` and leaves bare `spread` as the quote spread.
//    Without a `spread` subscriber the builtin is not computed (ENC-792/M10).
TEST(ItchAtomicsTest, BareSpreadCollidesWithTheBuiltinUnlessNamespaced) {
  const auto lines = loadCapture();
  ASSERT_FALSE(lines.empty());
  const auto subscribe = [](Harness& h) {
    auto onPrice  = std::make_shared<RecordingNode>();
    auto onSpread = std::make_shared<RecordingNode>();
    h.dispatcher->registerListener(kSymbol, "lastPrice", onPrice);
    h.dispatcher->registerListener(kSymbol, "spread", onSpread);
    return std::make_pair(onPrice, onSpread);
  };
  {
    Harness h;
    auto [onPrice, onSpread] = subscribe(h);
    h.feed(lines);
    ASSERT_GT(onPrice->count(), 0) << "the Listener never fired";
    ASSERT_GT(onSpread->count(), 0) << "the builtin was never computed";
    const auto bid = h.num("bid"), ask = h.num("ask"), spr = h.num("spread");
    ASSERT_TRUE(bid && ask && spr);
    EXPECT_NE(*spr, *ask - *bid)
        << "bare `spread` equals ask - bid: if the collision is fixed, invert this";
  }
  {
    Harness h(/*namespaceByField=*/true);
    auto [onPrice, onSpread] = subscribe(h);
    h.feed(lines);
    ASSERT_GT(onPrice->count(), 0);
    const auto bid = h.num("bid"), ask = h.num("ask"), spr = h.num("spread");
    ASSERT_TRUE(bid && ask && spr);
    EXPECT_DOUBLE_EQ(*spr, *ask - *bid);
    EXPECT_TRUE(h.store.get(kSymbol, "lastPrice.spread").has_value())
        << "the builtin did not move to `lastPrice.spread`";
  }
}

// 9. The hosted feed can deliver a symbol's adds before its stock_directory.
//    The book quantizes each add with the symbol's tick size, so that size
//    must be in force first: an order booked at the 1e-4 default and read at
//    0.01 is 100x its price. The capture with its directory withheld, and
//    with it moved mid-stream, must give the same bids as the capture itself.
TEST(ItchAtomicsTest, AddsBeforeTheStockDirectoryAreBookedAtTheRightPrice) {
  const auto lines = loadCapture();
  ASSERT_FALSE(lines.empty());
  std::vector<std::string> noDir, dirMid;
  std::string dir;
  for (const auto& l : lines) {
    if (typeOf(l) == "stock_directory") { dir = l; continue; }
    noDir.push_back(l);
  }
  ASSERT_FALSE(dir.empty()) << "capture has no stock_directory";
  // dirMid is the regression case: adds booked before the directory arrives
  // must not be re-read at its tick size. noDir checks the fix changes no bid.
  dirMid = noDir;
  dirMid.insert(dirMid.begin() + static_cast<std::ptrdiff_t>(noDir.size() / 2), dir);

  const auto bidsOf = [](const std::vector<std::string>& frames) {
    Harness h;
    h.feed(frames);
    std::vector<std::optional<double>> out;
    for (const auto& o : h.tap->snapshot()) out.push_back(o.bid);
    return out;
  };
  const auto want = bidsOf(lines);
  ASSERT_GT(want.size(), 10u);
  EXPECT_EQ(bidsOf(noDir), want) << "directory withheld";
  EXPECT_EQ(bidsOf(dirMid), want) << "directory mid-stream";
}

namespace {
std::shared_ptr<rapidjson::Document> priceTick(double px) {
  auto t = std::make_shared<rapidjson::Document>();
  t->SetObject();
  t->AddMember("lastPrice", px, t->GetAllocator());
  return t;
}
bool isNaN(const AtomicStore& st, const char* sym, const char* f) {
  auto v = st.get(sym, f);
  return v && std::holds_alternative<double>(*v) && std::isnan(std::get<double>(*v));
}
} // namespace

// 10. A side that had a price and then empties must not keep serving that
//     price: AtomicStore cannot unset, so it becomes NaN (unknown, sent to
//     clients as null), and so does spread. The other side stays current.
TEST(ItchAtomicsTest, EmptiedSideBecomesUnknownNotItsLastPrice) {
  Harness h;
  {
    std::vector<feed::FeedEvent> f;
    f.push_back(feed::ObAddEvent{"EMP", 1, Side::Bid, 10.25, 100, 0});
    f.push_back(feed::ObAddEvent{"EMP", 2, Side::Ask, 10.30, 100, 0});
    f.push_back(feed::TickEvent{"EMP", priceTick(10.27)});
    h.applier->apply(f);
  }
  ASSERT_TRUE(h.store.get("EMP", "bid").has_value());
  {
    std::vector<feed::FeedEvent> f;
    f.push_back(feed::ObDeleteEvent{"EMP", 1});
    f.push_back(feed::ObAddEvent{"EMP", 3, Side::Ask, 10.28, 100, 0});
    f.push_back(feed::TickEvent{"EMP", priceTick(10.28)});
    h.applier->apply(f);
  }
  h.pool.drain();
  ASSERT_FALSE(h.obm.bestBid("EMP").has_value());
  EXPECT_TRUE(isNaN(h.store, "EMP", "bid")) << "the emptied bid kept its last price";
  EXPECT_TRUE(isNaN(h.store, "EMP", "spread")) << "spread mixes a live ask and a dead bid";
  const auto ask = h.store.get("EMP", "ask");
  ASSERT_TRUE(ask.has_value());
  EXPECT_DOUBLE_EQ(std::get<double>(*ask), 10.28);

  // Liquidity returns: the side is a price again.
  {
    std::vector<feed::FeedEvent> f;
    f.push_back(feed::ObAddEvent{"EMP", 4, Side::Bid, 10.20, 100, 0});
    f.push_back(feed::TickEvent{"EMP", priceTick(10.24)});
    h.applier->apply(f);
  }
  h.pool.drain();
  EXPECT_DOUBLE_EQ(std::get<double>(*h.store.get("EMP", "bid")), 10.20);
  EXPECT_DOUBLE_EQ(std::get<double>(*h.store.get("EMP", "spread")), 10.28 - 10.20);
}

// 11. After a sequence gap the book is stale, so its pre-gap top must not be
//     served as current: both sides and spread become NaN.
TEST(ItchAtomicsTest, PreGapPriceIsNotServedAfterAGap) {
  Harness h;
  {
    std::vector<feed::FeedEvent> f;
    f.push_back(feed::ObAddEvent{"GAP", 1, Side::Bid, 20.00, 100, 0});
    f.push_back(feed::ObAddEvent{"GAP", 2, Side::Ask, 20.10, 100, 0});
    f.push_back(feed::TickEvent{"GAP", priceTick(20.05)});
    h.applier->apply(f);
  }
  ASSERT_TRUE(h.store.get("GAP", "bid").has_value());
  ASSERT_TRUE(h.obm.onSeq("GAP", 1));
  ASSERT_FALSE(h.obm.onSeq("GAP", 5));
  {
    std::vector<feed::FeedEvent> f;
    f.push_back(feed::TickEvent{"GAP", priceTick(25.00)});
    h.applier->apply(f);
  }
  h.pool.drain();
  for (const char* k : {"bid", "ask", "spread"})
    EXPECT_TRUE(isNaN(h.store, "GAP", k)) << "`" << k << "` still serves the pre-gap value";
}
