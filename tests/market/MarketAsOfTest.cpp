// ENC-1886 (chart-fill SPEC M6, D-g history = live; krn ENC-1843).
//
// THE MARKET TA COMPUTER WRITES AS OF EVENT TIME. krn ENC-1843 made the
// Dispatcher refuse a live tree whose clock re-reads bars (a `BucketTime` over
// a pull child), and the fill walk refuse every tree, while a registered
// computer does not declare `FillDeclaration::asOfWrites`. MarketTickComputer
// now keeps its ticks in event-time order, rewrites every later version a late
// tick changed, and declares it.
//
// Two halves:
//   * `MarketAsOfLateTick`: the computer alone, against a store with
//     lookbacks declared on every output key. The same ticks fed once in
//     arrival order with stragglers (live) and once in event-time order (the
//     fill) leave every TA key holding the same value as of every event time.
//   * `MarketAsOfChart`: through a real Dispatcher with the plugin's own
//     registered factory (the bootstrap's `MarketConnector::registerWith`): a
//     bucketed price chart builds, live with a straggler equals the fill bar
//     for bar, and the fill walk accepts it.

#include "krn/AtomicStore.hpp"
#include "krn/Dispatcher.hpp"
#include "krn/Event.hpp"
#include "krn/StreamValue.hpp"
#include "krn/TreeBuilder.hpp"
#include "krn/engine/EventComputerRegistry.hpp"
#include "krn/engine/Fillability.hpp"
#include "krn/engine/IEventComputer.hpp"
#include "krn/market/MarketTA.hpp"
#include "krn/nodes/Responder.hpp"
#include "krn/util/Config.hpp"

#include <gtest/gtest.h>
#include <rapidjson/document.h>

#include <algorithm>
#include <iostream>
#include <cmath>
#include <cstdint>
#include <cstring>
#include <map>
#include <memory>
#include <optional>
#include <set>
#include <string>
#include <variant>
#include <vector>

using namespace krn;

namespace {

constexpr std::int64_t kMsNs = 1'000'000;
constexpr std::int64_t kT0Ms = 1'789'862'400'000LL;   // a UTC midnight
const std::string kSym = "NVDA";

struct Tick {
  std::int64_t ms;      // event time, ms after kT0Ms
  double       price;
  double       volume;
};

// `n` ticks one second apart, a few sharing a time, with prices and volumes
// from a fixed LCG so every indicator moves (up, down and flat steps).
std::vector<Tick> makeTicks(std::size_t n) {
  std::vector<Tick> out;
  std::uint64_t x = 0x2545F4914F6CDD1DULL;
  auto next = [&x] { x = x * 6364136223846793005ULL + 1442695040888963407ULL; return x >> 33; };
  double price = 100.0;
  std::int64_t ms = 0;
  for (std::size_t i = 0; i < n; ++i) {
    const auto r = next();
    price += static_cast<double>(static_cast<int>(r % 7) - 3) * 0.25;   // -0.75 .. +0.75
    const double vol = static_cast<double>(1 + (r >> 8) % 50);
    if (i % 17 != 5) ms += 1'000;   // every 17th tick shares the previous time
    out.push_back(Tick{ms, price, vol});
  }
  return out;
}

// Arrival order: event-time order with tick `i` moved `delays[i]` positions
// later (a straggler that arrives after that many newer ticks).
std::vector<Tick> withStragglers(const std::vector<Tick>& ordered,
                                 const std::map<std::size_t, std::size_t>& delays) {
  std::vector<std::pair<double, Tick>> keyed;
  for (std::size_t i = 0; i < ordered.size(); ++i) {
    auto d = delays.find(i);
    const double at = static_cast<double>(i) +
        (d == delays.end() ? 0.0 : static_cast<double>(d->second) + 0.5);
    keyed.emplace_back(at, ordered[i]);
  }
  std::stable_sort(keyed.begin(), keyed.end(),
                   [](const auto& a, const auto& b) { return a.first < b.first; });
  std::vector<Tick> out;
  for (auto& [at, t] : keyed) out.push_back(t);
  return out;
}

// Short periods, so every indicator is past its warm-up well inside the run.
market::MarketConfig shortTa() {
  market::MarketConfig ta;
  ta.taSMA = {3, 10};
  ta.taEMA = {5};
  ta.taRSI = 5;
  ta.taMACD_fast = 3;
  ta.taMACD_slow = 6;
  ta.taMACD_signal = 4;
  ta.taBBands_n = 5;
  ta.taMomentum = 4;
  ta.taATR = 4;
  ta.taVolAvg = 5;
  return ta;
}

// Every key the TA suite writes under `ta`, read off a long window.
std::vector<std::string> taKeys(const market::MarketConfig& ta) {
  std::vector<TickEntry> w;
  for (const Tick& t : makeTicks(60)) w.push_back(TickEntry{t.price, t.volume});
  std::vector<std::string> keys;
  for (const auto& kv : computeTAValues(w, ta)) keys.push_back(kv.first);
  return keys;
}

struct Rig {
  AtomicStore store;
  std::unique_ptr<MarketTickComputer> computer;

  Rig(int historyMax, const market::MarketConfig& ta, bool taEnabled,
      const std::vector<std::string>& keys, std::int64_t lookbackNs) {
    util::Config cfg;
    cfg.taHistoryMax = historyMax;
    market::MarketFieldMap fm;
    fm.taEnabled = taEnabled;
    computer = std::make_unique<MarketTickComputer>(cfg, fm, ta);
    if (lookbackNs >= 0)
      for (const auto& k : keys) store.declareLookback(kSym, k, lookbackNs);
  }

  void feed(const std::vector<Tick>& ticks) {
    for (const Tick& t : ticks) {
      auto payload = std::make_shared<rapidjson::Document>();
      payload->SetObject();
      auto& a = payload->GetAllocator();
      payload->AddMember("price", rapidjson::Value(t.price), a);
      payload->AddMember("volume", rapidjson::Value(t.volume), a);
      Event ev;
      ev.type = "tick";
      ev.symbol = kSym;
      ev.payload = payload;
      ev.eventTimeNs = (kT0Ms + t.ms) * kMsNs;
      engine::ComputeContext ctx;
      ctx.store = &store;
      ctx.eventTimeNs = ev.eventTimeNs;
      computer->computeEvent(ev, ctx);
    }
  }
};

bool sameValue(const std::optional<ArgType>& a, const std::optional<ArgType>& b) {
  if (a.has_value() != b.has_value()) return false;
  if (!a) return true;
  const double* x = std::get_if<double>(&*a);
  const double* y = std::get_if<double>(&*b);
  if (x && y) return std::memcmp(x, y, sizeof(double)) == 0 || (std::isnan(*x) && std::isnan(*y));
  return false;   // every TA output is a double
}

std::string show(const std::optional<ArgType>& v) {
  if (!v) return "(none)";
  if (const double* d = std::get_if<double>(&*v)) return std::to_string(*d);
  return "(non-double)";
}

// Every key as of every tick time (and just after each), from `fromMs` on.
// Returns how many (key, time) reads held a value, so a vacuous pass shows.
std::size_t expectSameAsOf(const AtomicStore& live, const AtomicStore& fill,
                           const std::vector<std::string>& keys,
                           const std::vector<Tick>& ticks, std::int64_t fromMs = 0) {
  std::set<std::int64_t> times;
  for (const Tick& t : ticks)
    if (t.ms >= fromMs) { times.insert(t.ms); times.insert(t.ms + 1); }
  std::size_t valued = 0;
  for (const auto& k : keys) {
    std::size_t keyValued = 0;
    for (std::int64_t ms : times) {
      const std::int64_t ns = (kT0Ms + ms) * kMsNs;
      const auto l = live.getAsOf(kSym, k, ns);
      const auto f = fill.getAsOf(kSym, k, ns);
      EXPECT_TRUE(sameValue(l, f)) << k << " as of +" << ms << "ms: live " << show(l)
                                   << ", fill " << show(f);
      if (f) ++keyValued;
    }
    EXPECT_GT(keyValued, 0u) << k << " never held a value: the comparison is vacuous";
    valued += keyValued;
  }
  return valued;
}

// Stragglers inside the window (5, 12 ticks late), beyond it (55 late with a
// 40-tick window), several in a row, and one at a shared time.
const std::map<std::size_t, std::size_t> kDelays = {
  {7, 5}, {30, 12}, {31, 12}, {32, 3}, {60, 55}, {90, 1}, {124, 9}, {150, 30},
  {175, 2}, {200, 44}};

} // namespace

// THE ACCEPTANCE CASE, per indicator: every TA key (sma_3, sma_10, ema_5,
// rsi_5, macd_line/signal/histogram, bollinger_upper/lower, momentum_4,
// roc_4, atr_4, volume_avg_5, obv, volatility_rank, vwap, prevClose, the
// price statistics) as of every event time equals the event-time-ordered run.
TEST(MarketAsOfLateTick, EveryTaKeyWithStragglersEqualsTheReplay) {
  const auto ta = shortTa();
  const auto keys = taKeys(ta);
  ASSERT_GE(keys.size(), 20u);
  const auto ordered = makeTicks(240);
  const auto live = withStragglers(ordered, kDelays);
  ASSERT_NE(live.front().ms, live[7].ms);   // the run really is out of order

  const std::int64_t keepAll = 10'000'000 * kMsNs;
  Rig a(40, ta, true, keys, keepAll), b(40, ta, true, keys, keepAll);
  a.feed(live);
  b.feed(ordered);
  EXPECT_GT(expectSameAsOf(a.store, b.store, keys, ordered), 1000u);
  for (const auto& k : keys)
    EXPECT_TRUE(sameValue(a.store.get(kSym, k), b.store.get(kSym, k))) << "latest " << k;
}

// The lightweight path (TA off) is windowed the same way.
TEST(MarketAsOfLateTick, BaseMetricsWithStragglersEqualTheReplay) {
  const std::vector<std::string> keys = {"lastPrice", "volume", "openPrice",
                                         "highPrice", "lowPrice"};
  const auto ordered = makeTicks(200);
  const std::int64_t keepAll = 10'000'000 * kMsNs;
  Rig a(25, market::MarketConfig{}, false, keys, keepAll);
  Rig b(25, market::MarketConfig{}, false, keys, keepAll);
  a.feed(withStragglers(ordered, kDelays));
  b.feed(ordered);
  expectSameAsOf(a.store, b.store, keys, ordered);
}

// A retention that drops ticks: the computer keeps only what a reader can ask
// about plus its windows. Inside the retention live still equals the fill;
// a straggler older than everything kept writes no invented version, and the
// newest values are untouched by it.
TEST(MarketAsOfLateTick, NarrowRetentionStaysExactInsideIt) {
  const auto ta = shortTa();
  const auto keys = taKeys(ta);
  auto ordered = makeTicks(400);
  auto delays = kDelays;
  delays[150] = 230;   // far older than the 80 s retention when it arrives
  // and stragglers inside the compared range (the last 80 s)
  delays[350] = 6;
  delays[365] = 20;
  delays[366] = 1;
  delays[388] = 3;
  const auto live = withStragglers(ordered, delays);
  const std::int64_t spanMs = 80'000;
  Rig a(40, ta, true, keys, spanMs * kMsNs), b(40, ta, true, keys, spanMs * kMsNs);
  a.feed(live);
  b.feed(ordered);
  const std::int64_t newestMs = ordered.back().ms;
  expectSameAsOf(a.store, b.store, keys, ordered, newestMs - spanMs);
  for (const auto& k : keys)
    EXPECT_TRUE(sameValue(a.store.get(kSym, k), b.store.get(kSym, k))) << "latest " << k;
}

// With no reader declared, only the latest value is read: a straggler still
// leaves it what the replay computes (its window, in event-time order).
TEST(MarketAsOfLateTick, NoLookbackLatestEqualsTheReplay) {
  const auto ta = shortTa();
  const auto keys = taKeys(ta);
  auto ordered = makeTicks(120);
  // The last arrival is a straggler, so the latest write comes from it.
  auto live = withStragglers(ordered, {{110, 9}});
  ASSERT_EQ(live.back().ms, ordered[110].ms);
  Rig a(40, ta, true, keys, -1), b(40, ta, true, keys, -1);
  a.feed(live);
  b.feed(ordered);
  for (const auto& k : keys)
    EXPECT_TRUE(sameValue(a.store.get(kSym, k), b.store.get(kSym, k)))
        << k << ": live " << show(a.store.get(kSym, k)) << ", fill "
        << show(b.store.get(kSym, k));
}

// ---------------------------------------------------------------------------
// Through the Dispatcher, with the plugin's registered factory.
// ---------------------------------------------------------------------------

namespace {

struct Merged {
  std::int64_t watermarkNs;
  double       value;
};
using Bars = std::map<std::int64_t, Merged>;   // per bucket key, the newest view

std::string barsRequest(const std::string& readKey) {
  return R"({"key":1,"streamKey":"NVDA","field":"price","node":{"type":"BucketTime",)"
         R"("ms":60000,"latenessMs":600000,"child":{"type":"AtomicAccessor",)"
         R"("streamKey":"NVDA","field":")" + readKey + R"("}}})";
}

// Builds `barsRequest(readKey)` on a fresh Dispatcher (whose tick computer
// comes from the registry: the market plugin's) and feeds `ticks`. Throws what
// the build throws.
Bars runBars(const std::string& readKey, const std::vector<Tick>& ticks) {
  AtomicStore store;
  Dispatcher disp(nullptr, &store);
  tree::Deps deps;
  deps.store = &store;
  deps.dispatcher = &disp;
  Bars bars;
  auto responder = std::make_shared<nodes::Responder>(
      [&bars](const server::RequestKey&, const StreamValue& sv) {
        const double* d = std::get_if<double>(&sv.value);
        auto it = bars.find(sv.bucketStartMs);
        if (it == bars.end() || sv.watermarkNs > it->second.watermarkNs)
          bars[sv.bucketStartMs] = Merged{sv.watermarkNs, d ? *d : std::nan("")};
      },
      server::RequestKey{1});
  const std::string json = barsRequest(readKey);
  rapidjson::Document d;
  d.Parse(json.c_str());
  EXPECT_FALSE(d.HasParseError()) << json;
  auto built = tree::buildForRequest(d, deps, responder);
  for (const Tick& t : ticks) {
    auto payload = std::make_shared<rapidjson::Document>();
    payload->SetObject();
    auto& a = payload->GetAllocator();
    payload->AddMember("price", rapidjson::Value(t.price), a);
    payload->AddMember("volume", rapidjson::Value(t.volume), a);
    Event ev;
    ev.type = "tick";
    ev.symbol = kSym;
    ev.payload = payload;
    ev.eventTimeNs = (kT0Ms + t.ms) * kMsNs;
    disp.onTick(ev);
  }
  for (auto& n : built.keepAlive) if (n) n->shutdown();
  if (built.head) built.head->shutdown();
  return bars;
}

// Ticks every 7 s for 20 minutes, so each one-minute bar holds several.
std::vector<Tick> chartTicks() {
  std::vector<Tick> out;
  const auto base = makeTicks(170);
  for (std::size_t i = 0; i < base.size(); ++i)
    out.push_back(Tick{static_cast<std::int64_t>(i) * 7'000, base[i].price, base[i].volume});
  return out;
}

void expectLiveEqualsFill(const Bars& live, const Bars& fill, const std::string& key) {
  ASSERT_EQ(live.size(), fill.size()) << key;
  ASSERT_GE(fill.size(), 15u) << key;
  for (const auto& [bucket, m] : fill) {
    auto it = live.find(bucket);
    ASSERT_NE(it, live.end()) << key << " bucket +" << (bucket - kT0Ms) << "ms";
    EXPECT_TRUE(it->second.value == m.value ||
                (std::isnan(it->second.value) && std::isnan(m.value)))
        << key << ": live " << it->second.value << ", fill " << m.value
        << " on bucket +" << (bucket - kT0Ms) << "ms";
  }
}

} // namespace

// The plugin's computer is registered with `asOfWrites`.
TEST(MarketAsOfChart, TheTickComputerDeclaresAsOfWrites) {
  util::Config cfg;
  bool found = false;
  for (const auto& c : engine::EventComputerRegistry::fillDeclarations()) {
    if (c.name != "market.tick") continue;
    found = true;
    ASSERT_TRUE(c.fill);
    EXPECT_TRUE(c.fill(cfg).asOfWrites);
    EXPECT_TRUE(c.fill(cfg).replayable);
  }
  EXPECT_TRUE(found) << "market.tick is not registered";
}

// ACCEPTANCE: a live bucketed price chart builds (before ENC-1886 the
// Dispatcher's as-of gate refused it, naming market.tick), and with
// stragglers it equals the fill bar for bar — for the price the computer
// writes and for a TA value.
TEST(MarketAsOfChart, ABucketedPriceChartBuildsAndLiveEqualsTheFill) {
  const auto ordered = chartTicks();
  const auto live = withStragglers(ordered, {{20, 4}, {45, 9}, {46, 2}, {100, 15}, {140, 6}});
  for (const std::string key : {"lastPrice", "sma_5", "ema_12", "highPrice"}) {
    Bars liveBars, fillBars;
    ASSERT_NO_THROW(liveBars = runBars(key, live)) << key;
    ASSERT_NO_THROW(fillBars = runBars(key, ordered)) << key;
    expectLiveEqualsFill(liveBars, fillBars, key);
  }
}

// ACCEPTANCE: a fill of a bucketed price chart is accepted. krn's fill walk
// judges every registered computer for EVERY tree, so before the declaration
// every fill was refused, naming market.tick. The bucketed price chart a fill
// accepts is one-minute bars of the trade price (TumblingWindow + reducer).
//
// The BucketTime-over-AtomicAccessor chart above is still refused for fill,
// but by krn's interim chained-history rule (two history nodes, ENC-1839),
// never by the tick computer: that is asserted here too, so the computer
// cannot become a culprit unnoticed.
TEST(MarketAsOfChart, AFillOfTheBucketedPriceChartIsAccepted) {
  util::Config cfg;
  auto analyze = [&cfg](const std::string& json) {
    rapidjson::Document d;
    d.Parse(json.c_str());
    EXPECT_FALSE(d.HasParseError()) << json;
    return engine::analyzeFill(d, cfg);
  };
  auto why = [](const engine::FillAnalysis& a) {
    std::string s;
    for (const auto& r : a.refusals) s += "\n  [" + r.culprit + "] " + r.reason;
    return s;
  };
  for (const std::string fn : {"last", "mean", "max"}) {
    const std::string bars = R"({"streamKey":"NVDA","field":"lastPrice","pipeline":[)"
        R"({"type":"TumblingWindow","periodMs":60000},)"
        R"({"type":"VectorReducer","fn":")" + fn + R"("}]})";
    const auto a = analyze(bars);
    EXPECT_TRUE(a.fillable()) << bars << why(a);
  }
  for (const std::string key : {"lastPrice", "sma_5"}) {
    const auto a = analyze(barsRequest(key));
    for (const auto& r : a.refusals)
      EXPECT_EQ(r.culprit.find("market.tick"), std::string::npos) << key << why(a);
  }
}

// SCRATCH (reviewer): a straggler more than H-1 ticks late, with a lookback
// declared, is the last arrival. Latest read (`get`) vs replay.
TEST(MarketAsOfReview, LatestAfterDeepStragglerWithLookback) {
  const std::vector<std::string> keys = {"lastPrice", "volume", "openPrice",
                                         "highPrice", "lowPrice"};
  auto ordered = makeTicks(30);
  auto live = withStragglers(ordered, {{10, 25}});   // tick 10 arrives last
  ASSERT_EQ(live.back().ms, ordered[10].ms);
  const std::int64_t keepAll = 10'000'000 * kMsNs;
  Rig a(3, market::MarketConfig{}, false, keys, keepAll);
  Rig b(3, market::MarketConfig{}, false, keys, keepAll);
  a.feed(live);
  b.feed(ordered);
  expectSameAsOf(a.store, b.store, keys, ordered);
  for (const auto& k : keys)
    EXPECT_TRUE(sameValue(a.store.get(kSym, k), b.store.get(kSym, k)))
        << "latest " << k << ": live " << show(a.store.get(kSym, k)) << ", fill "
        << show(b.store.get(kSym, k));
}

// Same, lookback declared on ONE key only ("bid", not a TA output): every
// undeclared TA key's latest read.
TEST(MarketAsOfReview, LatestAfterDeepStragglerUndeclaredKeys) {
  const std::vector<std::string> keys = {"lastPrice", "volume", "openPrice",
                                         "highPrice", "lowPrice"};
  auto ordered = makeTicks(30);
  auto live = withStragglers(ordered, {{10, 25}});
  const std::int64_t keepAll = 10'000'000 * kMsNs;
  Rig a(3, market::MarketConfig{}, false, {"bid"}, keepAll);
  Rig b(3, market::MarketConfig{}, false, {"bid"}, keepAll);
  a.feed(live);
  b.feed(ordered);
  for (const auto& k : keys)
    EXPECT_TRUE(sameValue(a.store.get(kSym, k), b.store.get(kSym, k)))
        << "latest " << k << ": live " << show(a.store.get(kSym, k)) << ", fill "
        << show(b.store.get(kSym, k));
}

// SCRATCH (reviewer): two ticks per event time, more than kMaxKeptTicks of
// them. The store's version cap counts TIMES (100k), the computer's tick cap
// counts TICKS (100k + H), so the store keeps versions the computer has
// already dropped the inputs of. A straggler landing there.
TEST(MarketAsOfReview, EqualTimesPastTheTickCap) {
  const std::vector<std::string> keys = {"lastPrice", "volume", "openPrice",
                                         "highPrice", "lowPrice"};
  std::vector<Tick> ordered;
  const std::int64_t times = 120'000;
  for (std::int64_t k = 1; k <= times; ++k) {
    ordered.push_back(Tick{k * 1000, 100.0 + static_cast<double>(k % 13), 1.0});
    ordered.push_back(Tick{k * 1000, 100.0 + static_cast<double>(k % 7) + 0.5, 2.0});
  }
  const Tick late{30'000 * 1000 + 500, 555.0, 3.0};
  std::vector<Tick> live = ordered;
  live.push_back(late);
  std::vector<Tick> replay;
  for (const Tick& t : ordered) {
    replay.push_back(t);
    if (t.ms == 30'000 * 1000 && replay.size() >= 2 && replay[replay.size()-2].ms == t.ms)
      replay.push_back(late);
  }
  ASSERT_EQ(replay.size(), live.size());
  const std::int64_t keepAll = 10'000'000LL * 1000 * kMsNs;
  Rig a(3, market::MarketConfig{}, false, keys, keepAll);
  Rig b(3, market::MarketConfig{}, false, keys, keepAll);
  a.feed(live);
  b.feed(replay);
  for (std::int64_t ms : {late.ms, std::int64_t{30'001 * 1000}}) {
    const std::int64_t ns = (kT0Ms + ms) * kMsNs;
    for (const auto& k : keys) {
      bool ea = false, eb = false;
      const auto l = a.store.getAsOf(kSym, k, ns, &ea);
      const auto f = b.store.getAsOf(kSym, k, ns, &eb);
      EXPECT_TRUE(sameValue(l, f)) << k << " as of " << ms << ": live " << show(l)
                                   << ", fill " << show(f);
    }
  }
  std::cout << "versions live " << a.store.versionCount(kSym, "openPrice")
            << " fill " << b.store.versionCount(kSym, "openPrice") << "\n";
}

#include <chrono>
TEST(MarketAsOfReview, HotPathTiming) {
  const auto keys = taKeys(market::MarketConfig{});
  std::vector<Tick> ordered;
  for (std::int64_t k = 1; k <= 50'000; ++k)
    ordered.push_back(Tick{k * 1000, 100.0 + static_cast<double>(k % 13), 1.0});
  for (int mode = 0; mode < 3; ++mode) {
    util::Config cfg; const int H = cfg.taHistoryMax;
    auto t0 = std::chrono::steady_clock::now();
    if (mode == 2) {   // the old path: window + computeAllAtomicValues (one setBatch)
      AtomicStore st; std::deque<TickEntry> h;
      for (const Tick& t : ordered) {
        h.push_back(TickEntry{t.price, t.volume}); if ((int)h.size() > H) h.pop_front();
        std::vector<TickEntry> v(h.begin(), h.end());
        computeAllAtomicValues(kSym, v, st, market::MarketConfig{});
      }
    } else {
      Rig r(H, market::MarketConfig{}, true, keys, mode == 0 ? -1 : 10'000'000LL * 1000 * kMsNs);
      r.feed(ordered);
    }
    auto dt = std::chrono::duration<double, std::micro>(std::chrono::steady_clock::now() - t0).count();
    std::cout << "mode " << mode << " H=" << H << " keys=" << keys.size() << ": " << dt / ordered.size() << " us/tick\n";
  }
}
