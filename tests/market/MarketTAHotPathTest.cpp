// ENC-1893: the as-of TA write path's hot spots, removed without changing a
// value. Three changes are pinned here against the pre-change suite
// (LegacyTASuite.hpp, verbatim from eefe3f3):
//   * the configured EMAs run as interleaved chains in one pass (more than
//     the chain limit fall back to one pass each);
//   * the tick computer keeps its ticks in one contiguous array, dropped from
//     the front by a head offset that is compacted now and then, and reads
//     each window in place;
//   * an in-order tick's outputs are written one version per key straight
//     from the suite, without the per-key table.
// The late-tick paths (stragglers) stay pinned by MarketAsOfTest and
// MarketTAReadSelectionTest.

#include "krn/AtomicStore.hpp"
#include "krn/Dispatcher.hpp"
#include "krn/Event.hpp"
#include "krn/StreamValue.hpp"
#include "krn/engine/IEventComputer.hpp"
#include "krn/nodes/INode.hpp"
#include "LegacyTASuite.hpp"
#include "krn/market/MarketTA.hpp"
#include "krn/util/Config.hpp"

#include <gtest/gtest.h>
#include <rapidjson/document.h>

#include <cstdint>
#include <cstring>
#include <memory>
#include <string>
#include <variant>
#include <vector>

using namespace krn;

namespace {

constexpr std::int64_t kMsNs = 1'000'000;
constexpr std::int64_t kT0Ms = 1'789'862'400'000LL;
const std::string kSym = "NVDA";

struct Tick {
  std::int64_t ms;
  double       price;
  double       volume;
};

// Prices that step up, down and stay flat; some volumes zero; every 17th
// tick shares its predecessor's time.
std::vector<Tick> makeTicks(std::size_t n, std::uint64_t seed = 0x9E3779B97F4A7C15ULL) {
  std::vector<Tick> out;
  std::uint64_t x = seed;
  auto next = [&x] { x = x * 6364136223846793005ULL + 1442695040888963407ULL; return x >> 33; };
  double price = 100.0;
  std::int64_t ms = 0;
  for (std::size_t i = 0; i < n; ++i) {
    const auto r = next();
    price += static_cast<double>(static_cast<int>(r % 7) - 3) * 0.25;
    const double vol = (r >> 4) % 11 == 0 ? 0.0 : static_cast<double>(1 + (r >> 8) % 50);
    if (i % 17 != 5) ms += 1'000;
    out.push_back(Tick{ms, price, vol});
  }
  return out;
}

market::MarketConfig shortTa() {
  market::MarketConfig ta;
  ta.taSMA = {3, 7};
  ta.taEMA = {5, 9, 12};
  ta.taRSI = 4;
  ta.taMACD_fast = 3;
  ta.taMACD_slow = 6;
  ta.taMACD_signal = 4;
  ta.taBBands_n = 5;
  ta.taMomentum = 4;
  ta.taATR = 4;
  ta.taVolAvg = 5;
  return ta;
}

bool sameBits(const ArgType& a, const ArgType& b) {
  const double* x = std::get_if<double>(&a);
  const double* y = std::get_if<double>(&b);
  if (!x || !y) return false;
  return std::memcmp(x, y, sizeof(double)) == 0;
}

void expectSuiteIsLegacy(const market::MarketConfig& ta, std::size_t maxN) {
  const auto ticks = makeTicks(maxN);
  for (std::size_t n = 1; n <= maxN; ++n) {
    std::vector<TickEntry> w;
    for (std::size_t i = 0; i < n; ++i) w.push_back(TickEntry{ticks[i].price, ticks[i].volume});
    const auto now = computeTAValues(w, ta);
    const auto old = legacy::computeTAValues(w, ta);
    ASSERT_EQ(now.size(), old.size()) << "n=" << n;
    for (std::size_t i = 0; i < now.size(); ++i) {
      EXPECT_EQ(now[i].first, old[i].first) << "n=" << n;
      EXPECT_TRUE(sameBits(now[i].second, old[i].second)) << now[i].first << " n=" << n;
    }
  }
}

// The tick computer alone, every output declared read.
struct Rig {
  AtomicStore store;
  util::Config cfg;
  std::unique_ptr<Dispatcher> dispatcher;
  std::unique_ptr<MarketTickComputer> computer;

  Rig(int historyMax, const market::MarketConfig& ta) {
    cfg.taHistoryMax = historyMax;
    dispatcher = std::make_unique<Dispatcher>(nullptr, &store, cfg);
    computer = std::make_unique<MarketTickComputer>(cfg, market::MarketFieldMap{}, ta);
    for (const auto& k : market::TASlots(ta).names) store.declareRead(kSym, k);
  }

  void feed(const Tick& t) {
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
    ctx.dispatcher = dispatcher.get();
    ctx.eventTimeNs = ev.eventTimeNs;
    computer->computeEvent(ev, ctx);
  }
};

// In order, after every tick, every output the pre-change suite gives over
// the newest `H` ticks is the store's latest value, bit for bit. Run long
// enough that the kept array drops from its front and compacts many times.
void expectLiveIsLegacy(const market::MarketConfig& ta, int H, std::size_t n,
                        std::int64_t lookbackNs) {
  Rig rig(H, ta);
  if (lookbackNs > 0)
    for (const auto& k : market::TASlots(ta).names) rig.store.declareLookback(kSym, k, lookbackNs);
  const auto ticks = makeTicks(n);
  for (std::size_t i = 0; i < ticks.size(); ++i) {
    rig.feed(ticks[i]);
    std::vector<TickEntry> w;
    const std::size_t lo = i + 1 >= static_cast<std::size_t>(H) ? i + 1 - H : 0;
    for (std::size_t j = lo; j <= i; ++j) w.push_back(TickEntry{ticks[j].price, ticks[j].volume});
    const auto want = legacy::computeTAValues(w, ta);
    ASSERT_FALSE(want.empty());
    for (const auto& [key, val] : want) {
      const auto got = rig.store.get(kSym, key);
      ASSERT_TRUE(got.has_value()) << key << " tick " << i;
      ASSERT_TRUE(sameBits(*got, val)) << key << " tick " << i;
    }
  }
}

struct Recorder final : INode {
  std::vector<double> seen;
  void onValue(const StreamValue& sv) override {
    if (const double* d = std::get_if<double>(&sv.value)) seen.push_back(*d);
  }
  void shutdown() noexcept override {}
};

// A split's shape, by hand: on its head key's first value it registers a
// Listener on the child key (a new reader, built by the push itself).
struct Splitter final : INode {
  Dispatcher* disp { nullptr };
  std::string child;
  std::shared_ptr<Recorder> rec { std::make_shared<Recorder>() };
  bool built { false };
  void onValue(const StreamValue&) override {
    if (built) return;
    built = true;
    disp->registerListener(kSym, child, rec);
  }
  void shutdown() noexcept override {}
};

// The tick computer driven DIRECTLY (outside a Dispatcher's ingest), so its
// pushes are delivered inline: the child Listener the head's push registers
// is a new reader before the computer's next push. `preRead` declares every
// output read first (the full suite); without it only the head is read until
// the child appears, and the child's key is then computed for that same
// trade, over the kept copy of the trade's window.
std::vector<double> runInline(const std::string& head, const std::string& child,
                              bool preRead) {
  const market::MarketConfig ta = shortTa();
  util::Config cfg;
  cfg.taHistoryMax = 20;
  AtomicStore store;
  Dispatcher disp(nullptr, &store, cfg);
  MarketTickComputer computer(cfg, market::MarketFieldMap{}, ta);
  if (preRead)
    for (const auto& k : market::TASlots(ta).names) store.declareRead(kSym, k);
  auto split = std::make_shared<Splitter>();
  split->disp = &disp;
  split->child = child;
  disp.registerListener(kSym, head, split);
  for (const Tick& t : makeTicks(80)) {
    auto p = std::make_shared<rapidjson::Document>();
    p->SetObject();
    p->AddMember("price", t.price, p->GetAllocator());
    p->AddMember("volume", t.volume, p->GetAllocator());
    Event ev;
    ev.type = "tick";
    ev.symbol = kSym;
    ev.payload = p;
    ev.eventTimeNs = (kT0Ms + t.ms) * kMsNs;
    engine::ComputeContext ctx;
    ctx.store = &store;
    ctx.dispatcher = &disp;
    ctx.eventTimeNs = ev.eventTimeNs;
    computer.computeEvent(ev, ctx);
  }
  disp.unregisterListener(kSym, head, split);
  if (split->built) disp.unregisterListener(kSym, child, split->rec);
  return split->rec->seen;
}

} // namespace

// The inline push path: the child (on a key after its head's, in the suite's
// order) hears from the trade that built it, with only the tree's keys read,
// exactly as with every key read. The selection computes the child's key over
// the arriving tick's window, so that window must have been kept.
TEST(MarketTAHotPath, AnInlinePushWidensTheSameTradeOverItsWindow) {
  for (const auto& [head, child] : std::vector<std::pair<std::string, std::string>>{
           {"sma_3", "ema_9"}, {"macd_line", "macd_histogram"}, {"rsi_4", "volume_avg_5"}}) {
    const auto sel = runInline(head, child, false);
    const auto full = runInline(head, child, true);
    ASSERT_GT(full.size(), 40u) << head << " -> " << child;
    ASSERT_EQ(sel.size(), full.size()) << head << " -> " << child;
    for (std::size_t i = 0; i < sel.size(); ++i)
      EXPECT_EQ(std::memcmp(&sel[i], &full[i], sizeof(double)), 0)
          << head << " -> " << child << " #" << i;
  }
}

// A read key written earlier at an event time, and absent from a later tick
// at that SAME time, has its version at that time removed: the in-order write
// path falls back to the per-key one for it. Five zero prices at one time end
// in an all-zero window (mean 0: no volatility_rank), so the version written
// by the first of them is removed and the one before that time is in force.
TEST(MarketTAHotPath, AKeyAbsentLaterAtTheSameTimeHasItsVersionRemoved) {
  const market::MarketConfig ta = shortTa();   // taBBands_n = 5
  Rig rig(5, ta);
  // Versions are kept (a lookback reader), so the one in force at a time is
  // observable with getAsOf.
  for (const auto& k : market::TASlots(ta).names)
    rig.store.declareLookback(kSym, k, 10'000'000 * kMsNs);
  const std::int64_t t8 = (kT0Ms + 8'000) * kMsNs, t9 = (kT0Ms + 9'000) * kMsNs;
  for (int i = 1; i <= 8; ++i) rig.feed(Tick{i * 1'000, 100.0 + i, 10.0});
  const auto before = rig.store.getAsOf(kSym, "volatility_rank", t8);
  ASSERT_TRUE(before.has_value());
  rig.feed(Tick{9'000, 0.0, 10.0});
  const auto mid = rig.store.getAsOf(kSym, "volatility_rank", t9);
  ASSERT_TRUE(mid.has_value());
  ASSERT_FALSE(sameBits(*mid, *before));   // a version at the zero ticks' time
  for (int i = 0; i < 4; ++i) rig.feed(Tick{9'000, 0.0, 10.0});
  // The pre-change suite has no volatility_rank over five zero prices.
  const std::vector<TickEntry> zeros(5, TickEntry{0.0, 10.0});
  for (const auto& kv : legacy::computeTAValues(zeros, ta)) ASSERT_NE(kv.first, "volatility_rank");
  const auto after = rig.store.getAsOf(kSym, "volatility_rank", t9);
  ASSERT_TRUE(after.has_value());
  EXPECT_TRUE(sameBits(*after, *before));
  // Every other output is the pre-change suite's over the zero window.
  for (const auto& [key, val] : legacy::computeTAValues(zeros, ta)) {
    const auto got = rig.store.getAsOf(kSym, key, t9);
    ASSERT_TRUE(got.has_value()) << key;
    EXPECT_TRUE(sameBits(*got, val)) << key;
  }
}

// Stragglers under a narrow lookback, over a run long enough that the kept
// array drops from its front and compacts many times: at every 25th arrival,
// every version a reader can still ask about (each arrived tick's time at or
// after the retention cutoff) is the pre-change suite over the `H` arrived
// ticks ending at that time in event-time order — the replay's value.
TEST(MarketTAHotPath, StragglersAcrossCompactionsEqualTheReplay) {
  const market::MarketConfig ta = shortTa();
  constexpr int H = 12;
  constexpr std::int64_t kLookbackMs = 30'000;
  Rig rig(H, ta);
  for (const auto& k : market::TASlots(ta).names)
    rig.store.declareLookback(kSym, k, kLookbackMs * kMsNs);
  // Unique times, one a second; every 7th tick arrives 1-4 ticks late (well
  // inside the lookback, so every window a reader can ask about is kept).
  auto ordered = makeTicks(600, 0xC2B2AE3D27D4EB4FULL);
  for (std::size_t i = 0; i < ordered.size(); ++i) ordered[i].ms = static_cast<std::int64_t>(i + 1) * 1'000;
  std::vector<std::pair<double, Tick>> keyed;
  for (std::size_t i = 0; i < ordered.size(); ++i)
    keyed.emplace_back(static_cast<double>(i) + (i % 7 == 3 ? 1.5 + static_cast<double>(i % 4) : 0.0),
                       ordered[i]);
  std::stable_sort(keyed.begin(), keyed.end(),
                   [](const auto& a, const auto& b) { return a.first < b.first; });

  std::vector<Tick> arrived;
  std::size_t checked = 0;
  for (std::size_t a = 0; a < keyed.size(); ++a) {
    const Tick& t = keyed[a].second;
    rig.feed(t);
    arrived.push_back(t);
    if (a % 25 != 24 && a + 1 != keyed.size()) continue;
    std::vector<Tick> byTime = arrived;
    std::stable_sort(byTime.begin(), byTime.end(),
                     [](const Tick& x, const Tick& y) { return x.ms < y.ms; });
    const std::int64_t cutoffMs = byTime.back().ms - kLookbackMs;
    for (std::size_t i = 0; i < byTime.size(); ++i) {
      if (byTime[i].ms < cutoffMs) continue;
      std::vector<TickEntry> w;
      const std::size_t lo = i + 1 >= static_cast<std::size_t>(H) ? i + 1 - H : 0;
      for (std::size_t j = lo; j <= i; ++j) w.push_back(TickEntry{byTime[j].price, byTime[j].volume});
      const std::int64_t ns = (kT0Ms + byTime[i].ms) * kMsNs;
      for (const auto& [key, val] : legacy::computeTAValues(w, ta)) {
        const auto got = rig.store.getAsOf(kSym, key, ns);
        ASSERT_TRUE(got.has_value()) << key << " at " << byTime[i].ms << " arrival " << a;
        ASSERT_TRUE(sameBits(*got, val)) << key << " at " << byTime[i].ms << " arrival " << a;
        ++checked;
      }
    }
  }
  EXPECT_GT(checked, 10'000u);
}

// More EMA periods than run as chains at once, periods longer than the
// window, and a period listed twice: each EMA is the pre-change one's bits.
TEST(MarketTAHotPath, ManyEmaPeriodsAreThePreChangeSuite) {
  market::MarketConfig ta = shortTa();
  ta.taEMA = {2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 3, 60, -1, 0, 1};
  expectSuiteIsLegacy(ta, 90);
  expectSuiteIsLegacy(market::MarketConfig{}, 120);
}

TEST(MarketTAHotPath, InOrderLiveIsThePreChangeSuiteWithoutALookback) {
  expectLiveIsLegacy(shortTa(), 25, 700, 0);
}

TEST(MarketTAHotPath, InOrderLiveIsThePreChangeSuiteUnderALookback) {
  // About 60 ticks kept past the windows: the cutoff drops from the front
  // every tick once the replay is past it.
  expectLiveIsLegacy(shortTa(), 25, 700, 60'000 * kMsNs);
}

TEST(MarketTAHotPath, InOrderLiveIsThePreChangeSuiteWithManyEmas) {
  market::MarketConfig ta = shortTa();
  ta.taEMA = {2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13};
  expectLiveIsLegacy(ta, 40, 300, 0);
}
