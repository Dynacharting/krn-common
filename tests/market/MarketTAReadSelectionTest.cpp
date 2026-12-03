// ENC-1896 (chart-fill SPEC D-y): the market tick computer computes only the
// TA outputs something reads.
//
// ENC-1778's B3 put 88% of a fill in the TA suite, recomputed in full on every
// trade although an OHLC tree reads only `lastPrice`. Now an output is
// computed and written only while something reads it for that symbol: a
// Listener on its key, a declared pull read (`AtomicStore::declareRead`), or a
// clock's lookback. These tests prove:
//   * the selected suite is bit-for-bit the full suite, restricted to what is
//     selected, in the full suite's order, for any selection;
//   * through the computer, in arrival order with stragglers, every read key
//     holds the same value as of every event time as when every key is read,
//     and an unread key is never written;
//   * each of the three ways of reading selects the key, and a read that
//     arrives mid-stream is written from the symbol's next trade on.

#include "krn/AtomicStore.hpp"
#include "krn/Dispatcher.hpp"
#include "krn/Event.hpp"
#include "krn/nodes/INode.hpp"
#include "krn/StreamValue.hpp"
#include "krn/TreeBuilder.hpp"
#include "krn/engine/EventComputerRegistry.hpp"
#include "krn/engine/Fillability.hpp"
#include "krn/engine/IEventComputer.hpp"
#include "LegacyTASuite.hpp"
#include "krn/market/MarketTA.hpp"
#include "krn/util/Config.hpp"

#include <gtest/gtest.h>
#include <rapidjson/document.h>

#include <algorithm>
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
constexpr std::int64_t kT0Ms = 1'789'862'400'000LL;
const std::string kSym = "NVDA";

struct Tick {
  std::int64_t ms;
  double       price;
  double       volume;
};

// Prices that step up, down and stay flat; some volumes zero; some ticks
// sharing a time.
std::vector<Tick> makeTicks(std::size_t n, std::uint64_t seed = 0x2545F4914F6CDD1DULL) {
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

// A period listed twice, and invalid entries that are skipped.
market::MarketConfig oddTa() {
  market::MarketConfig ta = shortTa();
  ta.taSMA = {3, -1, 3, 0, 7};
  ta.taEMA = {5, 5, -2};
  return ta;
}

bool sameBits(const ArgType& a, const ArgType& b) {
  const double* x = std::get_if<double>(&a);
  const double* y = std::get_if<double>(&b);
  if (!x || !y) return false;
  return std::memcmp(x, y, sizeof(double)) == 0;
}

bool sameValue(const std::optional<ArgType>& a, const std::optional<ArgType>& b) {
  if (a.has_value() != b.has_value()) return false;
  return !a || sameBits(*a, *b);
}

// A selection by key: every slot of a key gets the same flag, as the
// computer's selection does.
std::vector<char> maskFor(const market::TASlots& slots, const std::set<std::string>& keys) {
  std::vector<char> m(slots.names.size(), 0);
  for (std::size_t i = 0; i < m.size(); ++i) m[i] = keys.count(slots.names[i]) ? 1 : 0;
  return m;
}

void expectSelectedEqualsFull(const std::vector<TickEntry>& w,
                              const market::MarketConfig& ta,
                              const std::set<std::string>& keys) {
  const market::TASlots slots(ta);
  // The reference is the pre-change suite, verbatim (LegacyTASuite.hpp).
  const auto full = legacy::computeTAValues(w, ta);
  const auto sel  = computeTAValues(w, ta, maskFor(slots, keys));
  std::vector<std::pair<std::string, ArgType>> expected;
  for (const auto& kv : full)
    if (keys.count(kv.first)) expected.push_back(kv);
  ASSERT_EQ(sel.size(), expected.size()) << "window " << w.size();
  for (std::size_t i = 0; i < sel.size(); ++i) {
    EXPECT_EQ(sel[i].first, expected[i].first) << "window " << w.size() << " #" << i;
    EXPECT_TRUE(sameBits(sel[i].second, expected[i].second))
        << sel[i].first << " window " << w.size();
  }
}

std::vector<std::string> allKeys(const market::MarketConfig& ta) {
  std::vector<std::string> out;
  for (const auto& n : market::TASlots(ta).names)
    if (std::find(out.begin(), out.end(), n) == out.end()) out.push_back(n);
  return out;
}

// The tick computer alone, with a Dispatcher to consult for Listeners.
struct Rig {
  AtomicStore store;
  util::Config cfg;
  std::unique_ptr<Dispatcher> dispatcher;
  std::unique_ptr<MarketTickComputer> computer;

  Rig(int historyMax, const market::MarketConfig& ta, bool taEnabled = true) {
    cfg.taHistoryMax = historyMax;
    dispatcher = std::make_unique<Dispatcher>(nullptr, &store, cfg);
    market::MarketFieldMap fm;
    fm.taEnabled = taEnabled;
    computer = std::make_unique<MarketTickComputer>(cfg, fm, ta);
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
      ctx.dispatcher = dispatcher.get();
      ctx.eventTimeNs = ev.eventTimeNs;
      computer->computeEvent(ev, ctx);
    }
  }
};

class Recorder final : public INode {
public:
  void onValue(const StreamValue& sv) override {
    if (const double* d = std::get_if<double>(&sv.value)) seen.push_back(*d);
  }
  void shutdown() noexcept override {}
  std::vector<double> seen;
};

const std::map<std::size_t, std::size_t> kDelays = {
  {7, 5}, {30, 12}, {31, 12}, {32, 3}, {60, 55}, {90, 1}, {124, 9}, {150, 30},
  {175, 2}, {200, 44}};

} // namespace

// Any selection of the suite is the full suite restricted to it: same bits,
// same order, same emission conditions (short windows included).
TEST(MarketTAReadSelection, SelectedSuiteIsTheFullSuiteBitForBit) {
  for (const auto& ta : {shortTa(), oddTa(), market::MarketConfig{}}) {
    const auto keys = allKeys(ta);
    const auto ticks = makeTicks(80, 0x9E3779B97F4A7C15ULL);
    std::uint64_t x = 12345;
    auto next = [&x] { x = x * 6364136223846793005ULL + 1442695040888963407ULL; return x >> 33; };
    for (std::size_t n = 1; n <= ticks.size(); ++n) {
      std::vector<TickEntry> w;
      for (std::size_t i = 0; i < n; ++i) w.push_back(TickEntry{ticks[i].price, ticks[i].volume});
      expectSelectedEqualsFull(w, ta, {});
      expectSelectedEqualsFull(w, ta, {keys.begin(), keys.end()});
      for (const auto& k : keys) expectSelectedEqualsFull(w, ta, {k});
      for (int r = 0; r < 8; ++r) {
        std::set<std::string> pick;
        for (const auto& k : keys) if (next() % 3 == 0) pick.insert(k);
        expectSelectedEqualsFull(w, ta, pick);
      }
    }
  }
}

// A flat window (RSI's 0/0 branch, a zero stddev) selects the same way.
TEST(MarketTAReadSelection, FlatWindowSelectsTheSame) {
  const auto ta = shortTa();
  std::vector<TickEntry> w(30, TickEntry{50.0, 0.0});
  for (const auto& k : allKeys(ta)) expectSelectedEqualsFull(w, ta, {k});
}

// THE ACCEPTANCE CASE through the computer: with stragglers (late ticks
// rewrite later versions, ENC-1886), each read key holds the same value as of
// every event time as when every key is read; an unread key is never written.
TEST(MarketTAReadSelection, ReadKeysMatchTheFullSuiteAsOfEveryTimeAndUnreadOnesAreAbsent) {
  const auto ta = shortTa();
  const auto keys = allKeys(ta);
  const auto ordered = makeTicks(240);
  const auto live = withStragglers(ordered, kDelays);
  const std::int64_t keepAll = 10'000'000 * kMsNs;
  const std::vector<std::set<std::string>> subsets = {
    {"lastPrice"}, {"sma_3", "macd_signal"}, {"obv", "volatility_rank", "prevClose"},
    {"macd_histogram"}, {"median", "rsi_5", "atr_4", "volume_avg_5"}};

  Rig full(40, ta);
  for (const auto& k : keys) full.store.declareLookback(kSym, k, keepAll);
  full.feed(live);

  for (const auto& subset : subsets) {
    Rig sel(40, ta);
    for (const auto& k : subset) sel.store.declareLookback(kSym, k, keepAll);
    sel.feed(live);
    std::size_t valued = 0;
    for (const auto& k : keys) {
      for (const Tick& t : ordered) {
        for (std::int64_t ms : {t.ms, t.ms + 1}) {
          const std::int64_t ns = (kT0Ms + ms) * kMsNs;
          const auto s = sel.store.getAsOf(kSym, k, ns);
          if (subset.count(k)) {
            const auto f = full.store.getAsOf(kSym, k, ns);
            EXPECT_TRUE(sameValue(s, f)) << k << " as of +" << ms << "ms";
            if (f) ++valued;
          } else {
            EXPECT_FALSE(s.has_value()) << k << " is read by no one but was written";
          }
        }
      }
      if (subset.count(k)) {
        EXPECT_TRUE(sameValue(sel.store.get(kSym, k), full.store.get(kSym, k))) << "latest " << k;
      } else {
        EXPECT_FALSE(sel.store.get(kSym, k).has_value()) << k;
      }
    }
    EXPECT_GT(valued, subset.size() * 100) << "vacuous comparison";
  }
}

// The lightweight path (TA off) selects the same way.
TEST(MarketTAReadSelection, TaOffPathWritesOnlyReadKeys) {
  const auto ordered = makeTicks(120);
  const auto live = withStragglers(ordered, kDelays);
  const std::int64_t keepAll = 10'000'000 * kMsNs;
  const std::vector<std::string> base = {"lastPrice", "volume", "openPrice", "highPrice", "lowPrice"};
  Rig full(25, market::MarketConfig{}, false), sel(25, market::MarketConfig{}, false);
  for (const auto& k : base) full.store.declareLookback(kSym, k, keepAll);
  sel.store.declareLookback(kSym, "highPrice", keepAll);
  full.feed(live);
  sel.feed(live);
  for (const Tick& t : ordered) {
    const std::int64_t ns = (kT0Ms + t.ms) * kMsNs;
    EXPECT_TRUE(sameValue(sel.store.getAsOf(kSym, "highPrice", ns),
                          full.store.getAsOf(kSym, "highPrice", ns)));
  }
  for (const auto& k : base) {
    if (k != "highPrice") {
      EXPECT_FALSE(sel.store.get(kSym, k).has_value()) << k;
    }
  }
}

// Nothing read: nothing written, and the computer still keeps its ticks, so a
// declared pull read that arrives mid-stream is written from the next trade
// on, with the full suite's value over the full window.
TEST(MarketTAReadSelection, APullReadArrivingMidStreamIsWrittenFromTheNextTrade) {
  const auto ta = shortTa();
  const auto ticks = makeTicks(60);
  Rig sel(40, ta), full(40, ta);
  for (const auto& k : allKeys(ta)) full.store.declareRead(kSym, k);

  sel.feed({ticks.begin(), ticks.begin() + 50});
  full.feed({ticks.begin(), ticks.begin() + 50});
  for (const auto& k : allKeys(ta)) EXPECT_FALSE(sel.store.get(kSym, k).has_value()) << k;

  sel.store.declareRead(kSym, "ema_5");
  sel.store.declareRead(kSym, "bollinger_lower");
  sel.feed({ticks.begin() + 50, ticks.end()});
  full.feed({ticks.begin() + 50, ticks.end()});
  for (const auto& k : {"ema_5", "bollinger_lower"}) {
    ASSERT_TRUE(sel.store.get(kSym, k).has_value()) << k;
    EXPECT_TRUE(sameValue(sel.store.get(kSym, k), full.store.get(kSym, k))) << k;
  }
  EXPECT_FALSE(sel.store.get(kSym, "sma_3").has_value());
}

// A Listener on a key reads it: it is computed, written and pushed, and a
// Listener on another key does not make it read.
TEST(MarketTAReadSelection, AListenerMakesAKeyRead) {
  const auto ta = shortTa();
  const auto ticks = makeTicks(40);
  Rig sel(40, ta), full(40, ta);
  for (const auto& k : allKeys(ta)) full.store.declareRead(kSym, k);
  auto rec = std::make_shared<Recorder>();
  sel.dispatcher->registerListener(kSym, "rsi_5", rec);
  auto recFull = std::make_shared<Recorder>();
  full.dispatcher->registerListener(kSym, "rsi_5", recFull);

  sel.feed(ticks);
  full.feed(ticks);
  ASSERT_FALSE(rec->seen.empty());
  ASSERT_EQ(rec->seen.size(), recFull->seen.size());
  for (std::size_t i = 0; i < rec->seen.size(); ++i)
    EXPECT_EQ(std::memcmp(&rec->seen[i], &recFull->seen[i], sizeof(double)), 0) << i;
  EXPECT_TRUE(sameValue(sel.store.get(kSym, "rsi_5"), full.store.get(kSym, "rsi_5")));
  EXPECT_FALSE(sel.store.get(kSym, "ema_5").has_value());
  sel.dispatcher->unregisterListener(kSym, "rsi_5", rec);
  full.dispatcher->unregisterListener(kSym, "rsi_5", recFull);
}

// Reads are per symbol: a read of one symbol's key does not compute another's.
TEST(MarketTAReadSelection, ReadsArePerSymbol) {
  const auto ta = shortTa();
  Rig sel(40, ta);
  sel.store.declareRead("OTHER", "sma_3");
  sel.feed(makeTicks(20));
  EXPECT_FALSE(sel.store.get(kSym, "sma_3").has_value());
}

// The unselected entry point is the pre-change suite, bit for bit.
TEST(MarketTAReadSelection, FullSuiteIsThePreChangeSuite) {
  for (const auto& ta : {shortTa(), oddTa(), market::MarketConfig{}}) {
    const auto ticks = makeTicks(90, 0xD1B54A32D192ED03ULL);
    for (std::size_t n = 1; n <= ticks.size(); ++n) {
      std::vector<TickEntry> w;
      for (std::size_t i = 0; i < n; ++i) w.push_back(TickEntry{ticks[i].price, ticks[i].volume});
      const auto now = computeTAValues(w, ta);
      const auto old = legacy::computeTAValues(w, ta);
      ASSERT_EQ(now.size(), old.size()) << n;
      for (std::size_t i = 0; i < now.size(); ++i) {
        EXPECT_EQ(now[i].first, old[i].first);
        EXPECT_TRUE(sameBits(now[i].second, old[i].second)) << now[i].first << " n=" << n;
      }
    }
  }
}

// Duplicate and invalid periods through the computer: a period listed twice
// is one key, read once, and equals the all-read run.
TEST(MarketTAReadSelection, DuplicateAndInvalidPeriodsThroughTheComputer) {
  const auto ta = oddTa();
  const auto ordered = makeTicks(150);
  const auto live = withStragglers(ordered, kDelays);
  const std::int64_t keepAll = 10'000'000 * kMsNs;
  Rig full(30, ta), sel(30, ta);
  for (const auto& k : allKeys(ta)) full.store.declareLookback(kSym, k, keepAll);
  for (const auto& k : {"sma_3", "ema_5"}) sel.store.declareLookback(kSym, k, keepAll);
  full.feed(live);
  sel.feed(live);
  for (const auto& k : {"sma_3", "ema_5"})
    for (const Tick& t : ordered) {
      const std::int64_t ns = (kT0Ms + t.ms) * kMsNs;
      EXPECT_TRUE(sameValue(sel.store.getAsOf(kSym, k, ns), full.store.getAsOf(kSym, k, ns))) << k;
    }
  EXPECT_FALSE(sel.store.get(kSym, "sma_7").has_value());
  EXPECT_FALSE(sel.store.get(kSym, "sma_-1").has_value());
}

// A Listener's pushes under stragglers equal the all-read run's, in order.
TEST(MarketTAReadSelection, ListenerPushesWithStragglersMatch) {
  const auto ta = shortTa();
  const auto live = withStragglers(makeTicks(200), kDelays);
  Rig sel(40, ta), full(40, ta);
  for (const auto& k : allKeys(ta)) full.store.declareRead(kSym, k);
  auto rec = std::make_shared<Recorder>(), recFull = std::make_shared<Recorder>();
  sel.dispatcher->registerListener(kSym, "macd_histogram", rec);
  full.dispatcher->registerListener(kSym, "macd_histogram", recFull);
  sel.feed(live);
  full.feed(live);
  ASSERT_GT(rec->seen.size(), 150u);
  ASSERT_EQ(rec->seen.size(), recFull->seen.size());
  for (std::size_t i = 0; i < rec->seen.size(); ++i)
    EXPECT_EQ(std::memcmp(&rec->seen[i], &recFull->seen[i], sizeof(double)), 0) << i;
  sel.dispatcher->unregisterListener(kSym, "macd_histogram", rec);
  full.dispatcher->unregisterListener(kSym, "macd_histogram", recFull);
}

// Store-write elision's sealed read set is read in place: a key declared
// before the seal is computed, every other key is not.
TEST(MarketTAReadSelection, ASealedReadSetSelectsTheSame) {
  const auto ta = shortTa();
  const auto ticks = makeTicks(50);
  Rig sel(40, ta), full(40, ta);
  for (const auto& k : allKeys(ta)) full.store.declareRead(kSym, k);
  sel.store.declareRead(kSym, "vwap");
  sel.store.declareRead("OTHER", "obv");
  sel.store.sealReads();
  ASSERT_TRUE(sel.store.readsSealed());
  sel.feed(ticks);
  full.feed(ticks);
  EXPECT_TRUE(sameValue(sel.store.get(kSym, "vwap"), full.store.get(kSym, "vwap")));
  ASSERT_TRUE(sel.store.get(kSym, "vwap").has_value());
  EXPECT_FALSE(sel.store.get(kSym, "obv").has_value());
  // Sealed with no read declared for the symbol at all: nothing computed.
  Rig none(40, ta);
  none.store.declareRead("OTHER", "vwap");
  none.store.sealReads();
  none.feed(ticks);
  for (const auto& k : allKeys(ta)) EXPECT_FALSE(none.store.get(kSym, k).has_value()) << k;
}

namespace {
std::string refusals(const engine::FillAnalysis& a) {
  std::string out;
  for (const auto& r : a.refusals) out += "\n  refused: " + r.culprit + ": " + r.reason;
  return out;
}

struct Sink final : INode {
  std::vector<double> out;
  void onValue(const StreamValue& sv) override {
    if (const double* d = std::get_if<double>(&sv.value)) out.push_back(*d);
  }
  void shutdown() noexcept override {}
};

// A real tree on a pool-less Dispatcher (the fill replay's shape) with the
// tick computer registered; `preRead` declares every output read first, so
// the computer computes the full suite (the pre-change behaviour).
std::vector<double> runTree(const std::string& json, bool preRead) {
  rapidjson::Document d;
  d.Parse(json.c_str());
  EXPECT_FALSE(d.HasParseError()) << json;
  util::Config cfg;
  cfg.taHistoryMax = 40;
  AtomicStore store;
  Dispatcher disp(nullptr, &store, cfg);
  disp.addComputer(std::make_unique<MarketTickComputer>(cfg, market::MarketConfig{}), true);
  if (preRead)
    for (const auto& k : allKeys(market::MarketConfig{})) store.declareRead(kSym, k);
  tree::Deps deps;
  deps.store = &store;
  deps.dispatcher = &disp;
  auto sink = std::make_shared<Sink>();
  auto chain = tree::buildForRequest(d, deps, sink);
  for (const Tick& t : makeTicks(60)) {
    auto p = std::make_shared<rapidjson::Document>();
    p->SetObject();
    p->AddMember("price", t.price, p->GetAllocator());
    p->AddMember("volume", t.volume, p->GetAllocator());
    Event ev;
    ev.type = "tick";
    ev.symbol = kSym;
    ev.payload = p;
    ev.eventTimeNs = (kT0Ms + t.ms) * kMsNs;
    disp.onTick(ev);
  }
  for (auto& n : chain.keepAlive) if (n) n->shutdown();
  if (chain.head) chain.head->shutdown();
  return sink->out;
}
} // namespace

// Review finding (94b7717): a split child built DURING the computer's own
// pushes. Head on one TA key, child listening to another: pool-less, the
// head's push builds the child inline, and the full suite then pushed it the
// keys after the head's in the suite's order, the same trade. The selection
// must do the same: it re-reads the read set after each push and computes a
// newly read key for that tick.
//
// ENC-1921: since krn ENC-1931 a push made inside the computer loops is
// delivered after them, with the listener snapshot it had when made, so a
// child it builds hears from the next trade's pushes on — with the selection
// and with the full suite alike, which this still compares. The tree is
// fillable because market.tick declares `answersLateReads` (krn ENC-1920).
TEST(MarketTAReadSelection, ASplitChildBuiltByAPushGetsTheSameTradesLaterKeys) {
  const market::TASlots slots{market::MarketConfig{}};
  using S = market::TASlots;
  const std::vector<std::pair<std::string, std::string>> pairs = {
    {"macd_line", "macd_signal"}, {"macd_line", "macd_histogram"},
    {"sma_5", "ema_12"}, {slots.names[S::Momentum], slots.names[S::Roc]},
    {"rsi_14", "bollinger_lower"},
    // the child's key BEFORE the head's: the full suite had passed it, so
    // the child's first value comes from the next trade, in both.
    {"macd_signal", "macd_line"}};
  util::Config cfg;
  for (const auto& [head, child] : pairs) {
    const std::string json = R"({"streamKey":"NVDA","field":")" + head +
        R"(","node":{"type":"GroupSplit","child":{"type":"Listener","field":")" + child + R"("}}})";
    rapidjson::Document d;
    d.Parse(json.c_str());
    const auto a = engine::analyzeFill(d, cfg);
    EXPECT_TRUE(a.fillable()) << json << refusals(a);
    const auto now = runTree(json, false);
    const auto old = runTree(json, true);
    ASSERT_GT(old.size(), 40u) << json;
    ASSERT_EQ(now.size(), old.size()) << json;
    for (std::size_t i = 0; i < now.size(); ++i)
      EXPECT_EQ(std::memcmp(&now[i], &old[i], sizeof(double)), 0) << json << " #" << i;
  }
}

// ---------- ENC-1921: a late-declared read is answered exactly ----------
//
// A GroupSplit/SymbolSplit builds its child when the child's first value
// arrives, after that trade's compute, so a pull or lookback read inside it is
// declared after the computer chose what to compute. krn ENC-1920 tells the
// computer before that reader's first read (`IEventComputer::onLateRead`), and
// MarketTickComputer writes the output then (ENC-1921). These tests replace
// the canary TheFillRefusesALazyChildThatPullsOrClocks: the fill accepts the
// tree, and its output is exactly the output with the indicator read all
// along — for a split headed on a value the Dispatcher delivers, and for one
// headed on a TA key (the computer's own push, delivered after the computer
// loops since krn ENC-1931). Each has its control with the answer off.
namespace {

struct Out {
  std::int64_t t { 0 };
  double       v { 0.0 };
  bool         warm { false };
  bool operator==(const Out& o) const {
    return t == o.t && warm == o.warm && std::memcmp(&v, &o.v, sizeof(double)) == 0;
  }
};

struct OutSink final : INode {
  std::vector<Out> out;
  void onValue(const StreamValue& sv) override {
    if (const double* d = std::get_if<double>(&sv.value))
      out.push_back(Out{sv.eventTimeNs, *d, sv.warm});
  }
  void shutdown() noexcept override {}
};

// The fix switched off: the same computer, without the late-read answer (the
// engine's default `onLateRead`, as before ENC-1921).
struct WithoutLateReads final : engine::IEventComputer {
  std::unique_ptr<engine::IEventComputer> inner;
  explicit WithoutLateReads(std::unique_ptr<engine::IEventComputer> c) : inner(std::move(c)) {}
  std::string_view eventType() const override { return inner->eventType(); }
  void compute(const std::string& symbol, const engine::FieldSource& fields,
               engine::ComputeContext& ctx) override {
    inner->compute(symbol, fields, ctx);
  }
};

// While alive, the process's computer registry holds only the market
// connector's own "tick" registration (the test bootstrap's: its factory and
// fill declaration), its factory wrapped when `lateReads` is false and its
// `answersLateReads` cleared when `declareLateReads` is false. Put back on
// destruction.
class OnlyMarketTick {
public:
  explicit OnlyMarketTick(bool lateReads, bool declareLateReads = true) {
    using Reg = engine::EventComputerRegistry;
    saved_ = Reg::exchangeForTest({});
    Reg::Table mine;
    for (const auto& e : saved_["tick"]) {
      if (e.name != "market.tick") continue;
      Reg::Entry entry = e;
      if (!lateReads)
        entry.factory = [f = e.factory](const util::Config& c) -> std::unique_ptr<engine::IEventComputer> {
          return std::make_unique<WithoutLateReads>(f(c));
        };
      if (!declareLateReads)
        entry.fill = [f = e.fill](const util::Config& c) {
          auto d = f(c);
          d.answersLateReads = false;
          return d;
        };
      mine["tick"].push_back(std::move(entry));
    }
    found_ = mine["tick"].size();
    Reg::exchangeForTest(std::move(mine));
  }
  ~OnlyMarketTick() { engine::EventComputerRegistry::exchangeForTest(std::move(saved_)); }
  OnlyMarketTick(const OnlyMarketTick&) = delete;
  OnlyMarketTick& operator=(const OnlyMarketTick&) = delete;
  std::size_t found() const { return found_; }
private:
  engine::EventComputerRegistry::Table saved_;
  std::size_t found_ { 0 };
};

enum class Reads {
  Selected,   // only what the tree reads (the late reader is the only one)
  CoReader,   // another request reads the same indicator from the start
  All,        // every output read from the start: the full suite
};

constexpr std::size_t kLateTicks = 120;
// The trade from which the feed carries the raw field "signal" (its price).
// A split headed on it builds its child there, mid-stream, with sma_20
// already flowing: the child's first read is the late one.
constexpr std::size_t kSignalFrom = 30;

// The tree on a pool-less Dispatcher (the fill replay's shape) whose tick
// computer is the registry's market.tick, over `kLateTicks` trades.
std::vector<Out> runLate(const std::string& json, Reads reads, bool lateReads,
                         std::size_t signalFrom = kSignalFrom) {
  OnlyMarketTick only(lateReads);
  EXPECT_EQ(only.found(), 1u) << "the bootstrap's market.tick registration";
  rapidjson::Document d;
  d.Parse(json.c_str());
  EXPECT_FALSE(d.HasParseError()) << json;
  util::Config cfg;
  cfg.taHistoryMax = 40;
  AtomicStore store;
  Dispatcher disp(nullptr, &store, cfg);
  if (reads == Reads::All)
    for (const auto& k : allKeys(market::MarketConfig{})) store.declareRead(kSym, k);
  tree::Deps deps;
  deps.store = &store;
  deps.dispatcher = &disp;
  std::vector<tree::BuiltChain> chains;
  if (reads == Reads::CoReader) {
    rapidjson::Document co;
    co.Parse(R"({"streamKey":"NVDA","field":"sma_20"})");
    chains.push_back(tree::buildForRequest(co, deps, std::make_shared<OutSink>()));
  }
  auto sink = std::make_shared<OutSink>();
  chains.push_back(tree::buildForRequest(d, deps, sink));
  const auto ticks = makeTicks(kLateTicks);
  for (std::size_t i = 0; i < ticks.size(); ++i) {
    const Tick& t = ticks[i];
    auto p = std::make_shared<rapidjson::Document>();
    p->SetObject();
    p->AddMember("price", t.price, p->GetAllocator());
    p->AddMember("volume", t.volume, p->GetAllocator());
    if (i >= signalFrom) p->AddMember("signal", t.price, p->GetAllocator());
    Event ev;
    ev.type = "tick";
    ev.symbol = kSym;
    ev.payload = p;
    ev.eventTimeNs = (kT0Ms + t.ms) * kMsNs;
    disp.onTick(ev);
  }
  for (auto& c : chains) {
    for (auto& n : c.keepAlive) if (n) n->shutdown();
    if (c.head) c.head->shutdown();
  }
  return sink->out;
}

std::vector<std::string> lateTrees() {
  std::vector<std::string> out;
  for (const std::string split : {"GroupSplit", "SymbolSplit"}) {
    // A pulled child: reads sma_20 as each trade's price arrives.
    out.push_back(R"({"streamKey":"NVDA","field":"signal","node":{"type":")" + split +
                  R"(","child":{"type":"AtomicAccessor","field":"sma_20"}}})");
    // A clocked child: the split under a bucketing clock, which re-reads
    // sma_20 as of each bar's own last event time (a lookback).
    out.push_back(R"({"streamKey":"NVDA","field":"signal","node":{"type":"BucketTime","ms":5000,)"
                  R"("child":{"type":")" + split +
                  R"(","child":{"type":"AtomicAccessor","streamKey":"NVDA","field":"sma_20"}}}})");
  }
  return out;
}

} // namespace

namespace {
// A split headed on a TA key: built inside the computer's own push of it.
std::vector<std::string> midPushTrees() {
  std::vector<std::string> out;
  for (const std::string head : {"sma_5", "macd_line"})
    for (const std::string split : {"GroupSplit", "SymbolSplit"})
      out.push_back(R"({"streamKey":"NVDA","field":")" + head + R"(","node":{"type":")" + split +
                    R"(","child":{"type":"AtomicAccessor","field":"sma_20"}}})");
  return out;
}

bool refusedForLateReads(const engine::FillAnalysis& a) {
  for (const auto& r : a.refusals)
    if (r.culprit.find("market.tick") != std::string::npos &&
        r.reason.find("answersLateReads") != std::string::npos)
      return true;
  return false;
}
} // namespace

// The fill accepts every tree whose lazily built node reads a TA output, the
// sma_5- and macd_line-headed shapes included, BECAUSE market.tick declares
// `answersLateReads`: with the declaration stripped from the same
// registration (the control), each is refused by that rule.
TEST(MarketTALateRead, TheFillAcceptsALazyChildThatReadsATaOutput) {
  auto trees = lateTrees();
  for (const auto& t : midPushTrees()) trees.push_back(t);
  for (const auto& json : trees) {
    rapidjson::Document d;
    d.Parse(json.c_str());
    ASSERT_FALSE(d.HasParseError()) << json;
    {
      OnlyMarketTick declared(true);
      const auto a = engine::analyzeFill(d, util::Config{});
      EXPECT_TRUE(a.fillable()) << json << refusals(a);
    }
    {
      OnlyMarketTick stripped(true, /*declareLateReads=*/false);
      const auto a = engine::analyzeFill(d, util::Config{});
      EXPECT_FALSE(a.fillable()) << json;
      EXPECT_TRUE(refusedForLateReads(a)) << json << refusals(a);
    }
  }
}

// THE EXACT-MATCH TEST. A split headed on "signal" (a raw field the Dispatcher
// delivers, first carried at trade 30) builds its child mid-stream, where krn
// calls the hook before the child's first read. With only the tree reading
// sma_20, its output is the output with every key read all along (the full
// suite), element by element and bit for bit, warm bits included; and the
// same with another request reading sma_20 from the start: 90 = 90 for the
// pulled child, 17 = 17 for the clocked one.
TEST(MarketTALateRead, ALateReadEqualsTheIndicatorReadAllAlong) {
  for (const auto& json : lateTrees()) {
    const bool clocked = json.find("BucketTime") != std::string::npos;
    const auto full = runLate(json, Reads::All, true);
    const auto alone = runLate(json, Reads::Selected, true);
    const auto shared = runLate(json, Reads::CoReader, true);
    EXPECT_EQ(full.size(), clocked ? 17u : 90u) << json;
    EXPECT_EQ(alone.size(), full.size()) << json;
    EXPECT_EQ(shared.size(), full.size()) << json;
    EXPECT_TRUE(alone == full) << json;
    EXPECT_TRUE(shared == full) << json;
    EXPECT_TRUE(std::any_of(full.begin(), full.end(), [](const Out& o) { return o.warm; })) << json;
  }
}

// The same, with the child built at trade 5, before sma_20's warm-up (19
// earlier trades) is met: the answer's returned time and its cold path decide
// the warm bits there, and they must be live's — cold, then warm from the
// same trade as read all along. Values bit for bit as above.
TEST(MarketTALateRead, ALateReadBeforeTheWarmUpIsColdExactlyAsLive) {
  for (const auto& json : lateTrees()) {
    const auto full = runLate(json, Reads::All, true, 5);
    const auto alone = runLate(json, Reads::Selected, true, 5);
    const auto shared = runLate(json, Reads::CoReader, true, 5);
    ASSERT_FALSE(full.empty()) << json;
    EXPECT_FALSE(full.front().warm) << json;
    EXPECT_TRUE(full.back().warm) << json;
    EXPECT_TRUE(alone == full) << json;
    EXPECT_TRUE(shared == full) << json;
  }
}

namespace {
// The registry's market.tick on a pool-less Dispatcher, driven tick by tick
// with explicit event times and an optional price, for the answer's edges.
struct LateRig {
  OnlyMarketTick only { true };
  AtomicStore store;
  util::Config cfg;
  std::unique_ptr<Dispatcher> disp;
  explicit LateRig(int historyMax) {
    cfg.taHistoryMax = historyMax;
    disp = std::make_unique<Dispatcher>(nullptr, &store, cfg);
  }
  void tick(std::int64_t ns, std::optional<double> price) {
    auto p = std::make_shared<rapidjson::Document>();
    p->SetObject();
    if (price) p->AddMember("price", *price, p->GetAllocator());
    p->AddMember("volume", 1.0, p->GetAllocator());
    Event ev;
    ev.type = "tick";
    ev.symbol = kSym;
    ev.payload = p;
    ev.eventTimeNs = ns;
    disp->onTick(ev);
  }
  bool warm(std::int64_t ns) const { return disp->derivedWarmAt(kSym, "mean", ns); }
};
constexpr std::int64_t kSpan = 1'000'000;   // a lookback wider than every test
} // namespace

// The returned time, for a lookback declared once the warm-up is met inside
// what is kept: warm from the same time as when the lookback was declared
// from the start (live's first warm write), cold before it, and the same
// values as of every time. In order (warm from the 5th trade, at 500), and
// with a tick arriving late below that point (live's first warm write is
// still at 500: the late tick, though at 150, came after it) — once with the
// oldest tick dropped, and once with every tick kept (a lookback on another
// key, `vwap`, keeps them), where the late tick's window is known and its
// call is past the warm-up, yet live was not warm at 150.
TEST(MarketTALateRead, ALateLookbackIsWarmFromLivesFirstWarmWrite) {
  struct Case { std::vector<std::int64_t> times; bool keepAll; };
  const std::vector<Case> cases = {
    {{100, 200, 300, 400, 500}, false},
    {{100, 200, 300, 400, 500, 150}, false},
    {{100, 200, 300, 400, 500, 150}, true}};
  for (const auto& c : cases) {
    const std::string at = " arrivals " + std::to_string(c.times.size()) +
                           (c.keepAll ? " keepAll" : "");
    const bool nothingDropped = c.keepAll || std::is_sorted(c.times.begin(), c.times.end());
    auto feed = [&c](LateRig& r) {
      for (std::size_t i = 0; i < c.times.size(); ++i)
        r.tick(c.times[i], 10.0 + 1.5 * static_cast<double>(i));
    };
    LateRig late(5);
    if (c.keepAll) late.store.declareLookback(kSym, "vwap", kSpan);
    feed(late);
    late.store.declareLookback(kSym, "mean", kSpan);
    LateRig all(5);
    if (c.keepAll) all.store.declareLookback(kSym, "vwap", kSpan);
    all.store.declareLookback(kSym, "mean", kSpan);
    feed(all);
    for (std::int64_t t : {100, 150, 200, 300, 400, 499, 500}) {
      EXPECT_EQ(late.warm(t), all.warm(t)) << t << at;
      // Warm means exact. With nothing dropped every time is; with the oldest
      // tick dropped, the windows that need it are not written (cold, never
      // guessed).
      if (late.warm(t) || nothingDropped)
        EXPECT_TRUE(sameValue(late.store.getAsOf(kSym, "mean", t), all.store.getAsOf(kSym, "mean", t)))
            << t << at;
    }
    EXPECT_FALSE(all.warm(400)) << at;
    EXPECT_TRUE(all.warm(500)) << at;
    for (LateRig* r : {&late, &all}) {
      r->store.withdrawLookback(kSym, "mean", kSpan);
      if (c.keepAll) r->store.withdrawLookback(kSym, "vwap", kSpan);
    }
  }
}

// Review finding 1: after a late tick, a trade with no price is not a write.
// `mean` (taHistoryMax 5: warm-up 4) has had 4 priced trades (one late) and a
// priceless one; read all along it was never written warm, so neither is the
// answer — not warmed by counting the priceless call.
TEST(MarketTALateRead, APricelessCallDoesNotWarmTheAnswerAfterALateTick) {
  auto feed = [](LateRig& r) {
    r.tick(100, 10.0);
    r.tick(200, 11.0);
    r.tick(300, 12.0);
    r.tick(50, 9.0);         // late
    r.tick(400, std::nullopt);
  };
  LateRig late(5);
  feed(late);
  late.store.declareRead(kSym, "mean");
  LateRig all(5);
  all.store.declareRead(kSym, "mean");
  feed(all);
  for (std::int64_t t : {50, 100, 200, 300, 400}) {
    EXPECT_FALSE(all.warm(t)) << t;
    EXPECT_FALSE(late.warm(t)) << t;
  }
  EXPECT_TRUE(sameValue(late.store.get(kSym, "mean"), all.store.get(kSym, "mean")));
}

// Review finding 2: one request's late read never changes what another reads.
// `mean` is read from the start; priceless trades before the symbol's first
// price count toward the engine's warm-up but not the computer's. Another
// request's lookback on the key must leave the co-reader's warmth as it was.
TEST(MarketTALateRead, ALateReadOfAKeyAlreadyReadLeavesItsWarmthAlone) {
  LateRig r(5);
  r.store.declareRead(kSym, "mean");
  for (std::int64_t t : {10, 20, 30, 40, 50}) r.tick(t, std::nullopt);
  r.tick(100, 10.0);
  r.tick(200, 11.0);
  r.tick(300, 12.0);
  const bool before = r.warm(300);
  ASSERT_TRUE(before);   // the engine's count: 7 earlier records
  r.store.declareLookback(kSym, "mean", kSpan);
  EXPECT_EQ(r.warm(300), before);
  r.store.withdrawLookback(kSym, "mean", kSpan);
}

// Review finding 3: a key read, then unread, then read again with a lookback.
// The store may still hold versions from before it went unread, under the
// key's old warmth; the answer cannot recompute the dropped span, so the key
// is cold until a compute's warm write, never warm over a stale value.
TEST(MarketTALateRead, AKeyReadAgainAfterAnUnreadSpanIsColdUntilItsNextWrite) {
  LateRig r(5);
  auto rec = std::make_shared<Recorder>();
  r.disp->registerListener(kSym, "mean", rec);
  std::int64_t t = 0;
  for (int i = 1; i <= 10; ++i) r.tick(t = 100 * i, 10.0 + i);
  ASSERT_TRUE(r.warm(t));
  r.disp->unregisterListener(kSym, "mean", rec);
  for (int i = 11; i <= 30; ++i) r.tick(t = 100 * i, 10.0 + 3 * i);
  r.store.declareLookback(kSym, "mean", kSpan);
  for (std::int64_t at : {1500, 2500, 2900, 3000}) EXPECT_FALSE(r.warm(at)) << at;
  r.tick(3100, 200.0);
  EXPECT_TRUE(r.warm(3100));
  r.store.withdrawLookback(kSym, "mean", kSpan);
}

// THE CONTROL, for each tree above. The same run with the answer switched off
// misses the child's first read: one value fewer alone than read all along
// (89 against 90, 16 against 17), while a co-reader hides it — the co-tenancy
// dependence the answer removes.
TEST(MarketTALateRead, ControlWithoutTheAnswerTheLoneChildMissesItsFirstRead) {
  for (const auto& json : lateTrees()) {
    const auto full = runLate(json, Reads::All, false);
    const auto alone = runLate(json, Reads::Selected, false);
    const auto shared = runLate(json, Reads::CoReader, false);
    EXPECT_EQ(alone.size() + 1, full.size()) << json;
    EXPECT_TRUE(shared == full) << json;
  }
}

// THE TICKET'S ORIGINAL SHAPES (ENC-1913's measurement): a split headed on a
// TA key, so its child is built by the computer's own push of that key, and
// the child pulls sma_20. krn ENC-1931 delivers that push after the computer
// loops, so the hook answers before the child's first read: alone, read all
// along and with a co-reader, 119 = 119 = 119, bit for bit, warm bits
// included.
TEST(MarketTALateRead, AChildBuiltByTheComputersOwnPushEqualsTheIndicatorReadAllAlong) {
  for (const auto& json : midPushTrees()) {
    const auto full = runLate(json, Reads::All, true);
    const auto alone = runLate(json, Reads::Selected, true);
    const auto shared = runLate(json, Reads::CoReader, true);
    EXPECT_EQ(full.size(), 119u) << json;
    EXPECT_EQ(alone.size(), full.size()) << json;
    EXPECT_EQ(shared.size(), full.size()) << json;
    EXPECT_TRUE(alone == full) << json;
    EXPECT_TRUE(shared == full) << json;
    EXPECT_TRUE(std::any_of(full.begin(), full.end(), [](const Out& o) { return o.warm; })) << json;
  }
}

// ITS CONTROL: the answer switched off, the lone child misses its first read
// (118 against 119) and a co-reader hides it.
TEST(MarketTALateRead, ControlWithoutTheAnswerAChildBuiltByAPushMissesItsFirstRead) {
  for (const auto& json : midPushTrees()) {
    const auto full = runLate(json, Reads::All, false);
    const auto alone = runLate(json, Reads::Selected, false);
    const auto shared = runLate(json, Reads::CoReader, false);
    EXPECT_EQ(alone.size() + 1, full.size()) << json;
    EXPECT_TRUE(shared == full) << json;
  }
}

// ===== SCRATCH (review) =====
namespace {
struct Ev { std::string sym; std::int64_t ms; std::optional<double> price; bool signal; };
std::vector<Out> runGen(const std::string& json, Reads reads, const std::vector<Ev>& evs,
                        int H = 40, std::vector<std::string> coJsons = {},
                        std::vector<std::string> allSyms = {"NVDA"},
                        std::vector<Out>* coOut = nullptr, bool preLookback = false) {
  OnlyMarketTick only(true);
  rapidjson::Document d;
  d.Parse(json.c_str());
  EXPECT_FALSE(d.HasParseError()) << json;
  util::Config cfg;
  cfg.taHistoryMax = H;
  AtomicStore store;
  Dispatcher disp(nullptr, &store, cfg);
  if (reads == Reads::All)
    for (const auto& s : allSyms)
      for (const auto& k : allKeys(market::MarketConfig{})) store.declareRead(s, k);
  if (preLookback)
    for (const auto& s : allSyms)
      for (const auto& k : allKeys(market::MarketConfig{})) store.declareLookback(s, k, 1'000'000'000'000LL);
  tree::Deps deps;
  deps.store = &store;
  deps.dispatcher = &disp;
  std::vector<tree::BuiltChain> chains;
  std::vector<std::shared_ptr<OutSink>> cos;
  if (reads == Reads::CoReader) {
    for (auto& cj : coJsons) {
      rapidjson::Document co;
      co.Parse(cj.c_str());
      EXPECT_FALSE(co.HasParseError()) << cj;
      cos.push_back(std::make_shared<OutSink>());
      chains.push_back(tree::buildForRequest(co, deps, cos.back()));
    }
  }
  auto sink = std::make_shared<OutSink>();
  chains.push_back(tree::buildForRequest(d, deps, sink));
  for (const auto& e : evs) {
    auto p = std::make_shared<rapidjson::Document>();
    p->SetObject();
    if (e.price) p->AddMember("price", *e.price, p->GetAllocator());
    p->AddMember("volume", 3.0, p->GetAllocator());
    if (e.signal) p->AddMember("signal", e.price ? *e.price : 1.0, p->GetAllocator());
    Event ev;
    ev.type = "tick";
    ev.symbol = e.sym;
    ev.payload = p;
    ev.eventTimeNs = (kT0Ms + e.ms) * kMsNs;
    disp.onTick(ev);
  }
  for (auto& c : chains) {
    for (auto& n : c.keepAlive) if (n) n->shutdown();
    if (c.head) c.head->shutdown();
  }
  if (coOut && !cos.empty()) *coOut = cos.front()->out;
  return sink->out;
}
std::string dump(const std::vector<Out>& o) {
  std::string s;
  for (auto& x : o) s += std::to_string((x.t / kMsNs) - kT0Ms) + ":" + std::to_string(x.v) + (x.warm ? "w " : "c ");
  return s;
}
void cmp3(const std::string& tag, const std::vector<Out>& full, const std::vector<Out>& alone,
          const std::vector<Out>& shared) {
  bool a = alone == full, s = shared == full;
  std::printf("[%s] full=%zu alone=%zu shared=%zu  alone==full:%d shared==full:%d\n", tag.c_str(),
              full.size(), alone.size(), shared.size(), a, s);
  if (!a || !s) {
    std::printf("  full : %s\n  alone: %s\n  share: %s\n", dump(full).c_str(), dump(alone).c_str(), dump(shared).c_str());
  }
}
std::vector<Ev> evsFrom(const std::vector<Tick>& t, std::size_t signalFrom, const std::string& sym = "NVDA") {
  std::vector<Ev> out;
  for (std::size_t i = 0; i < t.size(); ++i) out.push_back(Ev{sym, t[i].ms, t[i].price, i >= signalFrom});
  return out;
}
} // namespace

TEST(ReviewScratch, Stragglers) {
  const auto ordered = makeTicks(120);
  const auto live = withStragglers(ordered, {{7, 5}, {28, 6}, {29, 3}, {45, 20}, {60, 2}, {90, 1}});
  // signal from arrival 30
  auto evs = evsFrom(live, 30);
  for (const auto& json : lateTrees()) {
    auto full = runGen(json, Reads::All, evs);
    auto alone = runGen(json, Reads::Selected, evs);
    auto shared = runGen(json, Reads::CoReader, evs, 40, {R"({"streamKey":"NVDA","field":"sma_20"})"});
    cmp3("straggler " + json, full, alone, shared);
  }
  for (const auto& json : midPushTrees()) {
    auto full = runGen(json, Reads::All, evs);
    auto alone = runGen(json, Reads::Selected, evs);
    auto shared = runGen(json, Reads::CoReader, evs, 40, {R"({"streamKey":"NVDA","field":"sma_20"})"});
    cmp3("straggler-mid " + json, full, alone, shared);
  }
}

TEST(ReviewScratch, ListenerAndNested) {
  auto evs = evsFrom(makeTicks(120), 30);
  std::vector<std::string> trees = {
    R"({"streamKey":"NVDA","field":"signal","node":{"type":"GroupSplit","child":{"type":"Listener","field":"sma_20"}}})",
    R"({"streamKey":"NVDA","field":"sma_5","node":{"type":"GroupSplit","child":{"type":"Listener","field":"sma_20"}}})",
    R"({"streamKey":"NVDA","field":"signal","node":{"type":"GroupSplit","child":{"type":"Listener","field":"sma_5","node":{"type":"GroupSplit","child":{"type":"AtomicAccessor","field":"sma_20"}}}}})",
    R"({"streamKey":"NVDA","field":"signal","node":{"type":"GroupSplit","child":{"type":"Listener","field":"sma_5","node":{"type":"GroupSplit","child":{"type":"Listener","field":"rsi_14","node":{"type":"GroupSplit","child":{"type":"AtomicAccessor","field":"sma_20"}}}}}}})",
    R"({"streamKey":"NVDA","field":"signal","node":{"type":"BucketTime","ms":5000,"child":{"type":"GroupSplit","child":{"type":"AtomicAccessor","streamKey":"NVDA","field":"rsi_14"}}}})",
    R"({"streamKey":"NVDA","field":"signal","node":{"type":"BucketTime","ms":3000,"child":{"type":"GroupSplit","child":{"type":"AtomicAccessor","streamKey":"NVDA","field":"sma_5"}}}})",
  };
  for (const auto& json : trees) {
    rapidjson::Document d; d.Parse(json.c_str());
    auto a = engine::analyzeFill(d, util::Config{});
    std::printf("fillable=%d %s%s\n", a.fillable(), json.c_str(), refusals(a).c_str());
    auto full = runGen(json, Reads::All, evs);
    auto alone = runGen(json, Reads::Selected, evs);
    auto shared = runGen(json, Reads::CoReader, evs, 40, {R"({"streamKey":"NVDA","field":"sma_20"})", R"({"streamKey":"NVDA","field":"rsi_14"})", R"({"streamKey":"NVDA","field":"sma_5"})"});
    cmp3(json, full, alone, shared);
  }
}

TEST(ReviewScratch, TwoSymbols) {
  auto a = makeTicks(120, 1), b = makeTicks(120, 2);
  std::vector<Ev> evs;
  for (std::size_t i = 0; i < 120; ++i) {
    evs.push_back(Ev{"NVDA", a[i].ms, a[i].price, i >= 30});
    evs.push_back(Ev{"AMD", b[i].ms + 1, b[i].price, i >= 50});
  }
  std::vector<std::string> trees = {
    R"({"streamKey":"NVDA","field":"signal","node":{"type":"SymbolSplit","child":{"type":"AtomicAccessor","field":"sma_20"}}})",
    R"({"streamKey":"AMD","field":"signal","node":{"type":"GroupSplit","child":{"type":"AtomicAccessor","streamKey":"NVDA","field":"sma_20"}}})",
    R"({"streamKey":"NVDA","field":"sma_5","node":{"type":"GroupSplit","child":{"type":"AtomicAccessor","streamKey":"AMD","field":"sma_20"}}})",
    R"({"streamKey":"NVDA","field":"signal","node":{"type":"BucketTime","ms":5000,"child":{"type":"GroupSplit","child":{"type":"AtomicAccessor","streamKey":"AMD","field":"sma_20"}}}})",
  };
  for (const auto& json : trees) {
    rapidjson::Document d; d.Parse(json.c_str());
    auto an = engine::analyzeFill(d, util::Config{});
    std::printf("fillable=%d %s%s\n", an.fillable(), json.c_str(), refusals(an).c_str());
    auto full = runGen(json, Reads::All, evs, 40, {}, {"NVDA", "AMD"});
    auto alone = runGen(json, Reads::Selected, evs);
    auto shared = runGen(json, Reads::CoReader, evs, 40, {R"({"streamKey":"NVDA","field":"sma_20"})", R"({"streamKey":"AMD","field":"sma_20"})"});
    cmp3(json, full, alone, shared);
  }
}

TEST(ReviewScratch, LatenessRefire) {
  const auto ordered = makeTicks(120);
  for (auto delays : std::vector<std::map<std::size_t, std::size_t>>{
         {{25, 15}}, {{25, 15}, {33, 10}}, {{12, 30}, {26, 20}}, {{5, 40}}}) {
    const auto live = withStragglers(ordered, delays);
    auto evs = evsFrom(live, 30);
    for (const std::string key : {"sma_20", "sma_5", "rsi_14"}) {
      for (const std::string ms : {"5000", "2000"}) {
        std::string json = R"({"streamKey":"NVDA","field":"signal","node":{"type":"BucketTime","ms":)" + ms +
            R"(,"latenessMs":60000,"child":{"type":"GroupSplit","child":{"type":"AtomicAccessor","streamKey":"NVDA","field":")" + key + R"("}}}})";
        rapidjson::Document d; d.Parse(json.c_str());
        auto an = engine::analyzeFill(d, util::Config{});
        auto full = runGen(json, Reads::All, evs);
        auto alone = runGen(json, Reads::Selected, evs);
        auto shared = runGen(json, Reads::CoReader, evs, 40, {R"({"streamKey":"NVDA","field":")" + key + R"("})"});
        cmp3("fillable=" + std::to_string(an.fillable()) + " d" + std::to_string(delays.begin()->first) + " " + key + " ms" + ms, full, alone, shared);
      }
    }
  }
}

TEST(ReviewScratch, ClockTruth) {
  auto evs = evsFrom(makeTicks(120), 30);
  for (const std::string key : {"sma_20", "sma_5", "lastPrice"}) {
    std::string json = R"({"streamKey":"NVDA","field":"signal","node":{"type":"BucketTime","ms":5000,"child":{"type":"GroupSplit","child":{"type":"AtomicAccessor","streamKey":"NVDA","field":")" + key + R"("}}}})";
    auto truth = runGen(json, Reads::All, evs, 40, {}, {"NVDA"}, nullptr, true);
    auto full = runGen(json, Reads::All, evs);
    auto alone = runGen(json, Reads::Selected, evs);
    cmp3("truth-vs " + key + " (full slot=truth)", truth, alone, full);
  }
}

TEST(ReviewScratch, ReadUnreadListenerRead) {
  for (bool viaListener : {false, true}) {
    LateRig r(5);
    LateRig all(5);
    all.store.declareLookback(kSym, "mean", kSpan);
    auto rec = std::make_shared<Recorder>();
    r.disp->registerListener(kSym, "mean", rec);
    std::int64_t t = 0;
    for (int i = 1; i <= 10; ++i) { r.tick(t = 100 * i, 10.0 + i); all.tick(t, 10.0 + i); }
    r.disp->unregisterListener(kSym, "mean", rec);
    for (int i = 11; i <= 30; ++i) { r.tick(t = 100 * i, 10.0 + 3 * i); all.tick(t, 10.0 + 3 * i); }
    auto rec2 = std::make_shared<Recorder>();
    if (viaListener) r.disp->registerListener(kSym, "mean", rec2);
    r.tick(3100, 200.0); all.tick(3100, 200.0);
    r.store.declareLookback(kSym, "mean", kSpan);
    for (std::int64_t at : {1000, 1500, 2500, 2900, 3000, 3100}) {
      auto a = r.store.getAsOf(kSym, "mean", at), b = all.store.getAsOf(kSym, "mean", at);
      std::printf("viaListener=%d at=%lld warm=%d allwarm=%d val=%s all=%s same=%d\n", viaListener, (long long)at,
                  r.warm(at), all.warm(at),
                  a ? std::to_string(std::get<double>(*a)).c_str() : "-",
                  b ? std::to_string(std::get<double>(*b)).c_str() : "-", sameValue(a, b));
    }
    r.store.withdrawLookback(kSym, "mean", kSpan);
    all.store.withdrawLookback(kSym, "mean", kSpan);
  }
}

TEST(ReviewScratch, ReadUnreadListenerReadLookback) {
  LateRig r(5);
  LateRig all(5);
  all.store.declareLookback(kSym, "mean", kSpan);
  r.store.declareLookback(kSym, "mean", kSpan);
  std::int64_t t = 0;
  for (int i = 1; i <= 10; ++i) { r.tick(t = 100 * i, 10.0 + i); all.tick(t, 10.0 + i); }
  r.store.withdrawLookback(kSym, "mean", kSpan);
  for (int i = 11; i <= 30; ++i) { r.tick(t = 100 * i, 10.0 + 3 * i); all.tick(t, 10.0 + 3 * i); }
  auto rec2 = std::make_shared<Recorder>();
  r.disp->registerListener(kSym, "mean", rec2);
  r.tick(3100, 200.0); all.tick(3100, 200.0);
  r.store.declareLookback(kSym, "mean", kSpan);
  for (std::int64_t at : {1000, 1500, 2500, 2900, 3000, 3100}) {
    auto a = r.store.getAsOf(kSym, "mean", at), b = all.store.getAsOf(kSym, "mean", at);
    std::printf("LB at=%lld warm=%d allwarm=%d val=%s all=%s same=%d\n", (long long)at,
                r.warm(at), all.warm(at),
                a ? std::to_string(std::get<double>(*a)).c_str() : "-",
                b ? std::to_string(std::get<double>(*b)).c_str() : "-", sameValue(a, b));
  }
  r.store.withdrawLookback(kSym, "mean", kSpan);
  all.store.withdrawLookback(kSym, "mean", kSpan);
}

namespace {
struct Builder final : INode {
  Dispatcher* d; std::string key; std::shared_ptr<Recorder> child; bool built = false;
  void onValue(const StreamValue&) override {
    if (!built) { built = true; d->registerListener(kSym, key, child); }
  }
  void shutdown() noexcept override {}
};
}
TEST(ReviewScratch, InlineRecheck) {
  const auto ta = shortTa();
  const auto ticks = makeTicks(60);
  for (std::string later : {"ema_5", "macd_signal", "sma_3"}) {
    std::vector<double> got[2];
    for (int mode = 0; mode < 2; ++mode) {
      Rig r(40, ta);
      if (mode == 1) for (const auto& k : allKeys(ta)) r.store.declareRead(kSym, k);
      auto b = std::make_shared<Builder>();
      b->d = r.dispatcher.get(); b->key = later; b->child = std::make_shared<Recorder>();
      r.dispatcher->registerListener(kSym, "sma_3", b);
      r.feed(ticks);
      got[mode] = b->child->seen;
    }
    for (std::size_t i = 0; i < std::min<std::size_t>(6, got[0].size()); ++i) std::printf("  #%zu sel=%.17g full=%.17g\n", i, got[0][i], got[1][i]);
    std::size_t nd = 0; for (std::size_t i = 0; i < got[0].size(); ++i) nd += got[0][i] != got[1][i];
    std::printf("  ndiff=%zu\n", nd);
    std::printf("INLINE later=%s sel=%zu full=%zu equal=%d\n", later.c_str(), got[0].size(), got[1].size(), got[0] == got[1]);
  }
}

TEST(ReviewScratch, PricelessBeforeAdmissionAlone) {
  LateRig alone(5), co(5);
  co.store.declareRead(kSym, "mean");
  for (LateRig* r : {&alone, &co}) {
    for (std::int64_t t : {10, 20, 30, 40, 50}) r->tick(t, std::nullopt);
    r->tick(100, 10.0); r->tick(200, 11.0); r->tick(300, 12.0);
  }
  alone.store.declareRead(kSym, "mean");
  std::printf("PB at300 alone=%d co=%d same=%d\n", alone.warm(300), co.warm(300),
              sameValue(alone.store.get(kSym, "mean"), co.store.get(kSym, "mean")));
  alone.tick(400, 13.0); co.tick(400, 13.0);
  std::printf("PB at400 alone=%d co=%d\n", alone.warm(400), co.warm(400));
}
