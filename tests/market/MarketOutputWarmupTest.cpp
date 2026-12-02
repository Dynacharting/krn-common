// ENC-1905 (krn ENC-1904; chart-fill SPEC D-p, D-y): market.tick declares its
// warm-up PER OUTPUT FIELD, so a tree that reads only a pass-through
// (lastPrice) fills from the first trade instead of waiting `taHistoryMax`
// trades of TA warm-up it never reads (the 08:35 first-morning quirk).
//
// What is pinned here:
//   * the declaration lists every key the computer writes or notifies, and
//     nothing else (krn treats a key missing from it as never warm);
//   * each listed count is EXACT, by the suite itself: a computer that has
//     seen exactly that many earlier trades computes the live value, and (for
//     an output whose window fits) one fewer does not;
//   * the fill walk plans per tree: a raw-price tree nothing, a TA tree its
//     own count;
//   * the warm/cold bit a Listener sees follows each field's own count.

#include "krn/AtomicStore.hpp"
#include "krn/Dispatcher.hpp"
#include "krn/Event.hpp"
#include "krn/StreamValue.hpp"
#include "krn/engine/EventComputerRegistry.hpp"
#include "krn/engine/Fillability.hpp"
#include "krn/engine/IEventComputer.hpp"
#include "krn/market/MarketTA.hpp"
#include "krn/nodes/INode.hpp"
#include "krn/util/Config.hpp"

#include <gtest/gtest.h>
#include <rapidjson/document.h>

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

std::vector<TickEntry> makeHist(std::size_t n, std::uint64_t seed) {
  std::vector<TickEntry> out;
  std::uint64_t x = seed;
  auto next = [&x] { x = x * 6364136223846793005ULL + 1442695040888963407ULL; return x >> 33; };
  double price = 100.0;
  for (std::size_t i = 0; i < n; ++i) {
    const auto r = next();
    price += static_cast<double>(static_cast<int>(r % 7) - 3) * 0.25;
    const double vol = static_cast<double>(1 + (r >> 8) % 50);
    out.push_back(TickEntry{price, vol, 0.0, 0.0, 0});
  }
  return out;
}

market::MarketConfig shortTa() {
  market::MarketConfig ta;
  ta.taSMA = {3, 10, 300};   // 300: longer than the window
  ta.taEMA = {5, 12};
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

// Every period that MarketConfig accepts at its smallest (review finding:
// an SMA, volume average or Bollinger band of 1 is still emitted only from a
// two-tick window).
market::MarketConfig unitTa() {
  market::MarketConfig ta;
  ta.taSMA = {1, 2};
  ta.taEMA = {1, 2};
  ta.taRSI = 1;
  ta.taMACD_fast = 1;
  ta.taMACD_slow = 1;
  ta.taMACD_signal = 1;
  ta.taBBands_n = 1;
  ta.taMomentum = 1;
  ta.taATR = 1;
  ta.taVolAvg = 1;
  return ta;
}

std::optional<ArgType> valueOf(const std::vector<std::pair<std::string, ArgType>>& r,
                               const std::string& key) {
  std::optional<ArgType> out;
  for (const auto& kv : r)
    if (kv.first == key) out = kv.second;   // last wins, as in the store
  return out;
}

bool sameValue(const std::optional<ArgType>& a, const std::optional<ArgType>& b) {
  if (a.has_value() != b.has_value()) return false;
  if (!a) return true;
  const double* x = std::get_if<double>(&*a);
  const double* y = std::get_if<double>(&*b);
  return x && y && std::memcmp(x, y, sizeof(double)) == 0;
}

// The suite's value for `key` at tick `t` of `hist`, for a computer that saw
// only the `before` trades ahead of it (window: the newest min(before+1, H)).
std::optional<ArgType> valueAfter(const std::vector<TickEntry>& hist, std::size_t t,
                                  std::size_t before, std::size_t H,
                                  const market::MarketConfig& ta, const std::string& key) {
  const std::size_t len = std::min(before + 1, H);
  std::vector<TickEntry> w(hist.begin() + static_cast<std::ptrdiff_t>(t + 1 - len),
                           hist.begin() + static_cast<std::ptrdiff_t>(t + 1));
  return valueOf(computeTAValues(w, ta), key);
}

engine::FillDeclaration marketTickDeclaration(const util::Config& cfg) {
  for (const auto& c : engine::EventComputerRegistry::fillDeclarations())
    if (c.name == "market.tick" && c.fill) return c.fill(cfg);
  ADD_FAILURE() << "market.tick is not registered";
  return {};
}

} // namespace

// Every count is exact: with exactly that many earlier trades the value is
// live's, and with one fewer it is not (when the output's window fits in
// `taHistoryMax`; past it the value is the window's, NaN or absent, both ways).
// From the first trade on: a trade with fewer earlier ones than the count is
// replayed with all of them, as a fill starting at the data's start is.
TEST(MarketOutputWarmup, EachDeclaredCountIsExactByTheSuite) {
  for (const auto& ta : {market::MarketConfig{}, shortTa(), unitTa()}) {
    for (std::size_t H : {std::size_t{1}, std::size_t{2}, std::size_t{40}, std::size_t{60}}) {
      const market::TASlots slots(ta);
      const auto warm = market::tickOutputWarmups(ta, H);
      std::map<std::string, std::uint64_t> count(warm.begin(), warm.end());
      const auto hist = makeHist(3 * H + 20, 0x9E3779B97F4A7C15ULL + H);
      for (std::size_t i = 0; i < slots.names.size(); ++i) {
        const std::string& key = slots.names[i];
        ASSERT_TRUE(count.count(key)) << key;
        const std::size_t c = count[key];
        // Tightness is asserted where a value really depends on its whole
        // window: not under unitTa, where an EMA-1 is the last price and a
        // MACD of equal periods is 0, so the whole-window count is safe but
        // loose.
        const bool fits = slots.windowTicks(i, ta, H) <= H && ta.taEMA.front() != 1;
        int tight = 0;
        for (std::size_t t = 0; t < hist.size(); ++t) {
          const auto live = valueAfter(hist, t, t, H, ta, key);
          EXPECT_TRUE(sameValue(valueAfter(hist, t, std::min(c, t), H, ta, key), live))
              << key << " H=" << H << " t=" << t << " count=" << c;
          if (c > 0 && c <= t && !sameValue(valueAfter(hist, t, c - 1, H, ta, key), live))
            ++tight;
        }
        if (c > 0 && fits) {
          EXPECT_GT(tight, 0) << key << " H=" << H << ": count " << c << " is not tight";
        }
      }
    }
  }
}

// The declaration is the computer's complete output list: exactly the keys it
// writes (bid, ask, spread, timestamp and the suite) and nothing else.
TEST(MarketOutputWarmup, TheDeclarationListsExactlyWhatTheComputerWrites) {
  util::Config cfg;
  cfg.taHistoryMax = 30;
  const auto d = marketTickDeclaration(cfg);
  ASSERT_TRUE(d.outputsDeclared);
  std::map<std::string, std::uint64_t> listed;
  for (const auto& o : d.outputDepths) {
    EXPECT_FALSE(o.field.empty());
    EXPECT_EQ(o.depth.spanNs, 0);
    listed[o.field] = std::max(listed[o.field], o.depth.count);
  }
  EXPECT_EQ(listed["lastPrice"], 0u);
  EXPECT_EQ(listed["volume"], 1u);   // emitted from a two-tick window
  EXPECT_EQ(listed["bid"], 0u);
  EXPECT_EQ(listed["timestamp"], 0u);
  EXPECT_EQ(listed["prevClose"], 1u);
  EXPECT_EQ(listed["sma_5"], 4u);
  EXPECT_EQ(listed["rsi_14"], 14u);
  EXPECT_EQ(listed["ema_12"], 29u);
  EXPECT_EQ(listed["macd_signal"], 29u);

  // Everything the computer writes, with every output read.
  AtomicStore store;
  Dispatcher disp(nullptr, &store, cfg);
  MarketTickComputer comp(cfg, market::MarketConfig{});
  for (const auto& k : market::TASlots(market::MarketConfig{}).names) store.declareRead(kSym, k);
  const auto hist = makeHist(80, 7);
  for (std::size_t i = 0; i < hist.size(); ++i) {
    auto p = std::make_shared<rapidjson::Document>();
    p->SetObject();
    auto& a = p->GetAllocator();
    p->AddMember("price", hist[i].price, a);
    p->AddMember("volume", hist[i].volume, a);
    p->AddMember("bid", hist[i].price - 0.01, a);
    p->AddMember("ask", hist[i].price + 0.01, a);
    Event ev;
    ev.type = "tick";
    ev.symbol = kSym;
    ev.payload = p;
    ev.eventTimeNs = (kT0Ms + static_cast<std::int64_t>(i) * 1000) * kMsNs;
    engine::ComputeContext ctx;
    ctx.store = &store;
    ctx.dispatcher = &disp;
    ctx.eventTimeNs = ev.eventTimeNs;
    comp.computeEvent(ev, ctx);
  }
  std::set<std::string> written;
  for (const auto& [sym, field, v] : store.snapshot())
    if (sym == kSym) written.insert(field);
  std::set<std::string> declared;
  for (const auto& [f, c] : listed) declared.insert(f);
  EXPECT_EQ(written, declared);
}

// The fill walk: a raw-price tree plans no record warm-up (it fills from the
// first trade); a TA tree plans its own output's count.
TEST(MarketOutputWarmup, TheFillWalkPlansOnlyWhatTheTreeReads) {
  util::Config cfg;
  cfg.taHistoryMax = 1000;
  auto plan = [&cfg](const std::string& field) {
    const std::string json = R"({"streamKey":"NVDA","field":")" + field +
        R"(","pipeline":[{"type":"TumblingWindow","periodMs":60000},)"
        R"({"type":"VectorReducer","fn":"last"}]})";
    rapidjson::Document d;
    d.Parse(json.c_str());
    EXPECT_FALSE(d.HasParseError()) << json;
    const auto a = engine::analyzeFill(d, cfg);
    EXPECT_TRUE(a.fillable()) << json;
    return a.warmup;
  };
  EXPECT_EQ(plan("lastPrice").count, 0u);
  EXPECT_EQ(plan("volume").count, 1u);
  EXPECT_EQ(plan("sma_20").count, 19u);
  EXPECT_EQ(plan("rsi_14").count, 14u);
  EXPECT_EQ(plan("macd_signal").count, 999u);
}

namespace {
struct WarmSink final : INode {
  std::vector<bool> warm;
  void onValue(const StreamValue& sv) override { warm.push_back(sv.warm); }
  void shutdown() noexcept override {}
};
} // namespace

// The warm bit through a Dispatcher that builds market.tick from the
// registry: a stored lastPrice is warm from the first trade, sma_5 from the
// fifth (four earlier trades), pushed and stored, as the declaration says.
TEST(MarketOutputWarmup, TheWarmBitFollowsEachFieldsOwnCount) {
  util::Config cfg;
  cfg.taHistoryMax = 30;
  AtomicStore store;
  Dispatcher disp(nullptr, &store, cfg);
  auto sma = std::make_shared<WarmSink>();
  disp.registerListener(kSym, "sma_5", sma);
  store.declareRead(kSym, "lastPrice");
  store.declareRead(kSym, "sma_5");
  const auto hist = makeHist(12, 11);
  auto timeOf = [](std::size_t i) {
    return (kT0Ms + static_cast<std::int64_t>(i) * 1000) * kMsNs;
  };
  for (std::size_t i = 0; i < hist.size(); ++i) {
    auto p = std::make_shared<rapidjson::Document>();
    p->SetObject();
    p->AddMember("price", hist[i].price, p->GetAllocator());
    p->AddMember("volume", hist[i].volume, p->GetAllocator());
    Event ev;
    ev.type = "tick";
    ev.symbol = kSym;
    ev.payload = p;
    ev.eventTimeNs = timeOf(i);
    disp.onTick(ev);
  }
  for (std::size_t i = 0; i < hist.size(); ++i) {
    EXPECT_TRUE(disp.derivedWarmAt(kSym, "lastPrice", timeOf(i))) << "lastPrice trade #" << i;
    EXPECT_EQ(disp.derivedWarmAt(kSym, "sma_5", timeOf(i)), i >= 4) << "sma_5 trade #" << i;
  }
  // Pushed: the suite emits sma_5 from the second trade on (NaN below five
  // ticks); cold until four earlier trades.
  ASSERT_EQ(sma->warm.size(), hist.size() - 1);
  for (std::size_t j = 0; j < sma->warm.size(); ++j)
    EXPECT_EQ(sma->warm[j], j + 1 >= 4) << "sma_5 pushed on trade #" << j + 1;
}
