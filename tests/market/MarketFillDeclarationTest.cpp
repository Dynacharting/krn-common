// ENC-1769: the market plugin's fill declarations (chart-fill SPEC
// specs/2026-12-01-chart-fill/SPEC.md §2.4 item 1, D-p, D-u), judged by the
// engine's own fill tree walk (krn ENC-1764, `engine::analyzeFill`).
//
// The walk reads every registered event computer, so the case must see the
// market plugin's registrations and nothing else: other tests in this binary
// register computers of their own (and the bootstrap's connector may since
// have been stopped, which clears the `ob` provider). So, like
// ObCaptureModeTest, each case runs in a child process that clears the
// computer registry, registers one fresh MarketConnector, analyzes the
// requests, prints each mismatch to stderr and exits 0 only when there is none.

#include "krn/AtomicStore.hpp"
#include "krn/Dispatcher.hpp"
#include "krn/FunctionMap.hpp"
#include "krn/NodeRegistry.hpp"
#include "krn/atomic/AtomicProviderRegistry.hpp"
#include "krn/engine/EventComputerRegistry.hpp"
#include "krn/engine/Fillability.hpp"
#include "krn/engine/Registries.hpp"
#include "krn/flow/FlowComponent.hpp"
#include "krn/market/MarketConnector.hpp"
#include "krn/rt/ThreadPool.hpp"
#include "krn/runtime/ShutdownCoordinator.hpp"
#include "krn/util/Config.hpp"
#include "krn/util/Logger.hpp"

#include <boost/asio/io_context.hpp>
#include <gtest/gtest.h>
#include <rapidjson/document.h>

#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <set>
#include <string>

namespace {

using krn::engine::FillAnalysis;

constexpr std::int64_t kNsPerSec = 1'000'000'000;

// A trades-only market tree: one-minute bars of the trade price, plus the TA
// computer's sma_20 read through an AtomicAccessor (one history node each is
// the interim limit, so they are separate requests).
constexpr const char* kTradeBars = R"({"streamKey":"NVDA","field":"lastPrice",
    "pipeline":[{"type":"TumblingWindow","periodMs":60000},
                {"type":"VectorReducer","fn":"mean"}]})";
constexpr const char* kTradeTa = R"({"streamKey":"NVDA","field":"lastPrice",
    "node":{"type":"AtomicAccessor","field":"sma_20"}})";
// A tree reading the book: the best bid through the `ob` provider.
constexpr const char* kBook = R"({"streamKey":"NVDA","field":"lastPrice",
    "node":{"type":"AtomicAccessor","field":"ob.best.bid.price"}})";
// The same book read nested inside a Pack beside a trade value.
constexpr const char* kBookNested = R"({"streamKey":"NVDA","field":"lastPrice",
    "node":{"type":"Pack","fields":{
      "px":{"type":"Expr","expr":{"ref":"value"}},
      "bid":{"type":"AtomicAccessor","field":"ob.spread"}}}})";
// ENC-1894's acceptance: one-minute bars sampling the book under BucketTime,
// which reads its pull child as of each bar's last event time.
constexpr const char* kBookBars = R"({"streamKey":"NVDA","field":"lastPrice",
    "node":{"type":"BucketTime","ms":60000,
            "child":{"type":"AtomicAccessor","streamKey":"NVDA",
                     "field":"ob.level.bid.3.size.agg"}}})";

int bad = 0;

void fail(const std::string& what) {
  ++bad;
  std::fprintf(stderr, "FAIL %s\n", what.c_str());
}

std::string describe(const FillAnalysis& a) {
  std::string s;
  for (const auto& r : a.refusals)
    s += "\n  [" + r.culprit + "] at '" + r.path + "': " + r.reason;
  return s.empty() ? std::string(" (no refusals)") : s;
}

FillAnalysis analyze(const char* json, const krn::util::Config& cfg) {
  rapidjson::Document d;
  d.Parse(json);
  if (d.HasParseError()) {
    std::fprintf(stderr, "bad test JSON: %s\n", json);
    std::_Exit(4);
  }
  return krn::engine::analyzeFill(d, cfg);
}

bool refusedBy(const FillAnalysis& a, const std::string& culprit,
               const std::string& reasonPart) {
  for (const auto& r : a.refusals)
    if (r.culprit == culprit && r.reason.find(reasonPart) != std::string::npos)
      return true;
  return false;
}

// Registers one fresh MarketConnector against a computer registry holding
// nothing else, under `cfg`.
[[noreturn]] void runCase(int taHistoryMax, int bookWarmupHours) {
  krn::util::Config cfg;
  cfg.taHistoryMax = taHistoryMax;
  krn::AtomicStore store;
  krn::rt::ThreadPool pool(1);
  krn::Dispatcher dispatcher(&pool, &store);
  boost::asio::io_context ioc;
  krn::rt::ShutdownCoordinator shutdown;
  krn::engine::EngineRegistries regs{
    &cfg, &pool, &store, &dispatcher, &shutdown, &ioc,
    &krn::engine::EventTypeRegistry::singleton(),
    &krn::engine::EventComputerRegistry::singleton(),
    &krn::engine::NodeTypeRegistry::singleton(),
    &krn::engine::IngressRegistry::singleton(),
    &krn::engine::ConfigNamespaceRegistry::singleton(),
    &krn::AtomicProviderRegistry::singleton(),
    &krn::FunctionMap::instance(),
    &krn::util::logger(),
    &krn::engine::ProtocolIngressRegistry::singleton(),
  };
  krn::engine::EventComputerRegistry::clear();
  krn::registerBuiltinNodeTypes();   // and the engine's own fill declarations
  krn::market::MarketConfig marketCfg;
  marketCfg.bookWarmupHours = bookWarmupHours;
  krn::market::MarketConnector connector(marketCfg);
  connector.registerWith(regs);

  // The plugin registers exactly one computer, and it is the declared one.
  const auto comps = krn::engine::EventComputerRegistry::fillDeclarations();
  if (comps.size() != 1 || comps[0].eventType != "tick" ||
      comps[0].name != "market.tick" || !comps[0].fill)
    fail("expected exactly one declared computer 'market.tick' for 'tick', got " +
         std::to_string(comps.size()));

  // Trades-only trees are fillable. The planned warm-up holds the window's
  // period and, per output field (ENC-1905), only the warm-up of the TA
  // computer's outputs the tree reads: none for the raw price (a
  // pass-through), 19 earlier trades for sma_20.
  const auto bars = analyze(kTradeBars, cfg);
  if (!bars.fillable()) fail("trade bars should be fillable:" + describe(bars));
  if (bars.warmup.spanNs != 60 * kNsPerSec)
    fail("trade bars span: want 60s, got " + std::to_string(bars.warmup.spanNs));
  if (bars.warmup.count != 0)
    fail("trade bars count: want 0, got " + std::to_string(bars.warmup.count));

  const auto ta = analyze(kTradeTa, cfg);
  if (!ta.fillable()) fail("trade TA read should be fillable:" + describe(ta));
  if (ta.warmup.count != 19)
    fail("trade TA count: want 19, got " + std::to_string(ta.warmup.count));

  // An output over the whole window (an EMA, seeded from the oldest tick
  // held) waits taHistoryMax - 1 earlier trades: it follows the engine config.
  const auto ema = analyze(R"({"streamKey":"NVDA","field":"lastPrice",
      "node":{"type":"AtomicAccessor","field":"ema_26"}})", cfg);
  if (!ema.fillable()) fail("trade EMA read should be fillable:" + describe(ema));
  if (ema.warmup.count != static_cast<std::uint64_t>(taHistoryMax - 1))
    fail("trade EMA count: want " + std::to_string(taHistoryMax - 1) + ", got " +
         std::to_string(ema.warmup.count));

  // ENC-1894: a tree reading `ob.*` is fillable now that the provider has an
  // as-of lookup (krn ENC-1892 refuses a replayable provider without one).
  // Its warm-up carries the book's declared span (back to a plain Clear) and
  // its L1 union names mbo.
  const std::int64_t bookSpanNs = std::int64_t(bookWarmupHours) * 3600 * kNsPerSec;
  for (const char* rq : {kBookBars, kBook, kBookNested}) {
    const auto book = analyze(rq, cfg);
    if (!book.fillable()) fail(std::string("book tree should be fillable: ") + rq + describe(book));
    if (book.warmup.spanNs < bookSpanNs)
      fail(std::string("book tree warm-up should hold the book's span: ") + rq + ", got " +
           std::to_string(book.warmup.spanNs) + " ns");
    if (book.l1Sources.count("mbo") != 1)
      fail(std::string("book tree's L1 union should name mbo: ") + rq);
  }
  if (const auto v = krn::AtomicProviderRegistry::fillView("ob"); !v.hasAsOf || !v.registered)
    fail("ob provider should be registered with an as-of lookup");

  // L1 sources (ENC-1865, D-i): the tick computer reads trades, so a trades
  // tree's union is exactly {trades}; the ob provider names mbo (ENC-1757).
  const std::set<std::string> trades{"trades"};
  if (bars.l1Sources != trades) fail("trade bars union should be {trades}");
  if (ta.l1Sources != trades) fail("trade TA union should be {trades}");
  if (comps.size() == 1 && comps[0].fill &&
      comps[0].fill(cfg).l1Sources != std::vector<std::string>{"trades"})
    fail("tick computer should declare L1 source 'trades' only");
  if (auto ob = krn::AtomicProviderRegistry::fillDeclaration("ob"); !ob)
    fail("ob provider should be declared");
  else if (ob(cfg).l1Sources != std::vector<std::string>{"mbo"} || !ob(cfg).replayable)
    fail("ob provider should declare replayable, L1 source 'mbo' only");
  // ENC-1757: the book's warm-up, back to a plain Clear, as a span of event
  // time (MarketConfig book.warmupHours, 240 h by default).
  else if (ob(cfg).depth.spanNs != bookSpanNs || ob(cfg).depth.count != 0)
    fail("ob provider should declare a " + std::to_string(bookWarmupHours) + " h warm-up span, got " +
         std::to_string(ob(cfg).depth.spanNs) + " ns");

  // Every flow.* key, pushed (the request's own field) or stored (read through
  // an AtomicAccessor), is unfillable and names the `flow` prefix and ENC-1757.
  krn::flow::FlowComponent vocab(krn::flow::FlowComponent::Env{});
  const auto keys = vocab.vocabulary();
  if (keys.empty()) fail("flow vocabulary is empty");
  for (const auto& k : keys) {
    const std::string pushed = R"({"streamKey":"NVDA","field":")" + k.name +
        R"(","pipeline":[{"type":"TumblingWindow","periodMs":60000},)"
        R"({"type":"VectorReducer","fn":"sum"}]})";
    const std::string stored = R"({"streamKey":"NVDA","field":"lastPrice",)"
        R"("node":{"type":"AtomicAccessor","field":")" + k.name + R"("}})";
    for (const auto& rq : {pushed, stored}) {
      const auto a = analyze(rq.c_str(), cfg);
      if (a.fillable() || !refusedBy(a, "key prefix 'flow'", "ENC-1757"))
        fail("a flow.* read should be refused naming the flow prefix: " + rq +
             describe(a));
    }
  }

  // bid, ask and spread come from the book on the ITCH path (ENC-1817): each
  // is refused, naming its own prefix, as a raw tick field or a stored value.
  for (const std::string k : {"bid", "ask", "spread"}) {
    const std::string raw = R"({"streamKey":"NVDA","field":")" + k + R"("})";
    const std::string stored = R"({"streamKey":"NVDA","field":"lastPrice",)"
        R"("node":{"type":"AtomicAccessor","field":")" + k + R"("}})";
    for (const auto& rq : {raw, stored}) {
      const auto a = analyze(rq.c_str(), cfg);
      if (a.fillable() || !refusedBy(a, "key prefix '" + k + "'", "ENC-1757"))
        fail("a " + k + " read should be refused naming its prefix: " + rq +
             describe(a));
    }
  }

  pool.shutdown();
  std::fflush(stderr);
  std::_Exit(bad == 0 ? 0 : 1);
}

} // namespace

TEST(MarketFillDeclarationDeathTest, TradesAndBookFillableDefaultDepth) {
  GTEST_FLAG_SET(death_test_style, "threadsafe");
  EXPECT_EXIT(runCase(krn::util::Config{}.taHistoryMax, krn::market::MarketConfig{}.bookWarmupHours),
              ::testing::ExitedWithCode(0), "");
}

// The computer's depth follows the engine config it is evaluated under.
TEST(MarketFillDeclarationDeathTest, TickDepthFollowsTaHistoryMax) {
  GTEST_FLAG_SET(death_test_style, "threadsafe");
  EXPECT_EXIT(runCase(250, 48), ::testing::ExitedWithCode(0), "");
}
