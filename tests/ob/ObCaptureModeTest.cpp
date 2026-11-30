// ENC-1741: what the market connector's ob.* capture puts in a snapshot —
// the order count of each level, and the per-order (default, `.per`) versus
// aggregated (`.agg`) ladder.
//
// The capture lives inside MarketConnector::registerWith and is reachable only
// through the process-wide "ob" provider. registerWith() also writes the other
// process-wide registries (it appends a second "tick" computer, see
// test_bootstrap.cpp), so the case runs in a child process: it registers its
// own connector, feeds that connector's book, resolves every key through
// AtomicProviderRegistry, prints each mismatch to stderr and exits 0 only when
// there is none. A failure shows the child's stderr.

#include "krn/AtomicStore.hpp"
#include "krn/Dispatcher.hpp"
#include "krn/FunctionMap.hpp"
#include "krn/atomic/AtomicProviderRegistry.hpp"
#include "krn/book/OrderBookManager.hpp"
#include "krn/engine/Registries.hpp"
#include "krn/market/MarketConnector.hpp"
#include "krn/rt/ThreadPool.hpp"
#include "krn/runtime/ShutdownCoordinator.hpp"
#include "krn/util/Config.hpp"
#include "krn/util/Logger.hpp"

#include <boost/asio/io_context.hpp>
#include <gtest/gtest.h>

#include <cmath>
#include <cstdio>
#include <cstdlib>
#include <limits>
#include <string>
#include <utility>
#include <vector>

namespace {

constexpr const char* kSym = "OBMODE";
const double kNaN = std::numeric_limits<double>::quiet_NaN();

[[noreturn]] void captureCase() {
  krn::util::Config cfg;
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
  krn::market::MarketConnector connector;
  connector.registerWith(regs);
  krn::OrderBookManager* books = connector.orderBooks();
  if (!books) { std::fputs("no order book manager\n", stderr); std::_Exit(2); }
  books->setTickSize(kSym, 1.0);

  // Per-order (L3) ladder: bid 100 holds three orders (60), bid 99 two (10);
  // ask 101 one order (7).
  bool ok = true;
  ok &= books->onAdd(kSym, 1, krn::Side::Bid, 100.0, 10, 1);
  ok &= books->onAdd(kSym, 2, krn::Side::Bid, 100.0, 20, 2);
  ok &= books->onAdd(kSym, 3, krn::Side::Bid, 100.0, 30, 3);
  ok &= books->onAdd(kSym, 4, krn::Side::Bid,  99.0,  5, 4);
  ok &= books->onAdd(kSym, 5, krn::Side::Bid,  99.0,  5, 5);
  ok &= books->onAdd(kSym, 6, krn::Side::Ask, 101.0,  7, 6);
  // Aggregated (L2) ladder, bid side only, disagreeing with the L3 ladder:
  // 100 is 500 in 7 orders, 98 is 200 in 4, 97 is 50 with no order count.
  ok &= books->onLevelSummary(kSym, krn::Side::Bid, 100.0, 500, 7u);
  ok &= books->onLevelSummary(kSym, krn::Side::Bid,  98.0, 200, 4u);
  ok &= books->onLevelSummary(kSym, krn::Side::Bid,  97.0,  50);
  if (!ok) { std::fputs("book setup rejected a mutation\n", stderr); std::_Exit(3); }

  const std::vector<std::pair<const char*, double>> want = {
    // Default view = per-order ladder, now with real order counts.
    {"ob.level.bid.1.size",                 60.0},
    {"ob.level.bid.1.orders",                3.0},
    {"ob.level.bid.2.orders",                2.0},
    {"ob.level.ask.1.orders",                1.0},
    {"ob.level.bid.1.size.per",             60.0},
    {"ob.level.bid.1.orders.per",            3.0},
    {"ob.range.bid.levels.1-2.sum.orders",   5.0},
    {"ob.range.bid.levels.1-2.max.orders",   3.0},
    {"ob.cum.bid.levels.2.orders",           5.0},
    {"ob.at.bid.99.orders",                  2.0},
    // .agg = the aggregated ladder where the venue sent one.
    {"ob.level.bid.1.size.agg",            500.0},
    {"ob.level.bid.1.orders.agg",            7.0},
    {"ob.level.bid.2.price.agg",            98.0},
    {"ob.level.bid.2.orders.agg",            4.0},
    {"ob.level.bid.3.orders.agg",           kNaN},  // venue gave no count
    {"ob.range.bid.levels.1-3.count.agg",    3.0},
    {"ob.range.bid.levels.1-2.sum.size.agg", 700.0},
    // The ask side has no aggregated ladder: .agg aggregates the L3 orders.
    {"ob.level.ask.1.size.agg",              7.0},
    {"ob.level.ask.1.orders.agg",            1.0},
  };

  int bad = 0;
  for (const auto& [key, expected] : want) {
    auto got = krn::AtomicProviderRegistry::tryResolve(kSym, key);
    const bool match = got.has_value() &&
        (std::isnan(expected) ? std::isnan(*got) : *got == expected);
    if (!match) {
      ++bad;
      std::fprintf(stderr, "MISMATCH %s: want %g got %s\n", key, expected,
                   got ? std::to_string(*got).c_str() : "(unresolved)");
    }
  }
  pool.shutdown();
  std::fflush(stderr);
  std::_Exit(bad == 0 ? 0 : 1);
}

} // namespace

TEST(ObCaptureModeDeathTest, OrdersAndAggregatedViewReachTheKeys) {
  GTEST_FLAG_SET(death_test_style, "threadsafe");
  EXPECT_EXIT(captureCase(), ::testing::ExitedWithCode(0), "");
}
