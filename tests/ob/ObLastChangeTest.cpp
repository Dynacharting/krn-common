// ENC-1767 (chart fill SPEC D-f): ob.meta.last_change_ms is the exchange
// event time of the last change applied to the book, never the wall clock.
//
// Like ObCaptureModeTest, the capture is reachable only through the
// process-wide "ob" provider that MarketConnector::registerWith installs, so
// the case runs in a child process: it registers its own connector, feeds
// that connector's book through the real IngressApplier, resolves the key
// through AtomicProviderRegistry, prints each mismatch to stderr and exits 0
// only when there is none.

#include "krn/AtomicStore.hpp"
#include "krn/Dispatcher.hpp"
#include "krn/FunctionMap.hpp"
#include "krn/atomic/AtomicProviderRegistry.hpp"
#include "krn/book/OrderBookManager.hpp"
#include "krn/engine/Registries.hpp"
#include "krn/feed/FeedEvent.hpp"
#include "krn/feed/IngressApplier.hpp"
#include "krn/market/MarketConnector.hpp"
#include "krn/rt/ThreadPool.hpp"
#include "krn/runtime/ShutdownCoordinator.hpp"
#include "krn/util/Config.hpp"
#include "krn/util/Logger.hpp"

#include <boost/asio/io_context.hpp>
#include <gtest/gtest.h>

#include <cstdio>
#include <cstdlib>
#include <optional>
#include <string>
#include <vector>

namespace {

constexpr const char* kSym = "OBLAST";
constexpr const char* kKey = "ob.meta.last_change_ms";

// Far in the past: a wall-clock stamp could never produce these.
constexpr uint64_t kMs = 1'000'000ULL;
constexpr uint64_t kT1 = 1'000'000'123ULL * kMs;   // 2001-09-09, in ns
constexpr uint64_t kT2 = kT1 + 5'000 * kMs;

int bad = 0;

void expectKey(const char* what, double want) {
  auto got = krn::AtomicProviderRegistry::tryResolve(kSym, kKey);
  if (!got || *got != want) {
    ++bad;
    std::fprintf(stderr, "MISMATCH %s: want %.0f got %s\n", what, want,
                 got ? std::to_string(*got).c_str() : "(unresolved)");
  }
}

[[noreturn]] void lastChangeCase() {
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
  books->setTickSize(kSym, 0.01);
  krn::feed::IngressApplier applier(nullptr, books);

  using krn::feed::FeedEvent;
  auto apply = [&](FeedEvent e) { std::vector<FeedEvent> f{std::move(e)}; applier.apply(f); };
  auto addAt = [](uint64_t id, double px, uint64_t ts) -> FeedEvent {
    return krn::feed::ObAddEvent{kSym, id, krn::Side::Bid, px, 10, 0, std::nullopt, ts,
                                 std::nullopt};
  };

  expectKey("before any change", 0.0);

  apply(addAt(1, 10.00, kT1));
  expectKey("after a timed add", static_cast<double>(kT1 / kMs));

  // An untimed change is a data gap: the last known event time stays.
  apply(addAt(2, 9.99, 0));
  expectKey("after an untimed add", static_cast<double>(kT1 / kMs));

  // A rejected mutation (an unknown order) changed nothing: no stamp.
  apply(krn::feed::ObDeleteEvent{kSym, 999, std::nullopt, krn::feed::MutationCause::Cancel,
                                 kT2});
  expectKey("after a rejected delete", static_cast<double>(kT1 / kMs));

  apply(krn::feed::ObDeleteEvent{kSym, 1, std::nullopt, krn::feed::MutationCause::Cancel, kT2});
  expectKey("after a timed delete", static_cast<double>(kT2 / kMs));

  // A book-consuming trade stamps its own timestampNs.
  const uint64_t kT3 = kT2 + 7 * kMs;
  apply(krn::feed::ObTradeEvent{kSym, 9.99, 4, krn::Aggressor::Sell, kT3,
                                /*bookNeutral=*/false, std::nullopt, std::nullopt,
                                std::nullopt});
  expectKey("after a book-consuming trade", static_cast<double>(kT3 / kMs));

  // An update (order 2 shrinks) stamps its tsNs.
  const uint64_t kT4 = kT3 + 11 * kMs;
  apply(krn::feed::ObUpdateEvent{kSym, 2, std::nullopt, uint64_t{3}, std::nullopt,
                                 krn::feed::MutationCause::Cancel, kT4});
  expectKey("after a timed update", static_cast<double>(kT4 / kMs));

  // A print-only (bookNeutral) trade changes no book: no stamp.
  apply(krn::feed::ObTradeEvent{kSym, 9.99, 1, krn::Aggressor::Sell, kT4 + 13 * kMs,
                                /*bookNeutral=*/true, std::nullopt, std::nullopt,
                                std::nullopt});
  expectKey("after a bookNeutral print", static_cast<double>(kT4 / kMs));

  // A reset makes the book stale; a timed add is then gated and changes
  // nothing: no stamp. (A reset itself does not clear the time.)
  apply(krn::feed::ObResetEvent{kSym, 2});
  expectKey("after a reset", static_cast<double>(kT4 / kMs));
  apply(addAt(3, 9.98, kT4 + 17 * kMs));
  expectKey("after a stale-gated add", static_cast<double>(kT4 / kMs));

  pool.shutdown();
  std::fflush(stderr);
  std::_Exit(bad == 0 ? 0 : 1);
}

} // namespace

TEST(ObLastChangeDeathTest, LastChangeMsIsTheLastChangesEventTime) {
  GTEST_FLAG_SET(death_test_style, "threadsafe");
  EXPECT_EXIT(lastChangeCase(), ::testing::ExitedWithCode(0), "");
}
