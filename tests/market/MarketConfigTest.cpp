// The market keys' parse and the legacy ingress synthesis (ENC-1576). These
// are krn's ConfigTest cases that ENC-1574 retired when the keys left the
// engine, re-homed against krn::market::MarketConfig with the same names and
// the same expected values.
#include <gtest/gtest.h>

#include "krn/market/MarketConfig.hpp"
#include "krn/util/Config.hpp"

#include "krn/AtomicStore.hpp"
#include "krn/Dispatcher.hpp"
#include "krn/FunctionMap.hpp"
#include "krn/atomic/AtomicProviderRegistry.hpp"
#include "krn/book/OrderBookManager.hpp"
#include "krn/engine/Registries.hpp"
#include "krn/market/MarketConnector.hpp"
#include "krn/rt/ThreadPool.hpp"
#include "krn/runtime/ShutdownCoordinator.hpp"
#include "krn/util/Logger.hpp"

#include <boost/asio/io_context.hpp>

#include <cstdio>
#include <cstdlib>
#include <fstream>
#include <string>
#include <vector>

using krn::market::MarketConfig;
using krn::util::Config;

TEST(ConfigTest, DefaultValues) {
    MarketConfig cfg;
    EXPECT_EQ(cfg.taMACD_fast, 12);
    EXPECT_EQ(cfg.taMACD_slow, 26);
    EXPECT_EQ(cfg.taBBands_n, 20);
    EXPECT_DOUBLE_EQ(cfg.taBBands_stdK, 2.0);
}

TEST(ConfigTest, SwapsSlowFastIfInverted) {
    const char* path = "test_config_swap.ini";
    {
        std::ofstream f(path);
        f << "taMACD_fast=30\n"
          << "taMACD_slow=10\n";
    }
    MarketConfig cfg;
    cfg.loadFromFile(path);
    EXPECT_LE(cfg.taMACD_fast, cfg.taMACD_slow);
    EXPECT_EQ(cfg.taMACD_fast, 10);
    EXPECT_EQ(cfg.taMACD_slow, 30);
    std::remove(path);
}

TEST(ConfigTest, NewTAFieldsParsing) {
    const char* path = "test_config_ta.ini";
    {
        std::ofstream f(path);
        f << "taSMA=3,7,15\n"
          << "taEMA=5,10\n"
          << "taRSI=7\n"
          << "taATR=10\n"
          << "taMomentum=5\n"
          << "taMACD_signal=7\n"
          << "taVolAvg=10\n";
    }
    MarketConfig cfg;
    EXPECT_TRUE(cfg.loadFromFile(path));
    EXPECT_EQ(cfg.taSMA, (std::vector<int>{3, 7, 15}));
    EXPECT_EQ(cfg.taEMA, (std::vector<int>{5, 10}));
    EXPECT_EQ(cfg.taRSI, 7);
    EXPECT_EQ(cfg.taATR, 10);
    EXPECT_EQ(cfg.taMomentum, 5);
    EXPECT_EQ(cfg.taMACD_signal, 7);
    EXPECT_EQ(cfg.taVolAvg, 10);
    std::remove(path);
}

TEST(ConfigTest, DefaultNewTAFields) {
    MarketConfig cfg;
    EXPECT_EQ(cfg.taSMA, (std::vector<int>{5, 20}));
    EXPECT_EQ(cfg.taEMA, (std::vector<int>{12, 26}));
    EXPECT_EQ(cfg.taRSI, 14);
    EXPECT_EQ(cfg.taATR, 14);
    EXPECT_EQ(cfg.taMomentum, 10);
    EXPECT_EQ(cfg.taMACD_signal, 9);
    EXPECT_EQ(cfg.taVolAvg, 20);
}

// ENC-1331 — `krn_server <ws> <conf> <feed>` must BIND <feed>. The connector
// binds `ingress[].params["port"]`, so these assert the resolved params.

TEST(ConfigTest, LoadFromFileDoesNotSynthesizeIngress) {
    const char* path = "test_config_enc1331_nosynth.ini";
    {
        std::ofstream f(path);
        f << "wsPort=8180\n"
          << "feedPort=9101\n";
    }
    Config cfg;
    MarketConfig market;
    EXPECT_TRUE(cfg.loadFromFile(path));
    EXPECT_TRUE(market.loadFromFile(path));
    EXPECT_EQ(market.feedPort, 9101);
    EXPECT_TRUE(cfg.ingress.empty())
        << "loading must not synthesize ingress — it would freeze the "
           "file's feedPort into the params that bind the socket";
    std::remove(path);
}

TEST(ConfigTest, FeedPortOverrideAfterLoadReachesIngressParams) {
    const char* path = "test_config_enc1331_override.ini";
    {
        std::ofstream f(path);
        f << "wsPort=8180\n"
          << "feedPort=9101\n";
    }
    Config cfg;
    MarketConfig market;
    ASSERT_TRUE(cfg.loadFromFile(path));
    ASSERT_TRUE(market.loadFromFile(path));
    std::remove(path);

    // What src/main.cpp does with argv[3], in the order it does it.
    market.feedPort = 19191;
    EXPECT_TRUE(market.synthesizeIngressFromLegacy(cfg));

    ASSERT_FALSE(cfg.ingress.empty());
    EXPECT_EQ(cfg.ingress[0].kind, "market.feedserver");
    ASSERT_EQ(cfg.ingress[0].params.count("port"), 1u);
    EXPECT_EQ(cfg.ingress[0].params.at("port"), "19191")
        << "the ingress entry that binds the feed socket must carry the "
           "overridden port, not the config file's";
}

TEST(ConfigTest, SynthesizeIsANoOpAndReportsItWhenIngressIsExplicit) {
    const char* path = "test_config_enc1331_explicit.ini";
    {
        std::ofstream f(path);
        f << "feedPort=9101\n"
          << "ingress.0.kind=market.feedserver\n"
          << "ingress.0.port=9300\n";
    }
    Config cfg;
    MarketConfig market;
    ASSERT_TRUE(cfg.loadFromFile(path));
    ASSERT_TRUE(market.loadFromFile(path));
    std::remove(path);

    market.feedPort = 19191;  // as if argv[3] had been passed
    EXPECT_FALSE(market.synthesizeIngressFromLegacy(cfg));
    ASSERT_EQ(cfg.ingress.size(), 1u);
    EXPECT_EQ(cfg.ingress[0].params.at("port"), "9300");
}

TEST(ConfigTest, SynthesizeWithoutAnyFileUsesCompiledFeedPort) {
    Config cfg;           // no loadFromFile at all — the `./krn_server` path
    MarketConfig market;
    EXPECT_TRUE(market.synthesizeIngressFromLegacy(cfg));
    ASSERT_EQ(cfg.ingress.size(), 1u);
    EXPECT_EQ(cfg.ingress[0].kind, "market.feedserver");
    EXPECT_EQ(cfg.ingress[0].params.at("port"), "9001");
}

// ENC-1940: KRN_FEED_URL / KRN_FEED_SYMBOLS, as krn_server passes them.
TEST(ConfigTest, FeedEnvBecomesWsClientWhenConfigNamesNoFeed) {
    Config cfg;
    MarketConfig market;
    const bool synthesized = market.synthesizeIngressFromLegacy(cfg);
    ASSERT_TRUE(synthesized);
    EXPECT_FALSE(MarketConfig::hasFeedSource(cfg));
    EXPECT_EQ(market.applyFeedEnv(cfg, synthesized, "ws://h:1/feed", " NEXO , ,VALT "),
              MarketConfig::FeedEnvOutcome::Applied);
    ASSERT_EQ(cfg.ingress.size(), 2u);
    EXPECT_EQ(cfg.ingress[0].kind, "market.feedserver");
    EXPECT_EQ(cfg.ingress[1].kind, "market.wsclient");
    EXPECT_EQ(cfg.ingress[1].params.at("url"), "ws://h:1/feed");
    EXPECT_EQ(cfg.ingress[1].params.at("adapter"), "itch");
    EXPECT_EQ(cfg.ingress[1].params.at("symbols"), "NEXO,VALT");
    EXPECT_TRUE(MarketConfig::hasFeedSource(cfg));
}

TEST(ConfigTest, FeedEnvWithoutSymbolsSubscribesAll) {
    Config cfg;
    MarketConfig market;
    const bool synthesized = market.synthesizeIngressFromLegacy(cfg);
    EXPECT_EQ(market.applyFeedEnv(cfg, synthesized, "ws://h:1/feed", nullptr),
              MarketConfig::FeedEnvOutcome::Applied);
    ASSERT_EQ(cfg.ingress.size(), 2u);
    EXPECT_EQ(cfg.ingress[1].params.at("symbols"), "*");
}

TEST(ConfigTest, FeedEnvUnsetOrEmptyChangesNothing) {
    for (const char* url : {static_cast<const char*>(nullptr), "", "   "}) {
        Config cfg;
        MarketConfig market;
        const bool synthesized = market.synthesizeIngressFromLegacy(cfg);
        EXPECT_EQ(market.applyFeedEnv(cfg, synthesized, url, "NEXO"),
                  MarketConfig::FeedEnvOutcome::Unset);
        EXPECT_EQ(cfg.ingress.size(), 1u);
    }
}

TEST(ConfigTest, FeedEnvWithoutAWsSchemeIsRefused) {
    for (const char* url : {"localhost:8100/feed", "http://h:1/feed", "wsx://h"}) {
        Config cfg;
        MarketConfig market;
        const bool synthesized = market.synthesizeIngressFromLegacy(cfg);
        EXPECT_EQ(market.applyFeedEnv(cfg, synthesized, url, nullptr),
                  MarketConfig::FeedEnvOutcome::IgnoredBadUrl) << url;
        EXPECT_EQ(cfg.ingress.size(), 1u) << url;
    }
}

TEST(ConfigTest, FeedEnvLosesToExplicitIngress) {
    Config cfg;
    MarketConfig market;
    Config::Ingress fs;
    fs.kind = "market.feedserver";
    fs.params["port"] = "9300";
    cfg.ingress.push_back(fs);
    const bool synthesized = market.synthesizeIngressFromLegacy(cfg);
    ASSERT_FALSE(synthesized);
    EXPECT_EQ(market.applyFeedEnv(cfg, synthesized, "ws://h:1/feed", nullptr),
              MarketConfig::FeedEnvOutcome::IgnoredExplicitIngress);
    EXPECT_EQ(cfg.ingress.size(), 1u);
}

TEST(ConfigTest, FeedEnvMatchingAnExplicitWsClientIsNotReported) {
    // tools/stack.sh writes ingress.1 = market.wsclient at KRN_FEED_URL and
    // may also export the variable: that is agreement, not a conflict.
    Config cfg;
    MarketConfig market;
    Config::Ingress ws;
    ws.kind = "market.wsclient";
    ws.params["url"] = "ws://h:1/feed";
    cfg.ingress.push_back(ws);
    const bool synthesized = market.synthesizeIngressFromLegacy(cfg);
    EXPECT_EQ(market.applyFeedEnv(cfg, synthesized, "ws://h:1/feed", nullptr),
              MarketConfig::FeedEnvOutcome::AlreadyPresent);
    EXPECT_EQ(cfg.ingress.size(), 1u);
}

TEST(ConfigTest, FeedEnvLosesToLegacyFeedUrl) {
    Config cfg;
    MarketConfig market;
    market.feedUrl = "ws://conf:2/feed";
    const bool synthesized = market.synthesizeIngressFromLegacy(cfg);
    ASSERT_TRUE(synthesized);
    EXPECT_EQ(market.applyFeedEnv(cfg, synthesized, "ws://env:1/feed", nullptr),
              MarketConfig::FeedEnvOutcome::IgnoredConfigFeed);
    ASSERT_EQ(cfg.ingress.size(), 2u);
    EXPECT_EQ(cfg.ingress[1].params.at("url"), "ws://conf:2/feed");
}

// ENC-1593: allowNegativePrices, read as krn_server reads its config file
// (the engine's Config and the MarketConfig from the same file), reaches the
// book the market connector builds. registerWith() writes process-wide
// registries, so each case runs in a child process and reports through its
// exit code: 10 = the book accepted a negative price, 20 = it refused it.
namespace {

[[noreturn]] void bookVerdictForConfigLines(const std::string& lines) {
    const std::string path = "test_config_enc1593.ini";
    { std::ofstream f(path); f << "wsPort=8180\n" << lines; }
    krn::util::Config cfg;
    MarketConfig market;
    if (!cfg.loadFromFile(path) || !market.loadFromFile(path)) std::_Exit(1);
    std::remove(path.c_str());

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
    krn::market::MarketConnector connector(market);
    connector.registerWith(regs);
    krn::OrderBookManager* books = connector.orderBooks();
    if (!books) std::_Exit(2);
    books->setTickSize("BOND", 0.01);
    if (!books->onAdd("BOND", 1, krn::Side::Ask, 2.00, 100, 0)) std::_Exit(3);
    std::_Exit(books->onAdd("BOND", 2, krn::Side::Bid, -1.00, 100, 0) ? 10 : 20);
}

constexpr int kAccepted = 10;
constexpr int kRefused  = 20;

void expectBook(const std::string& lines, int verdict) {
    GTEST_FLAG_SET(death_test_style, "threadsafe");
    EXPECT_EXIT(bookVerdictForConfigLines(lines),
                ::testing::ExitedWithCode(verdict), "")
        << "config lines: " << lines;
}

} // namespace

TEST(MarketNegativePricesDeathTest, KeyAbsentRefuses) {
    expectBook("", kRefused);
}

TEST(MarketNegativePricesDeathTest, KeyTrueAccepts) {
    expectBook("allowNegativePrices=true\n", kAccepted);
    expectBook("allowNegativePrices=1\n", kAccepted);
    expectBook("allowNegativePrices = yes\n", kAccepted);
}

TEST(MarketNegativePricesDeathTest, KeyFalseRefuses) {
    expectBook("allowNegativePrices=false\n", kRefused);
    expectBook("allowNegativePrices=0\n", kRefused);
    expectBook("allowNegativePrices=TRUE\n", kRefused);
    expectBook("allowNegativePrices=on\n", kRefused);
}

TEST(MarketNegativePricesDeathTest, LastOccurrenceWins) {
    expectBook("allowNegativePrices=true\nallowNegativePrices=false\n", kRefused);
    expectBook("allowNegativePrices=false\nallowNegativePrices=true\n", kAccepted);
}

// ENC-1596: consumedKeys is exactly the keys loadFromFile() used, in file
// order. Every key MarketConfig parses is listed; a typo, an engine key, a
// feed.N field it ignores and a feed.N outside 0..63 are not.
TEST(MarketConfigTest, ConsumedKeysAreExactlyTheKeysUsed) {
    const char* path = "test_market_consumed_keys.ini";
    {
        std::ofstream f(path);
        f << "wsPort=8180\n"
          << "taMACD_fast=12\n"
          << "taMACD_slow=26\n"
          << "taBBands_n=20\n"
          << "taBBands_stdK=2.0\n"
          << "taRSI=14\n"
          << "taRSl=14\n"
          << "taATR=14\n"
          << "taMomentum=10\n"
          << "taMACD_signal=9\n"
          << "taVolAvg=20\n"
          << "feedPort=9101\n"
          << "allowNegativePrices=true\n"
          << "feed.0.url=ws://127.0.0.1:1/feed\n"
          << "feed.0.adapter=itch\n"
          << "feed.0.symbols=AAPL,MSFT\n"
          << "feed.0.bogus=x\n"
          << "feed.64.url=ws://127.0.0.1:2/feed\n"
          << "feed.x.url=ws://127.0.0.1:3/feed\n"
          << "feed.nodot=x\n"
          << "feedUrl=ws://127.0.0.1:4/feed\n"
          << "feedSymbols=AAPL\n"
          << "taSMA=5,20\n"
          << "taEMA=12,26\n"
          << "threadPoolSize=4\n";
    }
    MarketConfig market;
    ASSERT_TRUE(market.loadFromFile(path));
    EXPECT_EQ(market.consumedKeys, (std::vector<std::string>{
        "taMACD_fast", "taMACD_slow", "taBBands_n", "taBBands_stdK", "taRSI",
        "taATR", "taMomentum", "taMACD_signal", "taVolAvg", "feedPort",
        "allowNegativePrices", "feed.0.url", "feed.0.adapter", "feed.0.symbols",
        "feedUrl", "feedSymbols", "taSMA", "taEMA"}));

    // What krn_server's applyExtraArgs does with them: the engine is left
    // with only the keys nobody used.
    Config cfg;
    ASSERT_TRUE(cfg.loadFromFile(path));
    for (const auto& k : market.consumedKeys) cfg.markConsumed(k);
    std::vector<std::string> unclaimed;
    for (const auto& u : cfg.unclaimedKeys()) unclaimed.push_back(u.key);
    EXPECT_EQ(unclaimed, (std::vector<std::string>{
        "taRSl", "feed.0.bogus", "feed.64.url", "feed.x.url", "feed.nodot"}));
    std::remove(path);
}

// ENC-1644 review F4: itch.sessionTz picks the zone ITCH timestamps count
// from. UTC by default (feed-simulator); a tzdb name is accepted and consumed;
// an unresolvable one keeps the previous value and is left unconsumed, so the
// engine also reports it as config.unclaimed_key.
TEST(MarketConfigTest, ItchSessionTzDefaultsToUtc) {
    MarketConfig market;
    EXPECT_EQ(market.itchSessionTz, "UTC");
}

TEST(MarketConfigTest, ItchSessionTzParsesAndIsConsumed) {
    const char* path = "test_market_itch_session_tz.ini";
    {
        std::ofstream f(path);
        f << "itch.sessionTz=America/New_York\n";
    }
    MarketConfig market;
    ASSERT_TRUE(market.loadFromFile(path));
    EXPECT_EQ(market.itchSessionTz, "America/New_York");
    EXPECT_EQ(market.consumedKeys, (std::vector<std::string>{"itch.sessionTz"}));

    Config cfg;
    ASSERT_TRUE(cfg.loadFromFile(path));
    for (const auto& k : market.consumedKeys) cfg.markConsumed(k);
    EXPECT_TRUE(cfg.unclaimedKeys().empty());
    std::remove(path);
}

TEST(MarketConfigTest, ItchSessionTzRejectsAnUnknownZone) {
    const char* path = "test_market_itch_session_tz_bad.ini";
    {
        std::ofstream f(path);
        f << "itch.sessionTz=Mars/Olympus_Mons\n";
    }
    MarketConfig market;
    ASSERT_TRUE(market.loadFromFile(path));
    EXPECT_EQ(market.itchSessionTz, "UTC");
    EXPECT_TRUE(market.consumedKeys.empty());

    Config cfg;
    ASSERT_TRUE(cfg.loadFromFile(path));
    for (const auto& k : market.consumedKeys) cfg.markConsumed(k);
    std::vector<std::string> unclaimed;
    for (const auto& u : cfg.unclaimedKeys()) unclaimed.push_back(u.key);
    EXPECT_EQ(unclaimed, (std::vector<std::string>{"itch.sessionTz"}));
    std::remove(path);
}

// ENC-1894: book.asOfHistoryMinutes, how far back the ob provider keeps book
// history for its as-of lookup. 60 by default; refused like book.warmupHours.
TEST(MarketConfigTest, BookAsOfHistoryMinutesParsesAndRefusesBadValues) {
    EXPECT_EQ(MarketConfig{}.bookAsOfHistoryMinutes, 60);
    const std::string max = std::to_string(MarketConfig::kMaxBookAsOfHistoryMinutes);
    const std::string over = std::to_string(MarketConfig::kMaxBookAsOfHistoryMinutes + 1);
    struct Case { std::string val; int want; bool consumed; };
    for (const Case& c : {Case{"5", 5, true}, Case{max, MarketConfig::kMaxBookAsOfHistoryMinutes, true},
                          Case{"0", 60, false}, Case{"-5", 60, false}, Case{"10m", 60, false},
                          Case{"", 60, false}, Case{over, 60, false}}) {
        SCOPED_TRACE("book.asOfHistoryMinutes=" + c.val);
        const char* path = "test_market_book_asof_history.ini";
        {
            std::ofstream f(path);
            f << "book.asOfHistoryMinutes=" << c.val << "\n";
        }
        MarketConfig market;
        ASSERT_TRUE(market.loadFromFile(path));
        EXPECT_EQ(market.bookAsOfHistoryMinutes, c.want);
        EXPECT_EQ(market.consumedKeys.size(), c.consumed ? 1u : 0u);
        std::remove(path);
    }
}

// ENC-1757: book.warmupHours, the order book's declared warm-up span. 240 h by
// default; a whole number of hours in range is taken and consumed; anything
// else keeps the previous value and is left unconsumed.
TEST(MarketConfigTest, BookWarmupHoursParsesAndRefusesBadValues) {
    EXPECT_EQ(MarketConfig{}.bookWarmupHours, 240);
    const std::string max = std::to_string(MarketConfig::kMaxBookWarmupHours);
    const std::string over = std::to_string(MarketConfig::kMaxBookWarmupHours + 1);
    struct Case { std::string val; int want; bool consumed; };
    for (const Case& c : {Case{"48", 48, true}, Case{max, MarketConfig::kMaxBookWarmupHours, true},
                          Case{"0", 240, false}, Case{"-5", 240, false}, Case{"12h", 240, false},
                          Case{"", 240, false}, Case{over, 240, false}}) {
        SCOPED_TRACE("book.warmupHours=" + c.val);
        const char* path = "test_market_book_warmup.ini";
        {
            std::ofstream f(path);
            f << "book.warmupHours=" << c.val << "\n";
        }
        MarketConfig market;
        ASSERT_TRUE(market.loadFromFile(path));
        EXPECT_EQ(market.bookWarmupHours, c.want);
        EXPECT_EQ(market.consumedKeys.size(), c.consumed ? 1u : 0u);
        std::remove(path);
    }
}
