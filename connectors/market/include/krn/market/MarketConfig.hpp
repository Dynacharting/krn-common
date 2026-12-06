#pragma once

#include <string>
#include <vector>

#include "krn/util/Config.hpp"

namespace krn::market {

// The market connector's own config keys (ENC-1576). krn's util::Config
// parsed these until ENC-1574 removed them from the engine; the fields,
// defaults and parse rules below are krn's at ca544ec, unchanged. They are
// read from the same file the engine loads (argv[2]); the engine parks them
// and never reads them.
struct MarketConfig {
  // TA params
  int    taMACD_fast  = 12;   // fast EMA period
  int    taMACD_slow  = 26;   // slow EMA period
  int    taBBands_n   = 20;   // lookback
  double taBBands_stdK = 2.0; // width in standard deviations

  std::vector<int> taSMA = {5, 20};
  std::vector<int> taEMA = {12, 26};
  int taRSI = 14;
  int taATR = 14;
  int taMomentum = 10;
  int taMACD_signal = 9;
  int taVolAvg = 20;

  // The TCP FeedServer port (market.feedserver).
  int feedPort = 9001;

  // External WebSocket feed URL (empty = disabled).
  std::string feedUrl;
  // Symbols to subscribe to on the feed (empty or ["*"] = all).
  std::vector<std::string> feedSymbols = {"*"};

  // Per-feed configuration (feed.N.url / adapter / symbols).
  struct FeedConfig {
    std::string url;
    std::string adapter = "itch";
    std::vector<std::string> symbols = {"*"};
  };
  std::vector<FeedConfig> feeds;

  // Allow negative prices in the order book (ENC-1593; krn's util::Config
  // field and parse at c01005b, unchanged).
  bool allowNegativePrices = false;

  // itch.sessionTz (ENC-1644 review F4): the zone whose midnight the ITCH
  // `timestamp` counts from, handed to every market.wsclient ItchAdapter.
  // "UTC" (default) for feed-simulator; "America/New_York" for real NASDAQ.
  // Any IANA name the C++20 tzdb resolves is accepted. An unresolvable value
  // is logged (config.invalid_value), left out of consumedKeys (so the engine
  // also reports it unclaimed) and the previous value is kept.
  std::string itchSessionTz = "UTC";

  // book.warmupHours (ENC-1757, chart-fill SPEC D-u, D-p): how far back, in
  // event time, a replay of the order book must start so that it passes a
  // plain Clear in `book_events` (the book is exact only from one). Declared
  // as the `ob` provider's warm-up span. Default 240 (10 days): the NVDA
  // XNAS.ITCH files open every Monday with a plain Clear (measured 2026-10-19,
  // 10-26, 11-02, 11-09), 7 days 1 hour apart across the 11-01 DST change. A
  // Monday holiday moves that Clear to Tuesday, 8 days 1 hour after the last,
  // so 10 days leaves a day of headroom. A replay that finds no Clear reads as
  // no data, never a partial book, so a short value costs data, not
  // correctness; a longer one costs replay time.
  static constexpr int kMaxBookWarmupHours = 87'600;   // 10 years
  int bookWarmupHours = 240;

  // book.asOfHistoryMinutes (ENC-1894, chart-fill SPEC M6, M3): how far back,
  // in event time behind a symbol's newest book change, the `ob` provider
  // keeps book history for its as-of lookup. A bar re-read as of a time older
  // than that reads empty, never a newer book, so this must be at least the
  // `latenessMs` of every BucketTime or window that reads `ob.*` (default:
  // one bucket period). A bar read on time needs none of it: the history up
  // to the newest change is always kept. Cost: one journal entry per book
  // change in the span. Default 60; 1..kMaxBookAsOfHistoryMinutes.
  static constexpr int kMaxBookAsOfHistoryMinutes = 44'640;   // 31 days
  int bookAsOfHistoryMinutes = 60;

  // Every key loadFromFile() used, in file order (ENC-1596). krn_server passes
  // each to util::Config::markConsumed(), so the engine does not log it as
  // config.unclaimed_key (krn ENC-1595). A key it ignores is not listed.
  std::vector<std::string> consumedKeys;

  // Reads the market keys from a key=value file; every other key is ignored.
  // Returns false if the file cannot be opened.
  bool loadFromFile(const std::string& path);

  // When cfg.ingress is empty, appends the entries the legacy keys describe:
  // market.feedserver on feedPort, then a market.wsclient for feedUrl and for
  // each feed.N with a url. Returns false (and changes nothing) when cfg
  // already has ingress entries.
  bool synthesizeIngressFromLegacy(util::Config& cfg) const;

  // ENC-1940: what applyFeedEnv() did with KRN_FEED_URL.
  enum class FeedEnvOutcome {
    Unset,                   // no (or an empty) URL: nothing to do
    Applied,                 // appended a market.wsclient ingress for it
    AlreadyPresent,          // a market.wsclient with that URL is configured
    IgnoredExplicitIngress,  // the config declares ingress.N.*; warned
    IgnoredConfigFeed,       // feedUrl / feed.N.url names a feed; warned
    IgnoredBadUrl,           // not ws:// or wss://; logged as an error
  };

  // The feed source from the environment (KRN_FEED_URL, KRN_FEED_SYMBOLS;
  // krn_server passes std::getenv of each). Call it right after
  // synthesizeIngressFromLegacy(), with that call's result. The config file
  // wins: the URL becomes a market.wsclient ingress (adapter itch, symbols
  // from `symbols`, comma-separated, else "*") only when the ingress was
  // synthesized and names no feed. Otherwise a URL the config does not
  // already dial is reported as config.env_ignored, never dropped silently.
  FeedEnvOutcome applyFeedEnv(util::Config& cfg, bool ingressSynthesized,
                              const char* url, const char* symbols) const;

  // True when some ingress entry pulls data from somewhere (any kind other
  // than market.feedserver, which only listens for a pusher).
  static bool hasFeedSource(const util::Config& cfg);
};

} // namespace krn::market
