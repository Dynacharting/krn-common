// Market technical-analysis computations. Moves into
// libkrn_connector_market in Step 7.
#include "krn/market/MarketTA.hpp"
#include "krn/FunctionMap.hpp"
#include "krn/Dispatcher.hpp"
#include "krn/Event.hpp"
#include "krn/rt/ThreadPool.hpp"
#include "krn/util/Logger.hpp"

#include <algorithm>
#include <cmath>
#include <limits>
#include <numeric>
#include <optional>
#include <stdexcept>
#include <type_traits>
#include <unordered_map>

namespace krn {

// Minimum threshold for denominators to avoid division by near-zero values.
static constexpr double EPSILON = 1e-6;

namespace {

// A window, oldest first, read in place: `n` contiguous entries. The tick
// computer's kept entries are one array (ENC-1893), so its window is the
// ticks [lo, lo+n) of it with no copy and no deque indexing; `computeTAValues`
// hands the suite its vector's data.
struct SpanWindow {
  const TickEntry* p;
  std::size_t n;
  std::size_t size() const { return n; }
  const TickEntry& operator[](std::size_t i) const { return p[i]; }
};

double computeMedian(const SpanWindow& prices) {
    if (prices.size() == 0) return std::numeric_limits<double>::quiet_NaN();
    std::vector<double> vals;
    vals.reserve(prices.size());
    for (std::size_t i = 0; i < prices.size(); ++i) vals.push_back(prices[i].price);
    size_t n = vals.size();
    auto mid = vals.begin() + static_cast<std::ptrdiff_t>(n / 2);
    std::nth_element(vals.begin(), mid, vals.end());
    if (n % 2 == 1) return *mid;
    // For even n, nth_element guarantees elements before mid are <= *mid
    // but we need the max of the left partition for the median average.
    double upper = *mid;
    double lower = *std::max_element(vals.begin(), mid);
    return (lower + upper) * 0.5;
}

// EMA over a raw double series
double emaOverSeries(const std::vector<double>& series, size_t period) {
    if (series.size() < period || period == 0) return std::numeric_limits<double>::quiet_NaN();
    double k = 2.0 / (period + 1);
    double val = series[series.size() - period];
    for (size_t i = series.size() - period + 1; i < series.size(); ++i)
        val = k * series[i] + (1 - k) * val;
    return val;
}

using S = market::TASlots;

// The TA suite over `hist` (oldest first). `want` selects the outputs to
// compute (ENC-1896); null computes every one. SELECTION NEVER CHANGES A
// VALUE: each output's arithmetic, operand order and emission condition is
// the full suite's, an unwanted output is only not computed and not emitted,
// and the emitted ones keep the full suite's order. With `slotsOut`, each
// emitted output's TASlots slot is appended to it, in the same order
// (ENC-1893).
std::vector<std::pair<std::string, ArgType>> computeSuite(
    const SpanWindow& hist,
    const market::MarketConfig& cfg,
    const std::vector<char>* want,
    std::vector<std::size_t>* slotsOut = nullptr
) {
    const size_t n = hist.size();
    if (n == 0) return {};

    // Validate all TA period config values — a negative value cast to size_t
    // wraps to a huge number, causing out-of-bounds reads.  A zero period
    // causes divide-by-zero in SMA/EMA.  Skip the entire computation for
    // obviously broken configs rather than producing garbage.
    if (cfg.taBBands_n <= 0 || cfg.taRSI <= 0 ||
        cfg.taMACD_fast <= 0 || cfg.taMACD_slow <= 0 || cfg.taMACD_signal <= 0 ||
        cfg.taMomentum <= 0 || cfg.taATR <= 0 || cfg.taVolAvg <= 0) {
      krn::util::logger().log(krn::util::LogLevel::Warn,
        "computeAllAtomicValues: skipping — invalid TA config (zero or negative period)");
      return {};
    }

    auto on = [want](std::size_t slot) { return !want || (*want)[slot] != 0; };
    // SMA/EMA entries follow the fixed slots, in config order (TASlots).
    auto smaOn = [&](std::size_t j) { return on(S::kFixed + j); };
    auto emaOn = [&](std::size_t j) { return on(S::kFixed + cfg.taSMA.size() + j); };

    // Accumulate all results locally, then write via a single setBatch call.
    std::vector<std::pair<std::string, ArgType>> results;
    results.reserve(24); // typical max fields
    auto put = [&](std::size_t slot, std::string key, double v) {
      results.emplace_back(std::move(key), v);
      if (slotsOut) slotsOut->push_back(slot);
    };

    // Basic prices
    double open = hist[0].price;
    double last = hist[n - 1].price;
    double high = open;
    double low  = open;
    double sum = 0.0;
    const bool needBB = on(S::BollingerUpper) || on(S::BollingerLower) || on(S::VolatilityRank);
    if (on(S::HighPrice) || on(S::LowPrice) || on(S::Mean) || on(S::VolatilityRank)) {
      for (size_t i = 0; i < n; ++i) {
          double p = hist[i].price;
          high = std::max(high, p);
          low  = std::min(low,  p);
          sum += p;
      }
    }
    double mean = sum / static_cast<double>(n);

    if (on(S::LastPrice))  put(S::LastPrice, "lastPrice", last);
    if (on(S::OpenPrice))  put(S::OpenPrice, "openPrice", open);
    if (on(S::HighPrice))  put(S::HighPrice, "highPrice", high);
    if (on(S::LowPrice))   put(S::LowPrice, "lowPrice", low);
    if (on(S::Mean))       put(S::Mean, "mean", mean);
    if (on(S::Median))     put(S::Median, "median", computeMedian(hist));

    if (n == 1) return results;

    if (on(S::PrevClose)) put(S::PrevClose, "prevClose", hist[n-2].price);

    // VWAP
    if (on(S::Vwap)) {
      double cumPV = 0.0, cumVol = 0.0;
      for (size_t i = 0; i < n; ++i) { cumPV += hist[i].price * hist[i].volume; cumVol += hist[i].volume; }
      put(S::Vwap, "vwap", cumVol > 0.0 ? (cumPV / cumVol) : std::numeric_limits<double>::quiet_NaN());
    }

    // SMA helper
    auto sma = [&](size_t period) -> double {
        if (n < period) return std::numeric_limits<double>::quiet_NaN();
        double s = 0.0;
        for (size_t i = n - period; i < n; ++i) s += hist[i].price;
        return s / static_cast<double>(period);
    };

    // EMA over hist prices — full-history seeding (standard approach).
    // NOTE: This uses hist[0] as the initial seed and iterates from index 1,
    // whereas emaOverSeries() seeds with series[size-period] and iterates from
    // there. Both are valid EMA implementations; this one includes all history
    // while emaOverSeries() only uses the last `period` data points.
    //
    // L6 (ENC-804): computeAllAtomicValues is stateless — it recomputes from
    // the symbol's retained window each tick rather than carrying a running EMA
    // across ticks. The seed (hist[0], the oldest retained sample) is therefore
    // deterministic for a given window, but the result is window-dependent:
    // ema_N / macd_* are only a true carried EMA when taHistoryMax >> period.
    // A stateful incremental EMA (ema_next) would require per-symbol carried
    // state in MarketTickComputer and is intentionally avoided here to keep the
    // computation stateless and MACD seeding deterministic.
    auto ema = [&](size_t period) -> double {
        if (n < period) return std::numeric_limits<double>::quiet_NaN();
        double k = 2.0 / (period + 1);
        double val = hist[0].price;
        for (size_t i = 1; i < n; ++i)
            val = k * hist[i].price + (1 - k) * val;
        return val;
    };

    // Pre-compute SMA(BBands_n) once for Bollinger and volatility_rank
    const size_t bbandsN = static_cast<size_t>(cfg.taBBands_n);
    double smaBB = needBB ? sma(bbandsN) : 0.0;
    const bool haveBB = (n >= bbandsN);

    // SMA for each configured period (skip invalid entries)
    for (std::size_t j = 0; j < cfg.taSMA.size(); ++j) {
        const int period = cfg.taSMA[j];
        if (period <= 0 || !smaOn(j)) continue;
        double val = sma(static_cast<size_t>(period));
        put(S::kFixed + j, "sma_" + std::to_string(period), val);
    }

    // EMA for each configured period (skip invalid entries).
    // ENC-1893: the EMAs this window has (n >= period) run as independent
    // chains interleaved in one pass, each with exactly `ema`'s operations in
    // `ema`'s order, so each value is bit for bit `ema(period)`'s; one pass
    // instead of one per period, and the chains overlap. Up to kChains at
    // once; any more use `ema` itself.
    constexpr std::size_t kChains = 8;
    double chainK[kChains];
    double chainVal[kChains];
    std::size_t chainOf[kChains];   // the taEMA entry of each chain
    std::size_t chains = 0;
    for (std::size_t j = 0; j < cfg.taEMA.size() && chains < kChains; ++j) {
        const int period = cfg.taEMA[j];
        if (period <= 0 || !emaOn(j) || n < static_cast<size_t>(period)) continue;
        chainK[chains] = 2.0 / (static_cast<size_t>(period) + 1);
        chainVal[chains] = hist[0].price;
        chainOf[chains] = j;
        ++chains;
    }
    if (chains > 0) {
        for (size_t i = 1; i < n; ++i) {
            const double p = hist[i].price;
            for (std::size_t c = 0; c < chains; ++c)
                chainVal[c] = chainK[c] * p + (1 - chainK[c]) * chainVal[c];
        }
    }
    for (std::size_t j = 0, c = 0; j < cfg.taEMA.size(); ++j) {
        const int period = cfg.taEMA[j];
        if (period <= 0 || !emaOn(j)) continue;
        const double v = (c < chains && chainOf[c] == j) ? chainVal[(c++ + 1) % chains]
                                                         : ema(static_cast<size_t>(period));
        put(S::kFixed + cfg.taSMA.size() + j, "ema_" + std::to_string(period), v);
    }

    // RSI
    const size_t rsiP = static_cast<size_t>(cfg.taRSI);
    if (on(S::Rsi) && n >= rsiP + 1) {
        double gain = 0.0, loss = 0.0;
        for (size_t i = n - rsiP; i < n; ++i) {
            double d = hist[i].price - hist[i-1].price;
            if (d > 0) gain += d;
            else loss += -d;
        }
        double avgGain = gain / static_cast<double>(rsiP);
        double avgLoss = loss / static_cast<double>(rsiP);
        double rsiVal;
        if (avgGain <= EPSILON && avgLoss <= EPSILON) {
            // L5: a perfectly flat window has neither gains nor losses. RSI is
            // undefined here (0/0); report the neutral midpoint 50 rather than a
            // misleading 0 (which the old `rs = 0/EPSILON` path produced).
            rsiVal = 50.0;
        } else {
            double rs = avgGain / (avgLoss > EPSILON ? avgLoss : EPSILON);
            rsiVal = 100.0 - (100.0 / (1.0 + rs));
        }
        put(S::Rsi, "rsi_" + std::to_string(cfg.taRSI), rsiVal);
    }

    // MACD
    const size_t macdFast = static_cast<size_t>(cfg.taMACD_fast);
    const size_t macdSlow = static_cast<size_t>(cfg.taMACD_slow);
    const size_t macdSig  = static_cast<size_t>(cfg.taMACD_signal);
    const bool wantLine = on(S::MacdLine), wantSig = on(S::MacdSignal), wantHist = on(S::MacdHistogram);
    if (!(wantLine || wantSig || wantHist)) {
        // no MACD output is read
    } else if (n >= macdSlow) {
        const double kFast = 2.0 / (macdFast + 1);
        const double kSlow = 2.0 / (macdSlow + 1);

        // L6: deterministic, window-dependent seeding (see the ema lambda note).
        // Both EMAs seed from hist[0] (oldest retained sample) and iterate the
        // retained window; values converge to a true carried MACD only when the
        // window (taHistoryMax) is much larger than macdSlow.
        double emaFastVal = hist[0].price;
        double emaSlowVal = hist[0].price;

        std::vector<double> macdSeries;
        macdSeries.reserve(n - macdSlow + 1);

        for (size_t i = 1; i < n; ++i) {
            double p = hist[i].price;
            emaFastVal = kFast * p + (1.0 - kFast) * emaFastVal;
            emaSlowVal = kSlow * p + (1.0 - kSlow) * emaSlowVal;

            if (i >= macdSlow - 1) {
                macdSeries.push_back(emaFastVal - emaSlowVal);
            }
        }

        if (!macdSeries.empty()) {
            double macdLine = macdSeries.back();
            if (wantLine) put(S::MacdLine, "macd_line", macdLine);

            if (wantSig || wantHist) {
              double signal = emaOverSeries(macdSeries, macdSig);
              if (wantSig)  put(S::MacdSignal, "macd_signal", signal);
              if (wantHist) put(S::MacdHistogram, "macd_histogram", macdLine - signal);
            }
        } else {
            if (wantLine) put(S::MacdLine, "macd_line", 0.0);
            if (wantSig)  put(S::MacdSignal, "macd_signal", 0.0);
            if (wantHist) put(S::MacdHistogram, "macd_histogram", 0.0);
        }
    } else {
        if (wantLine) {
          double macdLine = ema(macdFast) - ema(macdSlow);
          put(S::MacdLine, "macd_line", macdLine);
        }
        if (wantSig)  put(S::MacdSignal, "macd_signal", 0.0);
        if (wantHist) put(S::MacdHistogram, "macd_histogram", 0.0);
    }

    // Compute stddev(BBands_n) for Bollinger + volatility_rank (reuses smaBB)
    double stddevBB = 0.0;
    if (haveBB && needBB) {
        double sumSq = 0.0;
        for (size_t i = n - bbandsN; i < n; ++i) {
            double d = hist[i].price - smaBB;
            sumSq += d * d;
        }
        stddevBB = std::sqrt(sumSq / static_cast<double>(bbandsN));
    }

    // Bollinger Bands
    if (haveBB) {
        if (on(S::BollingerUpper)) put(S::BollingerUpper, "bollinger_upper", smaBB + cfg.taBBands_stdK * stddevBB);
        if (on(S::BollingerLower)) put(S::BollingerLower, "bollinger_lower", smaBB - cfg.taBBands_stdK * stddevBB);
    }

    // Momentum and ROC
    const size_t momP = static_cast<size_t>(cfg.taMomentum);
    if (n >= momP + 1) {
        double prevM = hist[n - momP - 1].price;
        if (on(S::Momentum))
          put(S::Momentum, "momentum_" + std::to_string(cfg.taMomentum), last - prevM);
        if (on(S::Roc))
          put(S::Roc, "roc_" + std::to_string(cfg.taMomentum),
              std::abs(prevM) > EPSILON ? 100.0 * (last - prevM) / prevM
                                        : std::numeric_limits<double>::quiet_NaN());
    }

    // ATR
    const size_t atrP = static_cast<size_t>(cfg.taATR);
    if (on(S::Atr) && n >= atrP + 1) {
        double trSum = 0.0;
        for (size_t i = n - atrP; i < n; ++i)
            trSum += std::abs(hist[i].price - hist[i-1].price);
        // Simplified ATR using |close-to-close| deltas (no high/low data available).
        put(S::Atr, "atr_" + std::to_string(cfg.taATR), trSum / static_cast<double>(atrP));
    }

    // Volume metrics
    if (on(S::Volume)) put(S::Volume, "volume", hist[n - 1].volume);
    const size_t volP = static_cast<size_t>(cfg.taVolAvg);
    if (on(S::VolumeAvg) && n >= volP) {
        double vol = 0.0;
        for (size_t i = n - volP; i < n; ++i) vol += hist[i].volume;
        put(S::VolumeAvg, "volume_avg_" + std::to_string(cfg.taVolAvg), vol / static_cast<double>(volP));
    }

    // On-balance volume
    if (on(S::Obv)) {
      double obv = 0.0;
      for (size_t i = 1; i < n; ++i)
          obv += (hist[i].price > hist[i-1].price ? hist[i].volume :
                  (hist[i].price < hist[i-1].price ? -hist[i].volume : 0.0));
      put(S::Obv, "obv", obv);
    }

    // Volatility rank (stddev/mean capped at 1) — reuses smaBB/stddevBB
    if (on(S::VolatilityRank) && mean != 0.0 && haveBB) {
        put(S::VolatilityRank, "volatility_rank", std::min(stddevBB / std::abs(mean), 1.0));
    }

    return results;
}

} // namespace

namespace market {

TASlots::TASlots(const MarketConfig& cfg) {
  names.assign(kFixed, std::string{});
  names[LastPrice]      = "lastPrice";
  names[OpenPrice]      = "openPrice";
  names[HighPrice]      = "highPrice";
  names[LowPrice]       = "lowPrice";
  names[Mean]           = "mean";
  names[Median]         = "median";
  names[PrevClose]      = "prevClose";
  names[Vwap]           = "vwap";
  names[Rsi]            = "rsi_" + std::to_string(cfg.taRSI);
  names[MacdLine]       = "macd_line";
  names[MacdSignal]     = "macd_signal";
  names[MacdHistogram]  = "macd_histogram";
  names[BollingerUpper] = "bollinger_upper";
  names[BollingerLower] = "bollinger_lower";
  names[Momentum]       = "momentum_" + std::to_string(cfg.taMomentum);
  names[Roc]            = "roc_" + std::to_string(cfg.taMomentum);
  names[Atr]            = "atr_" + std::to_string(cfg.taATR);
  names[Volume]         = "volume";
  names[VolumeAvg]      = "volume_avg_" + std::to_string(cfg.taVolAvg);
  names[Obv]            = "obv";
  names[VolatilityRank] = "volatility_rank";
  for (int p : cfg.taSMA) names.push_back("sma_" + std::to_string(p));
  for (int p : cfg.taEMA) names.push_back("ema_" + std::to_string(p));
  for (std::size_t i = 0; i < names.size(); ++i) bySlotName[names[i]].push_back(i);
  sharedNames = bySlotName.size() != names.size();
}

// ENC-1905. How many of the newest ticks each output's value needs, by the
// suite above (`computeSuite`; the lightweight path computes the same keys the
// same way, and emits `volume` from one tick, where this is one trade early).
// A switch with no default, so a new slot fails to compile here rather than
// going undeclared (cold forever).
std::size_t TASlots::windowTicks(std::size_t slot, const MarketConfig& cfg,
                                 std::size_t taHistoryMax) const {
  switch (slot) {
    // The only outputs the suite emits from a one-tick window. Every other
    // one comes after its `n == 1` return, so it needs at least two ticks
    // whatever its period (an SMA-1, a volume average or Bollinger band of 1).
    case LastPrice: case OpenPrice: case HighPrice: case LowPrice: case Mean:
    case Median:
      return readsTicks(slot, cfg, taHistoryMax);
    default:
      return std::max<std::size_t>(2, readsTicks(slot, cfg, taHistoryMax));
  }
}

// How many of the newest ticks the value's arithmetic reads.
std::size_t TASlots::readsTicks(std::size_t slot, const MarketConfig& cfg,
                                std::size_t taHistoryMax) const {
  const std::size_t H = taHistoryMax;
  auto p = [](int v) { return static_cast<std::size_t>(std::max(0, v)); };
  if (slot >= kFixed) {
    // An SMA reads its last N ticks; an EMA is seeded from the oldest tick
    // held, so it reads the whole window.
    const std::size_t j = slot - kFixed;
    return j < cfg.taSMA.size() ? p(cfg.taSMA[j]) : H;
  }
  switch (static_cast<Fixed>(slot)) {
    case LastPrice:
    case Volume:         return 1;
    case PrevClose:      return 2;
    case Rsi:            return p(cfg.taRSI) + 1;
    case Momentum:
    case Roc:            return p(cfg.taMomentum) + 1;
    case Atr:            return p(cfg.taATR) + 1;
    case VolumeAvg:      return p(cfg.taVolAvg);
    case BollingerUpper:
    case BollingerLower: return p(cfg.taBBands_n);
    // The window's first tick, or every tick of it (`mean` and the EMAs that
    // MACD runs are seeded from the oldest tick held).
    case OpenPrice: case HighPrice: case LowPrice: case Mean: case Median:
    case Vwap: case MacdLine: case MacdSignal: case MacdHistogram: case Obv:
    case kFixed:         return H;
    // The window's mean, emitted only once the Bollinger window is full.
    case VolatilityRank: return std::max(H, p(cfg.taBBands_n));
  }
  return H;
}

std::vector<std::pair<std::string, std::uint64_t>>
tickOutputWarmups(const MarketConfig& cfg, std::size_t taHistoryMax) {
  const std::size_t H = std::max<std::size_t>(1, taHistoryMax);
  const TASlots slots(cfg);
  std::vector<std::pair<std::string, std::uint64_t>> out;
  // Written from the tick alone (`setAt`): no earlier trade.
  for (const char* k : {"bid", "ask", "spread", "timestamp"}) out.emplace_back(k, 0);
  for (std::size_t i = 0; i < slots.names.size(); ++i) {
    // The window is the newest min(k, H) ticks, this one included: it equals
    // live's once that many minus one earlier trades were replayed.
    const std::size_t k = std::clamp<std::size_t>(slots.windowTicks(i, cfg, H), 1, H);
    out.emplace_back(slots.names[i], static_cast<std::uint64_t>(k - 1));
  }
  return out;
}

} // namespace market

std::vector<std::pair<std::string, ArgType>> computeAllAtomicValues(
    const std::string& symbol,
    const std::vector<TickEntry>& hist,
    AtomicStore& store,
    const market::MarketConfig& cfg
) {
    auto results = computeTAValues(hist, cfg);
    // Single lock acquisition for all writes
    if (!results.empty()) store.setBatch(symbol, results);
    return results;
}

std::vector<std::pair<std::string, ArgType>> computeTAValues(
    const std::vector<TickEntry>& hist,
    const market::MarketConfig& cfg
) {
    return computeSuite(SpanWindow{hist.data(), hist.size()}, cfg, nullptr);
}

std::vector<std::pair<std::string, ArgType>> computeTAValues(
    const std::vector<TickEntry>& hist,
    const market::MarketConfig& cfg,
    const std::vector<char>& want
) {
    return computeSuite(SpanWindow{hist.data(), hist.size()}, cfg, &want);
}

// ---------- MarketTickComputer ----------

namespace {
// Skip fields shared between both ctors. Defined once so both paths
// initialize identical state.
void initSkipFields(std::unordered_set<std::string>& dst) {
  for (const auto& f : {"lastPrice", "openPrice", "highPrice", "lowPrice",
                        "mean", "median", "prevClose", "vwap",
                        "volume", "obv", "volatility_rank"}) {
    dst.insert(f);
  }
  FunctionMap::instance().forEach([&dst](const std::string& name, const auto&) {
    dst.insert(name);
  });
}

// ENC-1921: each slot's declared warm-up, exactly as `tickOutputWarmups`
// declares it to the engine (one formula, so the two cannot drift).
std::vector<std::uint64_t> slotWarmups(const market::TASlots& slots,
                                       const market::MarketConfig& cfg,
                                       std::size_t taHistoryMax) {
  const std::size_t H = std::max<std::size_t>(1, taHistoryMax);
  std::unordered_map<std::string, std::uint64_t> byKey;
  for (const auto& [key, count] : market::tickOutputWarmups(cfg, H)) byKey[key] = count;
  std::vector<std::uint64_t> out(slots.names.size(), 0);
  for (std::size_t i = 0; i < slots.names.size(); ++i) out[i] = byKey.at(slots.names[i]);
  return out;
}
} // namespace

MarketTickComputer::MarketTickComputer(const util::Config& cfg, market::MarketConfig ta)
  : _ta(std::move(ta))
  , _slots(_ta)
  , _fieldMap()  // default field-map (NASDAQ-style names)
  , _maxHistory(static_cast<std::size_t>(std::max(1, cfg.taHistoryMax)))
  , _maxSymbols(static_cast<std::size_t>(std::max(1, cfg.maxSymbols)))
  , _slotWarmup(slotWarmups(_slots, _ta, _maxHistory))
{
  initSkipFields(_skipFields);
  _slotPushed.assign(_slots.names.size(), 1);
  for (std::size_t i = 0; i < _slots.names.size(); ++i)
    if (_fieldMap.taEnabled && _skipFields.count(_slots.names[i])) _slotPushed[i] = 0;
}

MarketTickComputer::MarketTickComputer(const util::Config& cfg,
                                       market::MarketFieldMap fieldMap,
                                       market::MarketConfig ta)
  : _ta(std::move(ta))
  , _slots(_ta)
  , _fieldMap(std::move(fieldMap))
  , _maxHistory(static_cast<std::size_t>(std::max(1, cfg.taHistoryMax)))
  , _maxSymbols(static_cast<std::size_t>(std::max(1, cfg.maxSymbols)))
  , _slotWarmup(slotWarmups(_slots, _ta, _maxHistory))
{
  initSkipFields(_skipFields);
  _slotPushed.assign(_slots.names.size(), 1);
  for (std::size_t i = 0; i < _slots.names.size(); ++i)
    if (_fieldMap.taEnabled && _skipFields.count(_slots.names[i])) _slotPushed[i] = 0;
}

// ENC-1896 (chart-fill SPEC D-y). Which outputs anything reads, for this
// symbol, right now: a key is read when a Listener is registered on it
// (push), when a pull read of it was declared on the store
// (`AtomicStore::declareRead`, which every `AtomicAccessor` makes at build),
// or when a clock declared a lookback on it. Those are the only ways the
// engine reads a stored key, so an output with none of them is computed for
// no one and is skipped. ENC-1905: `ComputeContext::isRead` (krn ENC-1900)
// answers all three per key, and `compute` calls this only when the engine's
// read-interest generation moved since the symbol's mask was derived (the
// caller loads the generation first). A reader that appears mid-stream is
// seen at the symbol's next trade — unless the engine tells the computer
// first (`onLateRead`, ENC-1921): a `GroupSplit`/`SymbolSplit` child built
// when its key's first value arrives (after this trade's compute) has the
// output it pulls or clocks written for it before its first read.
void MarketTickComputer::readMask(const std::string& symbol,
                                  const engine::ComputeContext& ctx,
                                  std::vector<char>& want) const {
  const auto& names = _slots.names;
  want.assign(names.size(), 0);
  for (std::size_t i = 0; i < names.size(); ++i)
    want[i] = ctx.isRead(symbol, names[i]) ? 1 : 0;
}

// The window of the tick at `i` is the `taHistoryMax` ticks ending at it, in
// event-time order. Once ticks were dropped from the front it is known only
// when it lies wholly in what is kept and no dropped tick belongs inside it:
// every dropped tick is at or before `droppedMaxNs`, and kept ticks are in
// event-time order (a dropped tick at an equal time arrived first), so a
// window starting at or after `droppedMaxNs` holds exactly the right ticks.
bool MarketTickComputer::resultsAt(const SymbolState& s, std::size_t i,
                                   std::vector<std::pair<std::string, ArgType>>& out,
                                   const std::vector<char>& want,
                                   std::vector<std::size_t>* slots) const {
  out.clear();
  if (slots) slots->clear();
  const std::size_t H = _maxHistory;
  const std::size_t lo = i + 1 >= H ? i + 1 - H : 0;
  if (s.dropped > 0 && (i + 1 < H || s.kept.timeNs(lo) < s.droppedMaxNs)) return false;
  out = outputsOver(s.kept.entries() + lo, i + 1 - lo, want, slots);
  return true;
}

// The selected outputs over one window: the TA suite, or with it off the
// lightweight base metrics.
std::vector<std::pair<std::string, ArgType>>
MarketTickComputer::outputsOver(const TickEntry* w, std::size_t n,
                                const std::vector<char>& want,
                                std::vector<std::size_t>* slots) const {
  const SpanWindow window{w, n};
  if (_fieldMap.taEnabled) return computeSuite(window, _ta, &want, slots);
  std::vector<std::pair<std::string, ArgType>> out;
  using S = market::TASlots;
  auto put = [&](std::size_t slot, const char* key, double v) {
    out.emplace_back(key, v);
    if (slots) slots->push_back(slot);
  };
  if (want[S::LastPrice]) put(S::LastPrice, "lastPrice", window[n - 1].price);
  if (want[S::Volume])    put(S::Volume, "volume", window[n - 1].volume);
  if (want[S::OpenPrice]) put(S::OpenPrice, "openPrice", window[0].price);
  if (want[S::HighPrice] || want[S::LowPrice]) {
    double high = window[0].price, low = high;
    for (std::size_t j = 0; j < n; ++j) {
      high = std::max(high, window[j].price);
      low  = std::min(low, window[j].price);
    }
    if (want[S::HighPrice]) put(S::HighPrice, "highPrice", high);
    if (want[S::LowPrice])  put(S::LowPrice, "lowPrice", low);
  }
  return out;
}

void MarketTickComputer::markWritten(SymbolState& s, const std::string& key) const {
  if (!s.written.insert(key).second) return;
  if (s.writtenSlot.size() != _slots.names.size()) s.writtenSlot.assign(_slots.names.size(), 0);
  const auto it = _slots.bySlotName.find(key);
  if (it != _slots.bySlotName.end())
    for (std::size_t slot : it->second) s.writtenSlot[slot] = 1;
}

// ENC-1486 — reads its inputs through an `engine::FieldSource` rather than a
// rapidjson DOM, so this ONE implementation is what both `Dispatcher::onTick`
// (JSON) and `Dispatcher::onRecord` (a resolved `FieldSource`) reach. SPEC
// specs/2026-10-14-krn-data-layer/SPEC.md D1: one implementation of every
// operator, and the field extraction below is as much one as the TA suite is.
//
// EVERY READ IS A 1:1 SUBSTITUTION of the DOM pair it replaces, chosen so the
// JSON path cannot move:
//
//   doc.HasMember(f) && doc[f].IsNumber() -> ... = doc[f].GetDouble()
//        becomes      fields.tryGetNumber(f, out)
//   doc.HasMember(f) && doc[f].IsUint64() -> ... = doc[f].GetUint64()
//        becomes      fields.tryGetUint64(f, out)
//
// `tryGetUint64` keeps rapidjson's `IsUint64()` semantics deliberately: a
// value stored as a double does not answer it, which is how the timestamp
// read has always behaved. No arithmetic, no accumulation order and no
// emission order below this point changed — forbidden by D1, and the §6
// performance budget is transport-only.
void MarketTickComputer::compute(const std::string& symbol,
                                 const engine::FieldSource& fields,
                                 engine::ComputeContext& ctx) {
  if (!ctx.store) return;

  // Extract price via configured field aliases.
  double price = 0.0;
  bool hasPrice = false;
  for (const auto& pf : _fieldMap.priceFields) {
    if (fields.tryGetNumber(pf, price)) {
      hasPrice = true;
      break;
    }
  }
  if (!hasPrice) {
    // ENC-1921: still one of the symbol's records (the engine counts it
    // toward every output's warm-up), so an admitted symbol counts it too.
    if (SymbolState* st = findSymbol(symbol)) {
      std::lock_guard<std::mutex> lk(st->mx);
      ++st->calls;
    }
    return;
  }

  // Extract optional volume / bid / ask / timestamp.
  double volume = 0.0;
  for (const auto& vf : _fieldMap.volumeFields) {
    if (fields.tryGetNumber(vf, volume)) break;
  }
  // ENC-1817: presence is tracked explicitly. A value of 0 is a price, not
  // "not reported", so it never decides whether bid/ask/spread are written.
  double bid = 0.0, ask = 0.0;
  bool hasBid = false, hasAsk = false;
  std::uint64_t tsNs = 0;
  for (const auto& bf : _fieldMap.bidFields) {
    if (fields.tryGetNumber(bf, bid)) { hasBid = true; break; }
  }
  for (const auto& af : _fieldMap.askFields) {
    if (fields.tryGetNumber(af, ask)) { hasAsk = true; break; }
  }
  // ENC-1827: the tick's event time (Event::eventTimeNs, ENC-1760) is the
  // timestamp: the ingress put it there from the source's own data. A source
  // that carries it only in its payload names that field instead.
  if (ctx.eventTimeNs > 0) {
    tsNs = static_cast<std::uint64_t>(ctx.eventTimeNs);
  } else if (!_fieldMap.timestampField.empty()) {
    fields.tryGetUint64(_fieldMap.timestampField, tsNs);
  }

  // M3: the symbol-count cap is enforced HERE, before any per-symbol atomic is
  // written below. A brand-new symbol that exceeds _maxSymbols is dropped
  // outright so it cannot leak bid/ask/spread/timestamp atomics into the store
  // (which would grow AtomicStore unboundedly despite the cap).
  SymbolState* statePtr = findSymbol(symbol);
  if (!statePtr) {
    std::unique_lock<std::shared_mutex> lock(_histMutex);
    auto it = _symbols.find(symbol);
    if (it == _symbols.end()) {
      if (_symbols.size() >= _maxSymbols) return;
      it = _symbols.emplace(symbol, std::make_unique<SymbolState>()).first;
    }
    statePtr = it->second.get();
  }
  SymbolState& s = *statePtr;
  std::unique_lock<std::mutex> symLock(s.mx);
  const std::uint64_t call = s.calls++;
  s.lastPricedCall = call;   // ENC-1921

  // Symbol admitted — now safe to publish the base atomics. Each is a value
  // of this tick alone, so it is written at this tick's event time.
  if (hasBid) ctx.setAt(symbol, "bid", bid);
  if (hasAsk) ctx.setAt(symbol, "ask", ask);
  if (hasBid && hasAsk) ctx.setAt(symbol, "spread", ask - bid);
  if (tsNs > 0) ctx.setAt(symbol, "timestamp", std::to_string(tsNs));

  // Insert after every tick at or before its time: in order, an append; an
  // untimed tick joins the newest time.
  auto& kept = s.kept;
  const std::int64_t t = ctx.eventTimeNs != 0
      ? ctx.eventTimeNs
      : (kept.empty() ? 0 : kept.backTimeNs());
  std::size_t idx = kept.upperBound(t);
  const bool newTime = idx == 0 || kept.timeNs(idx - 1) != t;
  if (idx != kept.size()) s.lateSeen = true;   // ENC-1921
  kept.insert(idx, t, TickEntry{price, volume, bid, ask, tsNs}, call);
  if (newTime) ++s.times;
  const std::size_t H = _maxHistory;
  // Within one event time only the last H ticks can ever enter a window: a
  // version is written only after a time's last tick, a tick at an existing
  // time always joins its end, and a later window reaches back at most H - 1.
  // So the group is trimmed to its last H exactly (no tick a window needs is
  // lost, so this is not a drop).
  {
    const std::size_t gs = kept.lowerBound(t);
    if (idx + 1 - gs > H) {
      const std::size_t extra = idx + 1 - gs - H;
      kept.erase(gs, extra);
      idx -= extra;
    }
  }
  const std::size_t n = kept.size();

  // The store's retention over this symbol's declared lookbacks. Every
  // declared key of the symbol is merged, not only this computer's outputs: a
  // superset only keeps more ticks, and it needs no list of output keys that
  // could drift from the TA suite.
  if (s.retStore != ctx.store || s.retGen != ctx.store->lookbackGeneration()) {
    s.retStore = ctx.store;
    s.retGen = ctx.store->lookbackGeneration();
    s.retention = AsOfRetention{};
    for (const auto& [field, r] : ctx.store->declaredLookbacks(symbol))
      s.retention.merge(r);
  }

  // ENC-1896: compute only the outputs something reads (see `readMask`); a
  // key a clock declared a lookback on is read by that clock (`isRead` covers
  // it). ENC-1905: the mask is re-derived only when the engine's read
  // interest moved (the generation is loaded before any `isRead`, as krn's
  // contract requires).
  const std::uint64_t gen = ctx.readInterestGeneration();
  if (s.wantStore != ctx.store || s.wantDisp != ctx.dispatcher || s.wantGen != gen) {
    readMask(symbol, ctx, s.want);
    s.anyWanted = false;
    for (char w : s.want) s.anyWanted = s.anyWanted || w;
    s.wantGen = gen;
    s.wantStore = ctx.store;
    s.wantDisp = ctx.dispatcher;
  }
  const bool anyWanted = s.anyWanted;
  const std::uint64_t ownGen = s.wantGen;
  auto isWanted = [this, &s](const std::string& key) {
    auto it = _slots.bySlotName.find(key);
    if (it == _slots.bySlotName.end()) return false;
    for (std::size_t slot : it->second)
      if (s.want[slot]) return true;
    return false;
  };

  // `vf`: the oldest tick whose version a reader can still ask about — the
  // newest one before the cutoff (in force at it). With no lookback declared
  // only the newest value is read.
  std::size_t vf = n - 1;
  if (s.retention.declared()) {
    const std::int64_t cutoff = s.retention.cutoffNs(kept.backTimeNs());
    if (cutoff == std::numeric_limits<std::int64_t>::min()) {
      vf = 0;   // a clock that has seen no data yet: keep everything (capped)
    } else {
      const std::size_t ci = kept.lowerBound(cutoff);
      vf = ci > 0 ? ci - 1 : 0;
    }
  }

  // The ticks whose window the inserted tick entered: idx .. idx+H-1. Past
  // that a tick's window is what it was. Only those a reader can still ask
  // about are written, one version per event time (the value after the last
  // tick at that time; equal times: the later arrival wins, as in replay).
  const std::size_t first = std::max(idx, vf);
  const std::size_t last  = std::min(n - 1, idx + H - 1);
  using Versions = std::vector<std::pair<std::int64_t, std::optional<ArgType>>>;
  std::vector<std::int64_t> times;
  std::vector<std::vector<std::pair<std::string, ArgType>>> perTick;
  std::vector<std::vector<std::size_t>> perTickSlots;   // each output's slot
  std::size_t ownAt = 0;   // the arriving tick's entry in perTick, when there
  bool ownKnown = false;
  auto take = [&](std::size_t i) {
    perTick.emplace_back();
    perTickSlots.emplace_back();
    if (!resultsAt(s, i, perTick.back(), &perTickSlots.back())) {   // window not known
      perTick.pop_back();
      perTickSlots.pop_back();
      return false;
    }
    times.push_back(kept.timeNs(i));
    return true;
  };
  for (std::size_t i = first; anyWanted && i <= last && first <= last; ++i) {
    if (i + 1 < n && kept.timeNs(i + 1) == kept.timeNs(i)) continue;
    if (!take(i)) continue;
    if (i == idx) { ownAt = perTick.size() - 1; ownKnown = true; }
  }
  // The newest tick's version is always rewritten with the rest (its value
  // is unchanged when it lies past the late tick's reach): the store's latest
  // value (`get`) is the newest one in the versions it is handed, so a batch
  // ending at an older time would leave that older value as the latest.
  if (!times.empty() && last < n - 1) take(n - 1);

  // ENC-1893: one version per key (every in-order tick) is written straight
  // from the outputs, in their order, with no per-key table. Exactly what the
  // general path below writes for one time when no key names two slots (the
  // last of a repeated key's values would win there) and no read key written
  // before is missing from this tick (it gets a removal there).
  bool single = times.size() == 1 && !_slots.sharedNames;
  if (single) {
    if (s.writtenSlot.size() != _slots.names.size()) s.writtenSlot.assign(_slots.names.size(), 0);
    std::vector<char> present(_slots.names.size(), 0);
    for (std::size_t slot : perTickSlots[0]) present[slot] = 1;
    for (std::size_t slot = 0; single && slot < present.size(); ++slot)
      if (s.writtenSlot[slot] && s.want[slot] && !present[slot]) single = false;
  }
  if (single) {
    Versions vs(1);
    vs[0].first = times[0];
    const auto& res = perTick[0];
    for (std::size_t k = 0; k < res.size(); ++k) {
      vs[0].second = res[k].second;
      // One value: never empty after the general path's trim.
      if (!s.writtenSlot[perTickSlots[0][k]]) markWritten(s, res[k].first);
      ctx.setVersions(symbol, res[k].first, vs);
    }
  } else if (!times.empty()) {
    std::vector<std::string> keyOrder;
    std::unordered_map<std::string, Versions> byKey;
    for (const auto& res : perTick)
      for (const auto& kv : res)
        if (byKey.emplace(kv.first, Versions{}).second) keyOrder.push_back(kv.first);
    // A key written before but absent from every recomputed tick still gets
    // its versions at those times removed (it had no value then). Only a key
    // that is read: an unread one was not computed, so its absence says nothing.
    for (const auto& k : s.written)
      if (isWanted(k) && byKey.emplace(k, Versions{}).second)
        keyOrder.push_back(k);
    for (auto& [key, vs] : byKey) vs.reserve(times.size());
    for (std::size_t j = 0; j < times.size(); ++j) {
      for (auto& [key, vs] : byKey) vs.emplace_back(times[j], std::nullopt);
      for (const auto& [key, val] : perTick[j]) byKey[key].back().second = val;
    }
    for (const auto& key : keyOrder) {
      Versions& vs = byKey[key];
      if (!s.written.count(key)) {
        // A key never written has nothing to remove.
        auto firstVal = std::find_if(vs.begin(), vs.end(),
                                     [](const auto& e) { return e.second.has_value(); });
        vs.erase(vs.begin(), firstVal);
        if (vs.empty()) continue;
        markWritten(s, key);
      }
      ctx.setVersions(symbol, key, vs);
    }
  }

  // The arriving tick's own outputs, for the listeners below. It may not be
  // among the versions written (a later tick at its time, or older than any
  // reader asks about); its value is still the one replay emits for it.
  std::vector<std::pair<std::string, ArgType>> ownResults;
  std::vector<std::size_t> ownSlots;
  if (ownKnown) {
    ownResults = std::move(perTick[ownAt]);
    ownSlots = std::move(perTickSlots[ownAt]);
  } else if (anyWanted) {
    ownKnown = resultsAt(s, idx, ownResults, &ownSlots);
  }

  // A push below can build a new reader synchronously: a pool-less (fill)
  // Listener drives its tree inline, and a split child built there may
  // listen to a key later in the suite's order, which the full suite would
  // have pushed to it this same trade. So when anything is pushed, the
  // arriving tick's window is kept (copied before the drops below) to
  // compute such a key after all. ENC-1893: only when some output is not
  // computed: with every one already computed no reader can widen it, and the
  // window is never read (the copy, per trade, was a hot spot).
  // Whether an output is pushed, by its slot (`_slotPushed`, ENC-1893: one
  // flag per slot instead of a name lookup per output per trade).
  std::vector<TickEntry> ownWindow;
  std::vector<char> ownWant;
  const bool notifies = ownKnown && ctx.dispatcher &&
      std::any_of(ownSlots.begin(), ownSlots.end(),
                  [&](std::size_t slot) { return _slotPushed[slot] != 0; });
  if (notifies) {
    ownWant = s.want;
    if (std::find(ownWant.begin(), ownWant.end(), 0) != ownWant.end()) {
      const std::size_t lo = idx + 1 >= H ? idx + 1 - H : 0;
      ownWindow.assign(kept.entries() + lo, kept.entries() + idx + 1);
    }
  }

  // Keep what a reader can still ask about and its windows; drop the rest.
  const std::size_t keepFrom = vf >= H - 1 ? vf - (H - 1) : 0;
  auto dropFront = [&s, &kept] {
    const std::int64_t ft = kept.timeNs(0);
    s.droppedMaxNs = std::max(s.droppedMaxNs, ft);
    ++s.dropped;
    kept.popFront();
    if (kept.empty() || kept.timeNs(0) != ft) --s.times;
  };
  for (std::size_t k = 0; k < keepFrom; ++k) dropFront();
  // The hard cap counts event TIMES, not ticks: the store caps each key's
  // versions (one per time) at maxAsOfVersions(), and every time it may still
  // hold must keep its window here, or a straggler there would be refused
  // while the store went on answering with the version it held. H more times
  // keep at least H ticks before the oldest such time.
  const std::size_t maxTimes =
      std::max(kMaxKeptTimes, ctx.store->maxAsOfVersions()) + H;
  while (s.times > maxTimes) dropFront();

  symLock.unlock();
  if (!notifies) return;

  // Notify TA-indicator listeners (sma_N, rsi_N, macd_*, bollinger_*, …).
  // When TA is enabled we skip raw/FunctionMap names to avoid double-notify;
  // when disabled the lightweight path IS the only source, so notify those.
  //
  // After each push the read-interest generation is compared (ENC-1905: one
  // load; the read set is re-read only when it moved). If the push built a reader
  // of a key not computed (see `ownWindow` above), the tick's outputs are
  // recomputed with it over the same window and the walk resumes just after
  // the key it pushed, in the suite's order — so every key after it is
  // pushed exactly as the full suite pushed it. A key before it was already
  // passed, as it was by the full suite.
  auto res = std::move(ownResults);
  auto resSlots = std::move(ownSlots);
  std::vector<char> now;
  std::uint64_t seenGen = ownGen;
  for (std::size_t i = 0; i < res.size(); ++i) {
    if (!_slotPushed[resSlots[i]]) continue;
    // A reference: `res` is replaced only after its last use below.
    const std::string& key = res[i].first;
    double v = std::visit([](auto&& x) -> double {
      using T = std::decay_t<decltype(x)>;
      if constexpr (std::is_same_v<T, double>) return x;
      else if constexpr (std::is_same_v<T, int>) return static_cast<double>(x);
      else return 0.0;
    }, res[i].second);
    ctx.dispatcher->notifyListeners(symbol, key, v);

    const std::uint64_t g = ctx.readInterestGeneration();
    if (g == seenGen) continue;
    seenGen = g;
    readMask(symbol, ctx, now);
    bool grew = false;
    for (std::size_t j = 0; j < now.size(); ++j)
      if (now[j] && !ownWant[j]) { ownWant[j] = 1; grew = true; }
    if (!grew) continue;
    // The pushed entry is the c-th one named `key` (a period listed twice is
    // two entries of one key); find it in the wider, same-ordered result.
    std::size_t c = 0;
    for (std::size_t k = 0; k <= i; ++k) c += res[k].first == key;
    std::vector<std::size_t> widerSlots;
    auto wider = outputsOver(ownWindow.data(), ownWindow.size(), ownWant, &widerSlots);
    std::size_t at = wider.size();
    for (std::size_t k = 0; k < wider.size(); ++k)
      if (wider[k].first == key && --c == 0) { at = k; break; }
    res = std::move(wider);
    resSlots = std::move(widerSlots);
    i = at;   // resume after it (the loop's ++i)
  }
}

MarketTickComputer::SymbolState*
MarketTickComputer::findSymbol(const std::string& symbol) const {
  std::shared_lock<std::shared_mutex> rlock(_histMutex);
  auto it = _symbols.find(symbol);
  return it == _symbols.end() ? nullptr : it->second.get();
}

// ENC-1921 (krn ENC-1920). See the header. Every value written here is one
// `resultsAt` computes over the same kept window `compute` would have used,
// so it is bit for bit the full suite's; what cannot be known is not written,
// and the returned time keeps the engine from calling it warm.
std::optional<std::int64_t> MarketTickComputer::onLateRead(const engine::LateRead& read,
                                                           engine::ComputeContext& ctx) {
  if (!ctx.store) return std::nullopt;
  const auto ks = _slots.bySlotName.find(read.field);
  if (ks == _slots.bySlotName.end()) return std::nullopt;   // not a selected output
  SymbolState* sp = findSymbol(read.streamKey);
  if (!sp) return std::nullopt;   // never admitted: nothing written, nothing to write
  SymbolState& s = *sp;
  std::lock_guard<std::mutex> lk(s.mx);
  const auto& kept = s.kept;
  const std::size_t n = kept.size();
  if (n == 0) return std::nullopt;

  // Already read (by another request, or by this one's earlier answer, on
  // this store and dispatcher) and written: its warmth is what its writes
  // earned, and is left alone — a throw would reset it under that other
  // reader (review finding, ENC-1921). Its versions are still written back
  // to this reader's horizon: a clocked child declares its pull read first
  // (answered for the latest only) and its lookback right after, and the
  // lookback must find the versions it may read (second review, ENC-1921).
  const bool sameSource = s.wantStore == ctx.store && s.wantDisp == ctx.dispatcher;
  bool wasWanted = sameSource && !s.want.empty();
  for (std::size_t slot : ks->second) wasWanted = wasWanted && s.want[slot];
  const bool keepWarmth = wasWanted && s.written.count(read.field) > 0;
  // Written once and unread since: the store may hold its stale versions over
  // the times it was not computed, which this answer cannot all rewrite (their
  // windows may be dropped), and the engine keeps the key's old warmth. So
  // the answer below is written and then reported cold (see the end).
  const bool staleWritten = !wasWanted && s.written.count(read.field) > 0;

  // Read from now on, as if all along. The generation is loaded first (the
  // isRead contract); the key's own slots are set whether or not the new
  // read is visible in the mask yet — it is declared, and a later change to
  // it moves the generation and re-derives the mask.
  const std::uint64_t gen = ctx.readInterestGeneration();
  readMask(read.streamKey, ctx, s.want);
  std::vector<char> only(_slots.names.size(), 0);
  std::uint64_t warmup = 0;
  for (std::size_t slot : ks->second) {
    s.want[slot] = 1;
    only[slot] = 1;
    warmup = std::max(warmup, _slotWarmup[slot]);
  }
  s.anyWanted = true;
  s.wantGen = gen;
  s.wantStore = ctx.store;
  s.wantDisp = ctx.dispatcher;

  // `vf`: the version in force at the oldest time the reader can ask about
  // (the newest tick before it), as `compute` takes it for a cutoff.
  const std::int64_t from = read.fromNs();
  std::size_t vf = 0;
  if (from != std::numeric_limits<std::int64_t>::min()) {
    const std::size_t ci = kept.lowerBound(from);
    vf = ci > 0 ? ci - 1 : 0;
  }

  // One pass, oldest first. Versions: every event time from `vf` on (one per
  // time, after its last tick), each whose window is known. Warmth: live's
  // first warm write was the first call at or past the key's warm-up count
  // that wrote it, and a key once produced is written by every later call;
  // in event-time order the kept ticks are in call order, so that is the
  // first kept tick j with call >= warm-up at or after one producing the key.
  // Starting at the oldest KNOWN window can only find it later (colder).
  using Versions = std::vector<std::pair<std::int64_t, std::optional<ArgType>>>;
  Versions vs;
  std::optional<std::size_t> firstVersion;
  bool produced = false;
  std::optional<std::int64_t> warmFrom;
  std::vector<std::pair<std::string, ArgType>> res;
  for (std::size_t i = 0; i < n; ++i) {
    const bool lastOfTime = i + 1 == n || kept.timeNs(i + 1) != kept.timeNs(i);
    const bool version = i >= vf && lastOfTime;
    const bool scanWarm = !warmFrom && !s.lateSeen;
    if (!version && !scanWarm) {
      if (i < vf) { i = vf - 1; continue; }   // nothing more before `vf`
      continue;
    }
    if (!resultsAt(s, i, res, only)) continue;   // window not known
    std::optional<ArgType> val;
    for (auto& kv : res)
      if (kv.first == read.field) { val = std::move(kv.second); break; }
    produced = produced || val.has_value();
    if (scanWarm && produced && kept.call(i) >= warmup) warmFrom = kept.timeNs(i);
    if (version) {
      if (!firstVersion) firstVersion = i;
      vs.emplace_back(kept.timeNs(i), std::move(val));
    }
  }
  // A tick arrived late: arrival order is not event-time order, so live's
  // first warm write cannot be placed. Its time was at most the newest time
  // seen when it was made, so only the newest is called warm (colder, never
  // warmer), once some PRICED call past the warm-up could have written the
  // key (a call with no price writes nothing; review finding, ENC-1921).
  if (s.lateSeen && produced && s.lastPricedCall >= warmup)
    warmFrom = kept.backTimeNs();

  if (!firstVersion) {
    // No window from the reader's oldest time on is known (every one needs a
    // dropped tick). A key never written holds no value to mislabel.
    if (!s.written.count(read.field) || keepWarmth) return std::nullopt;
    throw std::runtime_error("market.tick: " + read.streamKey + "/" + read.field +
                             ": no kept window answers this read (cold)");
  }
  if (!s.written.count(read.field)) {
    // A key never written has nothing to remove.
    auto firstVal = std::find_if(vs.begin(), vs.end(),
                                 [](const auto& e) { return e.second.has_value(); });
    vs.erase(vs.begin(), firstVal);
    if (vs.empty()) return std::nullopt;   // no value: live wrote none either
  }
  ctx.setVersions(read.streamKey, read.field, vs);
  markWritten(s, read.field);
  // Already read and written: versions written, warmth left as its writes
  // made it (nullopt: the engine changes nothing for the key).
  if (keepWarmth) return std::nullopt;
  if (staleWritten) {
    // Read before, then unread: versions from the unread span may still be
    // in the store under the key's old warmth. Cold until a later compute's
    // warm write, never warm over a value this answer could not recompute.
    throw std::runtime_error("market.tick: " + read.streamKey + "/" + read.field +
                             ": written before and unread since (cold)");
  }
  if (!warmFrom) {
    // Not warm by this computer's count: cold until a later compute's warm
    // write (the engine's cold path; a returned time would be kept as warm).
    throw std::runtime_error("market.tick: " + read.streamKey + "/" + read.field +
                             ": warm-up not met (cold)");
  }
  return std::max(kept.timeNs(*firstVersion), *warmFrom);
}

} // namespace krn
