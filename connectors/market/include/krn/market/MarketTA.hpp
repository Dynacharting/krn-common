// Market technical-analysis computations. Temporary home; moves into
// libkrn_connector_market in Step 7 of the engine/connector refactor.
#pragma once

#include <string>
#include <utility>
#include <vector>

#include <algorithm>
#include <cstddef>
#include <cstdint>
#include <deque>
#include <limits>
#include <memory>
#include <mutex>
#include <shared_mutex>
#include <unordered_map>
#include <unordered_set>

#include "krn/AtomicStore.hpp"
#include "krn/market/SymbolHistory.hpp"
#include "krn/engine/IEventComputer.hpp"
#include "krn/market/MarketConfig.hpp"
#include "krn/market/MarketFieldMap.hpp"
#include "krn/util/Config.hpp"

namespace krn {

namespace market {
// ENC-1896: the TA suite's outputs as numbered slots, for a given config —
// the fixed outputs, then one per `taSMA` entry, then one per `taEMA` entry,
// in config order. A selection (`want`) is one flag per slot.
struct TASlots {
  enum Fixed : std::size_t {
    LastPrice, OpenPrice, HighPrice, LowPrice, Mean, Median, PrevClose, Vwap,
    Rsi, MacdLine, MacdSignal, MacdHistogram, BollingerUpper, BollingerLower,
    Momentum, Roc, Atr, Volume, VolumeAvg, Obv, VolatilityRank,
    kFixed
  };
  explicit TASlots(const MarketConfig& cfg);
  std::vector<std::string> names;   // the key each slot writes
  // key -> its slots (a period listed twice in `taSMA` is two slots, one key)
  std::unordered_map<std::string, std::vector<std::size_t>> bySlotName;
  // ENC-1893: some key names more than one slot.
  bool sharedNames { false };
  // ENC-1905: how many of the newest ticks slot `slot`'s value needs to be
  // emitted as live emits it (before capping at the `taHistoryMax`-tick
  // window): what its arithmetic reads (`readsTicks`), and at least two for
  // every output the suite emits only past its one-tick return.
  std::size_t windowTicks(std::size_t slot, const MarketConfig& cfg,
                          std::size_t taHistoryMax) const;
  std::size_t readsTicks(std::size_t slot, const MarketConfig& cfg,
                         std::size_t taHistoryMax) const;
};

// ENC-1905 (krn ENC-1904; chart-fill SPEC D-p): EVERY key MarketTickComputer
// writes or notifies, each with the count of the symbol's earlier trades after
// which its value equals live — the computer's per-field warm-up, in records
// before the trade (krn `HistoryDepth::count`). A value of the tick alone (a
// pass-through: lastPrice, bid, ask, spread, timestamp) needs 0; an output
// over the newest k ticks needs min(k, taHistoryMax) - 1, where k is at least
// two for every output the suite emits only from a two-tick window (`volume`,
// and an SMA, volume average or Bollinger band of period 1). The list is
// complete: krn treats a key missing from it as never warm. A key listed
// twice (a period repeated in the config) has one depth.
std::vector<std::pair<std::string, std::uint64_t>>
tickOutputWarmups(const MarketConfig& cfg, std::size_t taHistoryMax);
} // namespace market

/**
 * Compute a suite of atomic values (statistics/indicators) for the given symbol
 * based on its price/volume history, storing results into AtomicStore.
 *
 * TA periods are read from cfg. Keys written depend on configured periods,
 * e.g. "sma_5", "sma_20" for cfg.taSMA={5,20}.
 *
 * Returns the computed (key, value) pairs so callers can notify listeners.
 */
std::vector<std::pair<std::string, ArgType>> computeAllAtomicValues(
    const std::string& symbol,
    const std::vector<TickEntry>& hist,
    AtomicStore& store,
    const market::MarketConfig& cfg = market::MarketConfig{}
);

// The same suite, without the store write: a pure function of `hist` (the
// window, oldest first) and `cfg`. `computeAllAtomicValues` is this plus one
// `setBatch` (ENC-1886).
std::vector<std::pair<std::string, ArgType>> computeTAValues(
    const std::vector<TickEntry>& hist,
    const market::MarketConfig& cfg = market::MarketConfig{}
);

// The same suite, computing and returning only the outputs whose slot in
// `market::TASlots(cfg)` is set in `want` (ENC-1896). Each one is
// bit-for-bit the full suite's value, in the full suite's order.
std::vector<std::pair<std::string, ArgType>> computeTAValues(
    const std::vector<TickEntry>& hist,
    const market::MarketConfig& cfg,
    const std::vector<char>& want
);

// Per-symbol TA event computer. Owned by the market connector; one instance
// per dispatcher (state is not shared across dispatchers). The field-map
// argument tells the computer which field names to read for trade price /
// volume / bid / ask / timestamp on each tick.
//
// ENC-1486: the field names are no longer specifically JSON keys. `compute`
// takes an `engine::FieldSource`, so one implementation serves both
// `Dispatcher::onTick` (a rapidjson DOM) and `Dispatcher::onRecord` (a
// resolved `FieldSource`, no DOM). SPEC specs/2026-10-14-krn-data-layer/SPEC.md
// D1 forbids a second implementation, and a record-shaped overload of the
// extraction below would have been one — with the two free to drift, which is
// precisely what would let a graph tell which ingress fed it.
//
// AS OF EVENT TIME (ENC-1886, after krn ENC-1843; chart-fill SPEC M6: a bar
// reads each field as of its own last event time, so live equals the fill).
// Every output for a tick is a function of the window of the last
// `taHistoryMax` ticks ending at it, in EVENT-TIME order (equal times keep
// their arrival order; an untimed tick joins the newest time) — exactly what
// an event-time-ordered replay computes. So the computer keeps its ticks in
// event-time order and writes each output as a version at its tick's time
// (`ComputeContext::setVersions`). A LATE tick is inserted at its own time,
// and the versions of every tick whose window it entered (itself and the next
// `taHistoryMax - 1`) are recomputed and rewritten; a tick past that has the
// same window as before. bid, ask, spread and timestamp come from the tick
// alone and are written with `setAt`. Declared `FillDeclaration::asOfWrites`
// (MarketConnector.cpp).
//
// What is kept, per symbol: the ticks at or after the store's retention
// cutoff over this symbol's declared lookbacks, the newest one before it (the
// version in force at the cutoff), and the `taHistoryMax - 1` before that
// (its window). With no lookback declared, only the newest tick's window.
// Older ticks are dropped. A version whose window would need a dropped tick
// (a late tick below what was dropped) is not known, so it is not written —
// refused, never approximated; the store answers that time as it answers any
// time older than it keeps. Ticks sharing one event time are trimmed to that
// time's last `taHistoryMax` (exact: no window reaches further into it).
// Hard cap: `max(kMaxKeptTimes, store maxAsOfVersions()) + taHistoryMax`
// distinct event times, so every time whose version the store can still hold
// keeps its window; with the trim, at most `taHistoryMax` ticks per time.
//
// ONLY WHAT IS READ (ENC-1896, chart-fill SPEC D-y). An output is computed
// and written only while something reads it for that symbol: a Listener on
// the key, a pull read declared on the store (`AtomicStore::declareRead`), or
// a clock's lookback. That set is re-derived from the engine whenever its
// read-interest generation moves (krn ENC-1900; ENC-1905 here), and only then,
// so a fill, whose trees are built before its replay, writes exactly the
// values it did before for every key it reads. A key a NEW pull or lookback
// reader reads (a new subscription, or a split child built on its key's first
// value) is written for it before its first read (`onLateRead`, ENC-1921). A
// NEW Listener hears from the symbol's next trade's pushes on. Under a
// Dispatcher a push is delivered after the computer loops (krn ENC-1931), so
// a Listener it builds does too; a caller that delivers a push inline is
// covered by the generation check after each push, which gives such a
// Listener the same trade's later keys. An embedder that reads the store
// directly declares the read first, as under store-write elision.
class MarketTickComputer final : public engine::IEventComputer {
public:
  // A safety cap on kept event times per symbol beyond the windows (a reader
  // whose floor never advances never ages out). At least the store's own
  // version cap (krn `kMaxAsOfVersions`, the same size by default).
  static constexpr std::size_t kMaxKeptTimes = 100'000;

  // Default field-map (NASDAQ-style names) for callers that don't have a
  // configured one — primarily test code.
  explicit MarketTickComputer(const util::Config& cfg,
                              market::MarketConfig ta = market::MarketConfig{});

  // Explicit field-map. Used by MarketConnector when it threads the
  // connector-owned MarketFieldMap into the EventComputerRegistry factory.
  MarketTickComputer(const util::Config& cfg, market::MarketFieldMap fieldMap,
                     market::MarketConfig ta = market::MarketConfig{});

  std::string_view eventType() const override { return "tick"; }
  void compute(const std::string& symbol,
               const engine::FieldSource& fields,
               engine::ComputeContext& ctx) override;

  // A LATE-DECLARED READ (ENC-1921; krn ENC-1920; chart-fill SPEC D-g,
  // history = live; refuse, never approximate). A reader of an output that
  // appeared after the symbol's trades started flowing (a `GroupSplit` /
  // `SymbolSplit` child built on its key's first value, a request subscribed
  // mid-stream) is told about here by the engine, before its first read. The
  // output is computed over the ticks still kept, for every event time from
  // the version in force at `read.fromNs()` to the newest, and written with
  // `setVersions` — bit for bit what `compute` would have written had it been
  // read all along — and is read from then on (`want`).
  //
  // Returns the oldest event time from which the answer is exact, the key's
  // own warm-up included (the engine marks it cold before that):
  //   * a version whose window needs a dropped tick is not written (as in
  //     `compute`), and the answer is exact only from the first version whose
  //     window is known. With no lookback declared before, only the newest
  //     window is kept, so a new lookback reader is cold before the newest
  //     tick: refused, never computed over a short window;
  //   * warm from the first kept tick that produces the key after at least
  //     its warm-up count of earlier calls for the symbol (`tickOutputWarmups`),
  //     which is when live's first warm write was. That is exact while the
  //     symbol's ticks arrived in event-time order; once a tick arrived late,
  //     only the newest tick (never warmer than live). A call before the
  //     symbol was admitted (a trade with no price) is not counted, so the
  //     count can only be lower than the engine's: colder, never warmer.
  // nullopt (not its key, so the engine leaves the key as it is) for a key
  // that is not a TA output (bid, ask, spread and timestamp are written on
  // every trade, read or not), for a symbol not admitted, for a key already
  // read and written (by another request, or by this reader's own pull read
  // answered just before its lookback: its versions are still written back
  // to `read.fromNs()`, and its warmth is left as its writes made it), and
  // when the answer writes no value (live would have written none either). Cold (a throw, krn's cold path) when the
  // warm-up is not met by that count, when no kept window answers a key
  // written before, and for a key written before and unread since (the
  // store may hold its stale versions under the old warmth).
  //
  // A reader built by this computer's OWN push (a split child under a TA key)
  // is answered too: krn ENC-1931 delivers a push made inside the computer
  // loops after them, so the child is built, and declares its read, outside
  // every compute. Declared `FillDeclaration::answersLateReads`
  // (MarketConnector.cpp).
  std::optional<std::int64_t> onLateRead(const engine::LateRead& read,
                                         engine::ComputeContext& ctx) override;

private:
  // One symbol's kept ticks, in event-time order, by index. Each tick has its
  // event time, its entry, and (ENC-1921) how many calls for this symbol came
  // before the one that delivered it (the engine's record count, ENC-1839, as
  // far as the computer sees it).
  //
  // ENC-1893: the entries are one contiguous array, so a tick's window is a
  // pointer and a length, read in place by the TA suite at the entries' own
  // stride (no per-trade copy, no deque indexing). Dropping from the front
  // only moves a head offset; the dropped prefix is erased once it is at least
  // as long as what is kept, so a drop is O(1) amortised.
  class KeptTicks {
  public:
    std::size_t size() const { return _t.size() - _h; }
    bool empty() const { return size() == 0; }
    std::int64_t timeNs(std::size_t i) const { return _t[_h + i]; }
    std::uint64_t call(std::size_t i) const { return _c[_h + i]; }
    const TickEntry& entry(std::size_t i) const { return _e[_h + i]; }
    const TickEntry* entries() const { return _e.data() + _h; }
    std::int64_t backTimeNs() const { return _t.back(); }
    // The first tick after `t` / at or after `t`.
    std::size_t upperBound(std::int64_t t) const {
      return static_cast<std::size_t>(
          std::upper_bound(_t.begin() + static_cast<std::ptrdiff_t>(_h), _t.end(), t) -
          (_t.begin() + static_cast<std::ptrdiff_t>(_h)));
    }
    std::size_t lowerBound(std::int64_t t) const {
      return static_cast<std::size_t>(
          std::lower_bound(_t.begin() + static_cast<std::ptrdiff_t>(_h), _t.end(), t) -
          (_t.begin() + static_cast<std::ptrdiff_t>(_h)));
    }
    void insert(std::size_t i, std::int64_t t, const TickEntry& e, std::uint64_t c) {
      const auto at = static_cast<std::ptrdiff_t>(_h + i);
      _t.insert(_t.begin() + at, t);
      _e.insert(_e.begin() + at, e);
      _c.insert(_c.begin() + at, c);
    }
    void erase(std::size_t i, std::size_t count) {
      const auto a = static_cast<std::ptrdiff_t>(_h + i);
      const auto b = a + static_cast<std::ptrdiff_t>(count);
      _t.erase(_t.begin() + a, _t.begin() + b);
      _e.erase(_e.begin() + a, _e.begin() + b);
      _c.erase(_c.begin() + a, _c.begin() + b);
    }
    void popFront() {
      ++_h;
      if (_h * 2 >= _t.size()) {
        erase0(_h - 1);
        _h = 0;
      }
    }
  private:
    void erase0(std::size_t count) {
      const auto b = static_cast<std::ptrdiff_t>(count);
      _t.erase(_t.begin(), _t.begin() + b);
      _e.erase(_e.begin(), _e.begin() + b);
      _c.erase(_c.begin(), _c.begin() + b);
    }
    std::vector<std::int64_t>  _t;
    std::vector<TickEntry>     _e;
    std::vector<std::uint64_t> _c;
    std::size_t                _h { 0 };   // dropped, not yet erased
  };

  // One symbol's ticks in event-time order. compute() may be entered
  // concurrently (IEventComputer's contract): `mx` is held across the store
  // writes too, so one symbol's versions land in order.
  struct SymbolState {
    std::mutex                      mx;
    KeptTicks                       kept;
    std::size_t                     times { 0 };     // distinct event times in `kept`
    std::size_t                     dropped { 0 };   // ticks dropped from the front
    std::int64_t                    droppedMaxNs { std::numeric_limits<std::int64_t>::min() };
    std::unordered_set<std::string> written;         // keys ever written
    std::vector<char>               writtenSlot;     // ENC-1893: per slot, its key is in `written`
    // The merged retention of this symbol's declared lookbacks, re-read only
    // when the store's lookback generation moves (floors are read live).
    const AtomicStore*              retStore { nullptr };
    std::uint64_t                   retGen { 0 };
    AsOfRetention                   retention {};
    std::vector<char>               want;            // per TASlots slot: read now
    bool                            anyWanted { false };
    // ENC-1905: the engine's read-interest generation `want` was derived at,
    // and the store and dispatcher it was derived from (null: not yet).
    std::uint64_t                   wantGen { 0 };
    const AtomicStore*              wantStore { nullptr };
    const Dispatcher*               wantDisp { nullptr };
    // ENC-1921: calls for this symbol so far (priced or not, once admitted),
    // and whether a tick ever arrived before the newest kept time (late).
    std::uint64_t                   calls { 0 };
    std::uint64_t                   lastPricedCall { 0 };   // the newest priced call's index
    bool                            lateSeen { false };
  };

  // One flag per `_slots` slot: read by a Listener, a declared pull read or a
  // lookback (`ComputeContext::isRead`). Load the generation BEFORE calling.
  void readMask(const std::string& symbol, const engine::ComputeContext& ctx,
                std::vector<char>& want) const;

  // The outputs in `want` (default `s.want`) for the tick at `i`, or false
  // when its window needs a dropped tick (not known). With `slots`, each
  // output's `_slots` slot, in the same order (ENC-1893).
  bool resultsAt(const SymbolState& s, std::size_t i,
                 std::vector<std::pair<std::string, ArgType>>& out,
                 std::vector<std::size_t>* slots = nullptr) const {
    return resultsAt(s, i, out, s.want, slots);
  }
  bool resultsAt(const SymbolState& s, std::size_t i,
                 std::vector<std::pair<std::string, ArgType>>& out,
                 const std::vector<char>& want,
                 std::vector<std::size_t>* slots = nullptr) const;

  // ENC-1921: the symbol's state, or null when it was never admitted.
  SymbolState* findSymbol(const std::string& symbol) const;

  // ENC-1893: add `key` to `s.written` (and its slots to `s.writtenSlot`).
  void markWritten(SymbolState& s, const std::string& key) const;

  // The outputs selected by `want` over one window (oldest first, `n` ticks
  // from `window`), with each one's slot when `slots` is given.
  std::vector<std::pair<std::string, ArgType>>
  outputsOver(const TickEntry* window, std::size_t n, const std::vector<char>& want,
              std::vector<std::size_t>* slots = nullptr) const;

  market::MarketConfig                               _ta;
  market::TASlots                                    _slots;
  market::MarketFieldMap                             _fieldMap;
  std::unordered_map<std::string, std::unique_ptr<SymbolState>> _symbols;
  std::unordered_set<std::string>                    _skipFields;
  mutable std::shared_mutex                          _histMutex;   // guards _symbols
  std::size_t                                        _maxHistory;
  std::size_t                                        _maxSymbols;
  // ENC-1921: per `_slots` slot, its declared warm-up (`tickOutputWarmups`).
  std::vector<std::uint64_t>                         _slotWarmup;
  // ENC-1893: per `_slots` slot, whether its output is pushed to Listeners
  // (with TA on, raw and FunctionMap names are not: `_skipFields`).
  std::vector<char>                                  _slotPushed;
};

} // namespace krn
