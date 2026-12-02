// ENC-1907 — book depth keyed by (time, price level), for a depth heat map.
// Chart-fill SPEC specs/2026-12-01-chart-fill/SPEC.md: keyed outputs (D-k, the
// (H) sanity case: `time` + `price`, grid = tick), D-u (the book is rebuilt
// from raw MBO), §5 heat map. Rulings on ENC-1907 (manager, 2026-12-02): price
// in the symbol's units with the tick a declared node parameter, the base in
// the view manifest (Nick, 15:16Z), the best N levels per side (default 50),
// each record carrying bid and ask size, sampled at the end of each bucket.
//
// THE NODE. `BookDepth` is a pull node, the child of a `BucketTime`:
//
//   {"type":"BucketTime","ms":60000,
//    "child":{"type":"BookDepth","tick":0.01,"levels":50}}
//
// At each pulse (one per event-time bucket that had data, sampled as of its
// last event) it reads the best `levels` levels of each side of the symbol's
// book through the `ob` provider (`ob.level.<side>.<n>.price|size`), AS OF the
// pulse's event time when the clock declared a lookback (it does: `BucketTime`
// always does to a pull child), and emits one value per price level, in
// ascending price order:
//
//   value   Record{ bidSize, askSize }   (0 for the side with no level there)
//   keys    time  — the pulse's bucket (`bucketStartMs`, BucketTime's key)
//           price — FLOAT64, ORDERED, grid = `tick`, FULL form: n * tick
//
// The `price` key is declared through a key flow: it adds `price` to the
// event-time key arriving from the clock, so the clock's own declaration owns
// `time` and no grid is repeated here. A tree with no event-time key above the
// node (a bare Listener, an `Interval`) is refused at build.
//
// THE TICK IS DECLARED, NOT INFERRED, AND CHECKED AGAINST THE DATA:
//   * at build, a tick the data already set for the symbol (a TickSize event,
//     `OrderBookManager::dataTickSize`) that differs from the declared one
//     refuses the build;
//   * at every sample, the same check, and every level's price must lie on
//     the declared grid. Either failing drops the WHOLE sample (no partial
//     ladder) and logs once: refused, never approximated.
// Known data gap: krn-data's Databento L1 carries no TickSize rows
// (RecordAdapter's known limit), so on a fill only the grid check can see the
// data's tick; the ITCH live path sets 0.01 per symbol.
//
// FILL. Replayable with no history of its own; it reads `ob.*`, so the walk
// holds it to the `ob` provider's declaration, warm-up (`book.warmupHours`) and
// L1 source (`mbo`). It is fillable exactly when the provider is — which needs
// the provider's as-of lookup (ENC-1894; krn ENC-1892 refuses a provider
// declared fillable without one). Each value carries its clock's warm bit.
//
// KNOWN LIMITS:
//   * a bucket re-fired for a straggler is re-emitted level by level; a level
//     present in the first emission and gone from the re-fire keeps its old
//     record at that (time, price) on a consumer that merges per key. A fill,
//     which has no stragglers, never emits it.
//   * krn's provider limit (AtomicProviderRegistry.hpp): a book change at a
//     past time re-fires no bucket by itself; a bucket re-reads the book only
//     when it is re-fired for another reason (its clock's straggler). Book
//     events and trades share one MBO stream, so a late book event is as rare
//     as a late trade.
//   * one read per level and attribute (4 x levels provider reads a sample).

#pragma once

#include <atomic>
#include <cstdint>
#include <functional>
#include <memory>
#include <mutex>
#include <optional>
#include <string>

#include "krn/nodes/INode.hpp"

namespace krn {
class OrderBookManager;
}

namespace krn::market {

class BookDepth final : public INode {
public:
  static constexpr const char* kType          = "BookDepth";
  static constexpr int         kDefaultLevels = 50;
  static constexpr int         kMaxLevels     = 1000;

  // Reads one `ob.*` key of `symbol`, as of `asOfNs` when > 0 (the provider's
  // as-of resolve), else its latest state. nullopt = not answered.
  using Reader = std::function<std::optional<double>(
      const std::string& symbol, const std::string& key, std::int64_t asOfNs)>;

  // The reader defaults to `AtomicProviderRegistry` (tryResolve /
  // tryResolveAsOf). `books` may be null: then only the grid is checked.
  BookDepth(std::string symbol, double tick, int levels,
            std::shared_ptr<const OrderBookManager> books,
            std::shared_ptr<INode> downstream, Reader reader = {});

  void onValue(const StreamValue& sv) override;
  void shutdown() noexcept override;

  bool samplesAtClock() const noexcept override { return true; }
  std::function<void()> bindAtClock(const StreamValue& clock) override;
  // The book's history is the provider's (ENC-1894); the node only learns
  // that its clock samples as of a time.
  void declareAsOfLookback(const AsOfDemand& demand) override;

  // Counters, for tests and diagnostics.
  std::uint64_t refusedSamples() const noexcept {
    return refused_.load(std::memory_order_relaxed);
  }

  // Throws std::runtime_error when `tick` disagrees with the tick the data set
  // for `symbol` in `books` (none set: no disagreement).
  static void checkDataTick(const OrderBookManager* books, const std::string& symbol,
                            double tick);

private:
  void refuse(const char* what, const std::string& detail);

  std::string symbol_;
  double      tick_;
  int         levels_;
  std::shared_ptr<const OrderBookManager> books_;
  Reader      reader_;
  std::atomic<bool> stopping_{false};
  std::atomic<bool> asOf_{false};
  std::atomic<bool> warned_{false};
  std::atomic<std::uint64_t> refused_{0};
  mutable std::mutex mx_;
  std::shared_ptr<INode> downstream_;
};

// Registers the `BookDepth` node type, its key flow and its fill declaration
// (first wins, like every node type). `books` returns the book manager a node
// built now checks its tick against (the most recently registered connector's).
void registerBookDepthNode(std::function<std::shared_ptr<const OrderBookManager>()> books);

} // namespace krn::market
