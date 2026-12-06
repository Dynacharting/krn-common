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
// RE-FIRES. A bucket handed out again (BucketTime re-fires it for a
// straggler) is re-emitted, and every level it emitted before and no longer
// has is withdrawn with a ZERO-SIZE record at that (time, price): the newer
// view of that key (D-g). A fill, which has no stragglers, never emits one, so
// live equals fill with an empty level and a zero-size level read as the same
// thing (both are no depth on the heat map). The node remembers each bucket's
// levels back to its clock's floor (ENC-1871).
//
// RULED (manager, 2026-12-02, on ENC-1907): a zero-size record MEANS "no
// level", a withdrawal. A fill may omit such cells. Live is compared with a
// fill on the MERGED VIEW STATE (per key, the newest view wins), where a zero
// cell equals an empty one, so a consumer that compares or renders treats
// zero size as empty.
//
// WHEN THE BOOK IS READ. With an as-of clock AND a provider that answers as of
// a time (`AtomicProviderRegistry::hasAsOf("ob")`), the book is read when the
// bucket is HANDED OUT, once, not at each of the clock's re-binds of its open
// bucket (one per tick): the answer as of the bucket's last event does not
// depend on when it is asked. So the read runs on the delivering thread, and
// the `ob` provider's as-of read must be safe off the ingress thread.
// Otherwise it reads at the clock, like AtomicAccessor: a newest-state read
// deferred to hand-out would be the next bucket's book (look-ahead).
//
// EXACT WHATEVER THE DELIVERY TIMING (ENC-1909). When the book behind `ob`
// keeps as-of history (the connector's always does), the read at hand-out is
// PINNED at the bind: the bind, on the clock's thread, takes the book's
// journal position (`OrderBookManager::asOfKnownMark`, one locked read), and
// the delivery reads as of the bucket's last event AS KNOWN THERE
// (`PinnedBookRead`), with every change that arrived since taken back out. So
// a book change landing between a bucket's close and its delivery on a pool
// worker never decides what the bucket shows. The ladder is built once per
// delivered sample, at `levels` deep, and every key is read off it.
// A change at or before a time already bound is announced by the book
// (`subscribeAsOfChanges`) and passed to the clock's watcher, as the store
// passes a late write (krn ENC-1869): the clock re-samples every kept bar
// whose last event is at or after it, pinned again (now knowing it), and
// re-takes the open bar's sample; the re-sent bars ride its next value. So
// a late book change reaches its bars as the event-time-ordered fill reads
// them, and the records are a function of the input order alone.
//
// KNOWN LIMITS:
//   * a re-sent bar rides the clock's NEXT value: a late book change after
//     the clock's last value reaches its bars only when another arrives.
//   * a book that keeps no as-of history (or an `ob` provider other than the
//     connector's, e.g. a test's) is read through `ob` at hand-out, unpinned:
//     krn's provider limit (AtomicProviderRegistry.hpp) applies there — a
//     book change at a past time re-fires no bucket by itself, and one that
//     lands between a bucket's close and its delivery is included or not
//     depending on timing.
//   * a delivery that runs later than the book's history (its retention, in
//     event time) reads nothing: the pin can no longer be answered.
//   * the tick is not pinned: the price conversion and the declared-tick
//     check read the symbol's tick at delivery. ITCH sets it once, on the
//     symbol's first message, so only a bucket bound before that message and
//     delivered after it can differ by timing.
//   * pinned, the node reads the connector's book directly, not through the
//     `ob` registry entry (the same book, the connector's own provider).
//   * the clock's lookback is not passed on to the provider: the `ob` provider
//     keeps its own as-of history (ENC-1894), as for AtomicAccessor.
//   * unpinned, a sample is 1 + 4 x levels provider reads, each capturing up
//     to that level of the book: quadratic in `levels`, once per handed-out
//     bucket (pinned, one ladder build).
//   * NaN from the provider ends a side; a provider that throws mid-ladder
//     (caught as NaN by ob::Provider) therefore truncates it.
//   * a re-fire whose as-of read is not answered (older than the provider
//     keeps) emits nothing, so the bucket's earlier records stand. The
//     provider must keep at least the clock's lateness (ENC-1894).
//   * withdrawals rely on reaching the consumer: a `Filter` after the depth
//     that drops zero sizes brings stale cells back.
//   * one node read by two clocks (a `Let` binding behind two `Ref`s with
//     different periods) shares its per-bucket memory between them.

#pragma once

#include <atomic>
#include <cstdint>
#include <functional>
#include <memory>
#include <mutex>
#include <map>
#include <optional>
#include <set>
#include <utility>
#include <string>
#include <vector>

#include "krn/nodes/INode.hpp"

namespace krn {
class OrderBookManager;
}

namespace krn::market {

// Always held by shared_ptr (its closures keep it alive).
class BookDepth final : public INode, public std::enable_shared_from_this<BookDepth> {
public:
  static constexpr const char* kType          = "BookDepth";
  static constexpr int         kDefaultLevels = 50;
  static constexpr int         kMaxLevels     = 1000;
  // With no clock floor, how many buckets' levels are remembered.
  static constexpr std::size_t kMaxKeptBuckets = 4096;

  // price index (price / tick) -> (bid size, ask size)
  using Ladder = std::map<std::int64_t, std::pair<double, double>>;

  // Reads one `ob.*` key of `symbol`, as of `asOfNs` when > 0 (the provider's
  // as-of resolve), else its latest state. nullopt = not answered.
  using Reader = std::function<std::optional<double>(
      const std::string& symbol, const std::string& key, std::int64_t asOfNs)>;

  // ENC-1909: takes the book's state as known NOW (on the clock's thread, at
  // the bind) and returns a reader that answers as of a time as known then,
  // whenever and wherever it runs. Called once per bind; the reader is used
  // by one delivery, on one thread.
  using Pin = std::function<Reader(const std::string& symbol)>;

  // The reader defaults to `AtomicProviderRegistry` (tryResolve /
  // tryResolveAsOf). `books` may be null: then only the grid is checked.
  // With no reader given and `books` keeping as-of history, an as-of clock's
  // reads are PINNED to `books` (ENC-1909: PinnedBookRead), and a book change
  // at or before a time already bound re-samples through the clock's
  // watcher. `pin`, when given, replaces that pin (tests).
  BookDepth(std::string symbol, double tick, int levels,
            std::shared_ptr<const OrderBookManager> books,
            std::shared_ptr<INode> downstream, Reader reader = {},
            std::function<bool()> readsAsOf = {}, Pin pin = {});
  ~BookDepth() override;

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
  // The book's best levels as of `asOfNs` (0: latest), or nullopt when the
  // book then is unknown or the sample is refused.
  std::optional<Ladder> sample(std::int64_t asOfNs, const Reader& read);
  // Emits `ladder` for the clock's bucket, withdrawing what it no longer has.
  void deliver(const StreamValue& clock, const Ladder& ladder);
  // ENC-1909: drop every book-change subscription (idempotent).
  void unsubscribe() noexcept;

  std::string symbol_;
  double      tick_;
  int         levels_;
  std::shared_ptr<const OrderBookManager> books_;
  Reader      reader_;
  std::function<bool()> readsAsOf_;   // the reader answers as of a time
  Pin         pin_;                   // ENC-1909; empty: reads at hand-out
  // ENC-1909: the newest event time a pinned sample was bound as of. A book
  // change at or before it may move a bound sample.
  std::atomic<std::int64_t> newestBoundNs_{0};
  std::vector<std::uint64_t> subs_;   // book-change subscriptions; under mx_
  std::atomic<bool> stopping_{false};
  std::atomic<bool> asOf_{false};
  std::atomic<bool> warned_{false};
  std::atomic<std::uint64_t> refused_{0};
  mutable std::mutex mx_;
  std::shared_ptr<INode> downstream_;                 // under mx_
  std::shared_ptr<const AsOfFloor> floor_;            // under mx_
  std::map<std::int64_t, std::set<std::int64_t>> emitted_;   // bucket -> levels; under mx_
};

// Registers the `BookDepth` node type, its key flow and its fill declaration
// (first wins, like every node type). `books` returns the book manager a node
// built now checks its tick against (the most recently registered connector's).
void registerBookDepthNode(std::function<std::shared_ptr<const OrderBookManager>()> books);

} // namespace krn::market
