# ENC-1893: the as-of TA write path, back to the pre-ENC-1886 cost (Release)

ENC-1888 measured the market TA computer's as-of writes (ENC-1886) at 1.499×
the per-tick cost of the path before it, and named two hot spots: building
each tick's window (with the EMA helper no longer inlined), and a per-key
version table rebuilt every tick. ENC-1893 removes both without changing a
value. Acceptance: within 1.15× of the pre-ENC-1886 path, by ENC-1888's
method.

## Result

| build | what | median ticks/s | p10 | p90 | median ns/tick | vs `41d8f61` |
|---|---|---:|---:|---:|---:|---:|
| `d405b8f` | ENC-1888's "before" (pre-ENC-1886) | 45 652.8 | 45 466.4 | 45 797.5 | 21 905 | **1.011×** |
| `7febb53` | ENC-1886's direct parent | 45 932.3 | 45 599.2 | 46 082.8 | 21 771 | **1.017×** |
| `1e88f3f` | main, every output read | 25 115.7 | 24 842.5 | 25 241.3 | 39 816 | 0.556× |
| `41d8f61` | this branch merged with main, every output read | 45 168.4 | 44 799.2 | 45 398.3 | 22 139 | 1.000× |

- **The as-of path now costs 1.011× the pre-ENC-1886 path** (`d405b8f`), and
  1.017× its direct parent. Per round, `d405b8f` over `41d8f61`: 1.010, 1.008,
  1.018. `7febb53` over `41d8f61`: 1.014, 1.017, 1.021. The bar was 1.15×.
- **Main is 1.80× this branch on the same work.** It sits above ENC-1888's
  `c71798b` (30.3 k ticks/s) because ENC-1896 to ENC-1921 added work on the same
  path (read selection, per-field warm-up, late reads). This change removes that
  added cost as well.
- **Every build computed the same values.** All 120 timed runs report 118 416
  ticks from 793 847 frames over 30 symbols. The final-store fingerprint is
  identical in every run of every build: 240 values, sum `-53242.257911881745`,
  the same figure ENC-1888 recorded.

## What changed

- **The window.** The computer keeps its ticks in one contiguous array of
  entries (a struct of arrays: times, entries, call counts). It drops from the
  front by moving a head offset, and erases the dropped prefix once that prefix
  is as long as what is kept. A tick's window is a pointer and a length, which
  the TA suite reads in place. The suite has one instantiation, on that span.
  There is no per-tick copy and no deque indexing.
- **The EMAs.** The configured EMA periods run as interleaved chains in one pass
  over the window. Each chain performs `ema`'s operations in `ema`'s order, so
  each value has the same bits. Up to 8 chains run at once; any further periods
  fall back to one pass each.
- **The per-key table.** An in-order tick (one version time) writes one version
  per key straight from the suite's output, in the suite's order. The table path
  remains for:
  - late ticks (several version times);
  - a config that repeats a key;
  - a read key that was written earlier at that time and is now absent, which
    the table path removes.

  Which keys were ever written, and which outputs are pushed, are now flags per
  output slot instead of string lookups per tick.
- **The pushed tick's window.** It is copied only when some output is not
  computed. Only then can a push that builds a new reader inline widen the
  outputs. When every output is read, which is the benchmark's case, nothing is
  copied.

## How it was measured

ENC-1888's method, unchanged except for the read declaration
(`ENC-1888-itch-replay.md`, *How it was measured*):

- **Capture.** The same file:
  `_ENC-1888/feed-b7ce5df-600s.ndjson`, sha256 `5fc66da7…ce1e`.
- **Config.** The same conf (`c71798b`'s `conf/krn.conf`).
- **Runs.** 3 gated rounds of 10 runs after 2 warm-up runs, with the build
  order rotated per round.
- **Gate.** The shared bench lock and the load gate: 1-minute load below 2.5
  and 5-minute load below 4.
- **Build flags.** Release: `-O3 -march=x86-64-v2` and LTO on
  `krn_connector_market`, LTO on the bench. GCC 16.2.1, the same machine.

**Reads.** Since ENC-1896 the computer computes only what something reads, and
the bench declares no read. On main it therefore computes no TA at all, and its
fingerprint covers 60 values, not 240. `bench_itch_replay` now takes
`[reads=none|all]`. With `all`, it declares a pull read of every key the
computer writes, for every symbol in the capture, before the replay. That is the
work the pre-ENC-1886 builds always did, and it reproduces their fingerprint.

**Builds.**

- `d405b8f` and `7febb53` are ENC-1888's own binaries, reused unchanged. Their
  bench ignores the extra argument and computes everything.
- `1e88f3f` (main, with ENC-1909) and `41d8f61` (this branch merged with it)
  were exported with `git archive`, with this branch's bench file overlaid on
  main (`ENC-1893/build-all.sh`). Both configure logs printed the krn pin
  `074b0e5…` with the fetched HEAD equal to it.

**Gate.**

- The gate was closed for about 16 minutes before round 1 (from about
  15:20 to 15:36:51, −05:00), while the 1-minute load fell from 18.9 to 0.07 and
  the 5-minute load to 3.96.
- Every invocation then started with the 1-minute load between 0.07 and 1.33
  and the 5-minute load between 1.87 and 3.96 (`ENC-1893/raw/gate.log`).

## Value equality, beyond the fingerprint

- **Tests (`tests/market/MarketTAHotPathTest.cpp`).** Each check is against the
  pre-change suite (`LegacyTASuite.hpp`), bit for bit:
  - more EMA periods than chains, including repeated, invalid and
    longer-than-window periods;
  - every in-order tick's outputs, with and without a lookback, across many
    compactions;
  - stragglers under a narrow lookback across compactions, for every version a
    reader can still ask about;
  - a key removed at a time it was written earlier;
  - a push that builds a reader inline, which widens the same trade.

  The late-tick tests (`MarketAsOfLateTick.*`) and the read-selection and
  late-read tests still pass unchanged.
- **Falsified.** Each of these mutations fails tests:
  - the EMA chain mapping;
  - entries out of step with times after compaction;
  - the in-order path writing one key only;
  - the window never copied;
  - the absent-key fallback disabled.

  One more mutation, compaction hiding the oldest kept tick, passes. It is
  benign: no window that is ever recomputed reads that tick.
- **Independent review.** A differential harness compared every write
  (`setVersions` and `setAt` bit for bit, removals, version order), every
  listener push and every `onLateRead` answer of `93e6867` against this change.
  It covered 300 seeded scenarios:
  - random SMA/EMA lists, including more than 8 EMAs;
  - `taEnabled=false`;
  - `H` from 1 to 20 and small version caps;
  - late, tied and untimed ticks, and ticks with no price;
  - reads appearing mid-stream, inline splitters, and direct late reads.

  The output was byte-identical in Debug and in the default Release build.

**Known limit: `-DKRN_NATIVE_ARCH=ON`.** That opt-in build adds
`-march=native`, which turns on FMA, so GCC may contract multiply-adds, and
where it does depends on inlining. Under it, the reviewer saw last-bit
differences in `bollinger_*`, `vwap` and `volatility_rank` between the old and
new computer. None of those formulas changed. The pre-change build was already
not self-consistent there: its own `SelectedSuiteIsTheFullSuiteBitForBit` and
`FullSuiteIsThePreChangeSuite` fail under native. The shipped flags
(`x86-64-v2`, no FMA) are exact.

## Files

- `ENC-1893/raw/<build>-r<round>.log`: the bench's own lines from each timed
  invocation. `full-logs.sha256` holds the hashes of the unfiltered logs, which
  are kept in the evidence directory `trees/…/_ENC-1893/full/`.
- `ENC-1893/raw/gate.log`: the lock and gate log.
- `summarize_itch_replay.py ENC-1893/raw d405b8f 7febb53 1e88f3f 41d8f61`
  regenerates the table above.
- `ENC-1893/build-all.sh` and `ENC-1893/run-gated.sh`: the exact build and run
  commands, with absolute evidence-directory paths.
