# ENC-1888: per-tick cost of the live ITCH path, before and after ENC-1886 (Release)

ENC-1886 (krn-common #32, `c71798b`) made the market TA computer write as of
event time. The ticket asked whether that costs too much per tick in a Release
build. This file holds the numbers, how they were taken, and where the time goes.

## Result

Throughput is ticks per second through the whole live ITCH path, over one
recorded feed replay. Each commit has 30 timed runs: 3 gated rounds of 10 runs,
after 2 warm-up runs per round.

| commit | krn pin | role | median ticks/s | p10 | p90 | median ns/tick | slowdown of c71798b |
|---|---|---|---:|---:|---:|---:|---:|
| `d405b8f` | `a15af81` | the ticket's "before" | 45 372.0 | 43 651.4 | 45 809.5 | 22 040 | **1.499×** |
| `7febb53` | `70efc8a` | ENC-1886's direct parent | 44 094.2 | 42 824.5 | 45 753.4 | 22 679 | **1.457×** |
| `c71798b` | `b8a3724` | after ENC-1886 | 30 265.8 | 28 943.0 | 30 603.2 | 33 041 | 1.000× |

- **The cost rose by about 10–11 µs per tick, from about 22 µs to about 33 µs.**
  That is 1.50× against `d405b8f`, and 1.46× against `7febb53`, the commit
  just before ENC-1886.
- **The slowdown is the same in every round.** Round medians of `d405b8f` over
  `c71798b` were 1.506, 1.501 and 1.491. For `7febb53` over `c71798b` they were
  1.492, 1.453 and 1.496.
- **Every build computed the same values.** All 90 runs report 118 416 ticks
  from 793 847 frames over 30 symbols. The fingerprint of the final store is
  identical in every run of every build: 240 values, sum `-53242.257911881745`.
  So the three builds timed the same work.
- **The live feed is far below this capacity.** The replay carries 197 ticks/s
  (118 416 ticks in 600 s), about 1/150 of the post-ENC-1886 rate. The ticket's
  2× figure was a Debug measurement. In Release, with steady-state 1000-tick
  windows, the slowdown is about 1.5×.

The two "before" commits are within 3% of each other, so the krn pin moves
between them (`a15af81` → `70efc8a`) are not the cost. The cost is ENC-1886.

**Why two "before" commits.** The ticket calls `d405b8f` "the pin before
ENC-1886". But `c71798b`'s parent is `7febb53` (ENC-1878, pin `70efc8a`), and
`d405b8f` is two commits earlier. Both were measured. `d405b8f` answers the
ticket as written. `7febb53` isolates ENC-1886 itself.

## Where the time goes (the slowdown is at the 1.5× line, so it was profiled)

**Method.** A gprof profile (`-pg`) of `7febb53` and `c71798b`: Release, the
same sources, 3 runs each, under the same lock and gate. Instrumented ticks/s
were 37 548 before and 24 489 after, so the same ratio (1.53×). The seconds
below are gprof's, summed over the 355 248 `MarketTickComputer::compute` calls
(3 × 118 416).

`compute`, including everything it calls, took 4.54 s before and 7.19 s after,
2.65 s more (7.5 µs per tick under instrumentation). That growth splits into
these hot spots, largest first:

1. **Building the window and running the TA suite: +1.75 s, about two-thirds
   of the growth.**
   - Before, this was `computeAllAtomicValues`' own time (3.63 s) plus copying
     the history with `vector::assign` from the `deque` (0.38 s), 4.01 s in
     all. Its 0.27 s store write is counted under hot spot 3.
   - After, it is `MarketTickComputer::resultsAt` (4.46 s) plus the EMA helper
     (1.23 s), 5.76 s in all, with no store write inside.
   - The TA arithmetic did not change (`git diff 7febb53 c71798b`). What did:
     - `resultsAt` builds the window with one `push_back` per element, copying
       `kept[j].entry` out of a `deque<KeptTick>` into a new vector on every
       tick. That is up to 1000 elements of 40 bytes, read at a 48-byte stride.
     - With `computeTAValues` split out, the compiler no longer inlines the EMA
       helper: it is called 3 times per tick, once per `taEMA` period.
   - About the EMA helper's name: gprof prints it as
     `MarketTickComputer::eventType()`. gprof drops local (`t`) symbols and
     charges their samples to the global symbol before them. The 1.23 s at
     that name belongs to the next symbol in `nm -n`, which is
     `computeTAValues::{lambda(unsigned long)#2}`, the EMA lambda.
     `eventType()` itself is a 21-byte `string_view` return.
2. **Assembling the versions per key: +0.63 s, about a quarter.** `compute`
   fills an `unordered_map<string, Versions>` from scratch every tick. That is
   about 56 string hashes and inserts per tick:
   - `byKey.emplace`: 19.87 M calls, 0.31 s;
   - `byKey[key]`: 19.87 M calls, 0.18 s;
   - the string hash: 0.14 s.

   For an in-order tick this assembles exactly one version per key.
3. **Writing to the store: +0.07 s, about 3%.**
   - Before: `setBatchAt` (0.18 s, inside `computeAllAtomicValues`' 0.27 s
     children) plus `AtomicStore::set` for bid/ask/spread/timestamp (0.05 s).
   - After: `setDerivedAt` through `setVersions` (0.27 s) plus
     `ComputeContext::setAt` (0.12 s).
   - `AtomicStore::slotForWrite` ran 12 775 971 times in both builds.
   - So "about 25 store writes instead of one" is not where the cost is: the
     number of slot writes did not change, and the extra locking is a small
     part of the total.
4. **`compute`'s own time: +0.13 s** (0.15 s → 0.28 s). This is the insert
   into `kept`, two binary searches and the retention check.

The ITCH adapter, the JSON parse and the order book cost the same in both
builds (for example, `ItchAdapter::translate` ran 2 381 541 times in each).

**No optimisation is made here** (ticket scope). Hot spots 1 and 2 are the
follow-up's targets: reuse the window across ticks, or append in place in
order, and skip the per-key map for a single in-order version.

## How it was measured

**Path.** `benchmarks/ItchReplayBench.cpp` (`bench_itch_replay`) runs, per
frame, exactly what `WsFeedClient::handleMessage` runs below the socket:

- `ItchAdapter::translate`, then `IngressApplier::apply`;
- the order book, and `Dispatcher::onTick`;
- `MarketTickComputer`, then `AtomicStore`.

The store, thread pool and dispatcher are set up as krn's `Host` sets them up
(`setCaps`, `threadPoolSize`). The computer is the one the `market.tick` factory
builds. Both configs come from `conf/krn.conf` at `c71798b`, which has
`taHistoryMax = 1000` and is the same file at all three commits.

Each run builds a fresh engine and replays the whole capture once, in wire
order. So runs are identical and the replay never feeds a late tick. Only the
replay is timed. ticks/s is TickEvents dispatched divided by the replay's
wall-clock time, so each tick carries its share of the book work (6.7 frames
per tick here).

No lookback is declared, as in a server with no subscription, so the as-of
computer rewrites exactly one version per in-order tick. The adapter's INFO log
lines (about 6.6 k per run) are inside the timed region in every build. The
live server writes the same lines.

**Feed replay.**
- 600 s recorded by `ENC-1888/capture.mjs`, which sends the subscribe message
  `IFeedAdapter::subscribeMessage({"*"})` builds.
- Source: a local feed-simulator at master `b7ce5df` (`-seed 1888`), on
  2026-12-02.
- Size: 793 847 frames, 95 615 511 bytes, sha256
  `5fc66da7d8028294ca963e33345aa45e293e64713f4a690290e5b80f6e93ce1e`.
- The first frame is the dated `system_event` (`2026-12-02`, UTC), so every
  tick has an event time.
- Not committed (96 MB). Kept at
  `trees/chart-fill-history-regions-computed-by-k/_ENC-1888/feed-b7ce5df-600s.ndjson`.
- Why not the hosted feed (`wss://feed-sim.v3m.xyz/feed`): it is behind
  master and sends no dated `system_event`. Every tick from it would be
  untimed, which is a different path through the as-of computer, not the
  live design case. That path was not measured.

**Builds.**
- Each commit was exported with `git archive`. The only files overlaid were
  `benchmarks/ItchReplayBench.cpp`, `cmake/KrnCommonBenchmarks.cmake` and
  `cmake/KrnReleaseFlags.cmake`, all from this branch. The bench glue is
  otherwise identical at all three commits.
- Configure: `-DCMAKE_BUILD_TYPE=Release -DKRN_COMMON_BUILD_BENCHMARKS=ON
  -DKRN_COMMON_BUILD_TESTS=OFF`, built with `-j8` (`ENC-1888/build-all.sh`).
  Each configure log printed its pin with fetched HEAD equal to the pin.
- `krn_connector_market` gets the engine's `-O3 -march=x86-64-v2` and LTO, and
  the bench gets LTO, as `krn_server` does.
- Toolchain: GCC 16.2.1, CMake 4.3.0, kernel 7.3.4-200.fc44.
- Machine: AMD Ryzen 7 5800XT, 16 logical CPUs. Shared with other workers;
  hence the gate.

**Gate.**
- Every timed invocation (`ENC-1888/run-gated.sh`) ran holding
  `trees/gma-v3-data-layer-l1-clickhouse-gma-as-t/_bench.lock` (flock).
- It started only when `/proc/loadavg` read a 1-minute load below 2.5 and a
  5-minute load below 4, checked inside the lock. If the gate stayed shut for
  240 s, the lock was released for 60 s.
- Commit order rotated per round.
- ClickHouse memory caps were in force: `tools/stack.sh doctor` exited 0 and
  showed every cap binding.
- Loads at each start, from `ENC-1888/raw/gate.log`:

| round | commit | start (−05:00) | 1-min | 5-min | 15-min |
|---|---|---|---:|---:|---:|
| 1 | d405b8f | 03:04:31 | 1.27 | 3.65 | 8.16 |
| 1 | 7febb53 | 03:05:04 | 2.04 | 3.56 | 7.97 |
| 1 | c71798b | 03:05:37 | 1.96 | 3.40 | 7.77 |
| 2 | 7febb53 | 03:06:36 | 2.18 | 3.24 | 7.44 |
| 2 | c71798b | 03:07:08 | 1.65 | 2.99 | 7.20 |
| 2 | d405b8f | 03:07:55 | 1.72 | 2.83 | 6.95 |
| 3 | c71798b | 03:08:27 | 1.57 | 2.68 | 6.77 |
| 3 | d405b8f | 03:09:14 | 1.30 | 2.44 | 6.47 |
| 3 | 7febb53 | 03:09:45 | 1.31 | 2.33 | 6.30 |

The gate was shut from the first attempt (about 02:39) until 03:04:31, about
25 minutes. It was shut first by the 1-minute load (11.19 at the first
release) and last by the 5-minute load (1.45 / 4.19 at 03:03:31). The profile runs started at 2.35 / 3.66 and 2.44 / 3.64
(`ENC-1888/profile/gate.log`).

## Files

- `ENC-1888/raw/<commit>-r<round>.log`: the bench's own lines from each timed
  invocation (`run`, `summary`, `fingerprint`), with the adapter's INFO log
  lines filtered out. `full-logs.sha256` holds the hashes of the unfiltered
  logs, which are kept in the evidence directory.
- `ENC-1888/raw/gate.log`: lock and gate log for every invocation.
- `summarize_itch_replay.py ENC-1888/raw`: regenerates the table above from
  those logs.
- `ENC-1888/profile/`:
  - gprof flat-profile tops;
  - the call-graph blocks for the tick path;
  - instrumented summaries;
  - the gate log;
  - `full-gprof.sha256`.
- `ENC-1888/*.sh`, `capture.mjs`: the exact capture, build, run and profile
  commands. They use absolute evidence-directory paths.
