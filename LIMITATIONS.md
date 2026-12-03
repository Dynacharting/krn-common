# krn-common — known limitations

Each entry: what is limited, how it shows, what guards it, and what lifts it.

## KC-L-1921 — a split child built by the market computer's own push misses its first read

**What.** `MarketTickComputer` answers a late-declared read (`onLateRead`,
ENC-1921; krn ENC-1920): when a reader of a TA output appears after the
symbol's trades started flowing, the output is written for it before its first
read, bit for bit what reading it all along would have written, or cold. That
holds whenever krn calls the hook before the reader reads.

krn does not, for a reader built *inside a computer's own push*. A
`GroupSplit`/`SymbolSplit` headed on a TA key (`sma_5`, `macd_line`, …) builds
its child while the computer pushes that key. krn defers the answer for a read
declared there until after the computer loops (so a computer is never
re-entered mid-compute), and a pulled child (`AtomicAccessor`) has already read
by then. The computer's re-check after each push covers later *pushed* keys
(a `Listener` child) but cannot reach a pull that already happened.

**How it shows.** 120 trades, `taHistoryMax` 40,
`{field: sma_5, GroupSplit {AtomicAccessor sma_20}}`: 118 values when the tree
is the only reader of `sma_20`, 119 when every output, or another request,
reads it from the start. Output depends on co-tenancy.

**Guard.** `market.tick` does not declare `FillDeclaration::answersLateReads`,
so krn's fill walk refuses every tree whose lazily built node reads one of its
outputs, this shape included (`MarketTALateRead.TheFillStillRefusesALazyChild…`).
Refused, never approximated. Live is unaffected beyond the one missed read.

**Lifts when.** krn ENC-1931 answers (or refuses at the walk) a reader built
inside a computer's push. Then declare `answeringLateReads()` on `market.tick`
(`MarketConnector.cpp`) and test the sma_5-headed shape for an exact match.
