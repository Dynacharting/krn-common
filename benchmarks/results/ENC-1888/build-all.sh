#!/usr/bin/env bash
# ENC-1888: Release-build bench_itch_replay at each commit (source exported
# with git archive, bench + glue overlaid). Logs per commit.
set -u
E=/home/ndrandal/encultured-workspace/trees/chart-fill-history-regions-computed-by-k/_ENC-1888
export TMPDIR="$E/tmp"
for c in d405b8f 7febb53 c71798b; do
  cmake -S "$E/src-$c" -B "$E/build-$c" -DCMAKE_BUILD_TYPE=Release \
    -DKRN_COMMON_BUILD_BENCHMARKS=ON -DKRN_COMMON_BUILD_TESTS=OFF \
    > "$E/configure-$c.log" 2>&1 || { echo "$c configure FAILED"; continue; }
  cmake --build "$E/build-$c" -j8 --target bench_itch_replay \
    > "$E/build-$c.log" 2>&1 || { echo "$c build FAILED"; continue; }
  echo "$c built"
done
