#!/usr/bin/env bash
# ENC-1893: Release bench_itch_replay at main (1e88f3f, ENC-1893's bench file
# overlaid so it can declare every read) and at this branch's merge (41d8f61).
# The pre-ENC-1886 builds are ENC-1888's own binaries, reused unchanged.
set -u
E=/home/ndrandal/encultured-workspace/trees/chart-fill-history-regions-computed-by-k/_ENC-1893
W=/home/ndrandal/encultured-workspace/trees/chart-fill-history-regions-computed-by-k/ENC-1893-krn-common
export TMPDIR="$E/tmp"
for c in 1e88f3f 41d8f61; do
  rm -rf "$E/src-$c"; mkdir -p "$E/src-$c"
  git -C "$W" archive "$c" | tar -x -C "$E/src-$c"
  cp "$W/benchmarks/ItchReplayBench.cpp" "$E/src-$c/benchmarks/ItchReplayBench.cpp"
  cmake -S "$E/src-$c" -B "$E/build-$c" -DCMAKE_BUILD_TYPE=Release \
    -DKRN_COMMON_BUILD_BENCHMARKS=ON -DKRN_COMMON_BUILD_TESTS=OFF \
    > "$E/configure-$c.log" 2>&1 || { echo "$c configure FAILED"; continue; }
  cmake --build "$E/build-$c" -j8 --target bench_itch_replay \
    > "$E/build-$c.log" 2>&1 || { echo "$c build FAILED"; continue; }
  echo "$c built"
done
