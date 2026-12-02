#!/usr/bin/env bash
# ENC-1888 profiling builds: Release + gprof instrumentation (-pg), same sources.
set -u
E=/home/ndrandal/encultured-workspace/trees/chart-fill-history-regions-computed-by-k/_ENC-1888
export TMPDIR="$E/tmp"
for c in 7febb53 c71798b; do
  cmake -S "$E/src-$c" -B "$E/buildpg-$c" -DCMAKE_BUILD_TYPE=Release \
    -DKRN_COMMON_BUILD_BENCHMARKS=ON -DKRN_COMMON_BUILD_TESTS=OFF \
    -DCMAKE_CXX_FLAGS="-pg -fno-omit-frame-pointer" -DCMAKE_EXE_LINKER_FLAGS="-pg" \
    > "$E/configurepg-$c.log" 2>&1 || { echo "$c configure FAILED"; continue; }
  cmake --build "$E/buildpg-$c" -j8 --target bench_itch_replay \
    > "$E/buildpg-$c.log" 2>&1 || { echo "$c build FAILED"; continue; }
  echo "$c built"
done
