#!/usr/bin/env bash
# ENC-1888: gprof profile runs, under the shared bench lock and load gate.
set -u
E=/home/ndrandal/encultured-workspace/trees/chart-fill-history-regions-computed-by-k/_ENC-1888
LOCK=/home/ndrandal/encultured-workspace/trees/gma-v3-data-layer-l1-clickhouse-gma-as-t/_bench.lock
CAPTURE="$E/feed-b7ce5df-600s.ndjson"
CONF="$E/src-c71798b/conf/krn.conf"
OUT="$E/profile"
mkdir -p "$OUT"
for c in 7febb53 c71798b; do
  while :; do
    exec 9>"$LOCK"; flock 9
    t1=$(date +%s); ok=0
    while :; do
      if awk '{ exit !($1 < 2.5 && $2 < 4) }' /proc/loadavg; then ok=1; break; fi
      (( $(date +%s) - t1 > 240 )) && break
      sleep 10
    done
    if (( ok )); then
      echo "$c start $(date -Is) loadavg $(cat /proc/loadavg)" >> "$OUT/gate.log"
      mkdir -p "$OUT/$c"
      ( cd "$OUT/$c" && "$E/buildpg-$c/bench_itch_replay" "$CAPTURE" "$CONF" 3 0 > bench.log 2>&1 )
      echo "$c end   $(date -Is) loadavg $(cat /proc/loadavg)" >> "$OUT/gate.log"
      flock -u 9; exec 9>&-
      break
    fi
    flock -u 9; exec 9>&-
    echo "$c gate closed, lock released $(date -Is) loadavg $(cat /proc/loadavg)" >> "$OUT/gate.log"
    sleep 60
  done
  gprof -b "$E/buildpg-$c/bench_itch_replay" "$OUT/$c/gmon.out" > "$OUT/$c/gprof.txt" 2>&1
done
echo "all done" >> "$OUT/gate.log"
