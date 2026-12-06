#!/usr/bin/env bash
# ENC-1893: ENC-1888's method. Timed runs of bench_itch_replay, one invocation
# per (round, build), each under the shared bench lock and the load gate
# (1-min load < 2.5 AND 5-min load < 4, read inside the lock). If the gate does
# not open within INLOCK seconds the lock is released and retried after
# BACKOFF. Build order rotates per round.
#   d405b8f, 7febb53: ENC-1888's own pre-ENC-1886 binaries (they compute every
#     output; the extra `all` argument is ignored by their bench).
#   1e88f3f: main, every output declared read (`all`).
#   41d8f61: this branch merged with main, every output declared read.
set -u
E=/home/ndrandal/encultured-workspace/trees/chart-fill-history-regions-computed-by-k/_ENC-1893
E88=/home/ndrandal/encultured-workspace/trees/chart-fill-history-regions-computed-by-k/_ENC-1888
LOCK=/home/ndrandal/encultured-workspace/trees/gma-v3-data-layer-l1-clickhouse-gma-as-t/_bench.lock
CAPTURE="$E88/feed-b7ce5df-600s.ndjson"
CONF="$E88/src-c71798b/conf/krn.conf"
ROUNDS="${ROUNDS:-3}"
RUNS="${RUNS:-10}"
WARMUP="${WARMUP:-2}"
INLOCK="${INLOCK:-240}"
BACKOFF="${BACKOFF:-60}"
OUT="${OUT:?}"
mkdir -p "$OUT"
GATE="$OUT/gate.log"
BUILDS=(d405b8f 7febb53 1e88f3f 41d8f61)

bin_of() {
  case "$1" in
    d405b8f|7febb53) echo "$E88/build-$1/bench_itch_replay" ;;
    *)               echo "$E/build-$1/bench_itch_replay" ;;
  esac
}

gate_open() {
  awk '{ exit !($1 < 2.5 && $2 < 4) }' /proc/loadavg
}

run_one() {  # $1 round, $2 build; returns 75 when the gate never opened
  local r="$1" c="$2" t1
  t1=$(date +%s)
  while ! gate_open; do
    (( $(date +%s) - t1 > INLOCK )) && return 75
    sleep 10
  done
  echo "round $r $c start $(date -Is) loadavg $(cat /proc/loadavg)" >> "$GATE"
  "$(bin_of "$c")" "$CAPTURE" "$CONF" "$RUNS" "$WARMUP" all > "$OUT/$c-r$r.full.log" 2>&1
  local rc=$?
  grep -E '^(run|summary|fingerprint|reads) ' "$OUT/$c-r$r.full.log" > "$OUT/$c-r$r.log"
  echo "round $r $c end   $(date -Is) loadavg $(cat /proc/loadavg) rc $rc" >> "$GATE"
  return $rc
}

for (( r = 1; r <= ROUNDS; r++ )); do
  for (( k = 0; k < ${#BUILDS[@]}; k++ )); do
    c=${BUILDS[$(( (k + r - 1) % ${#BUILDS[@]} ))]}
    while :; do
      exec 9>"$LOCK"
      flock 9
      run_one "$r" "$c"; rc=$?
      flock -u 9; exec 9>&-
      [[ $rc -ne 75 ]] && break
      echo "round $r $c gate closed for ${INLOCK}s, lock released $(date -Is) loadavg $(cat /proc/loadavg)" >> "$GATE"
      sleep "$BACKOFF"
    done
    [[ $rc -ne 0 ]] && echo "round $r $c FAILED rc $rc" >> "$GATE"
  done
done
echo "all done $(date -Is)" >> "$GATE"
