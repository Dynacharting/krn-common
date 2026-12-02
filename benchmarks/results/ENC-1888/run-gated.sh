#!/usr/bin/env bash
# ENC-1888: timed runs of bench_itch_replay, one invocation per (round, commit),
# each under the shared bench lock and ENC-1641's load gate (1-min load < 2.5
# AND 5-min load < 4, read from /proc/loadavg inside the lock). If the gate
# does not open within INLOCK seconds the lock is released (never sit on it
# while someone else's non-locking job runs) and we retry after BACKOFF.
# Commit order rotates per round so slow drift does not land on one commit.
set -u
E=/home/ndrandal/encultured-workspace/trees/chart-fill-history-regions-computed-by-k/_ENC-1888
LOCK=/home/ndrandal/encultured-workspace/trees/gma-v3-data-layer-l1-clickhouse-gma-as-t/_bench.lock
CAPTURE="${CAPTURE:?}"
CONF="$E/src-c71798b/conf/krn.conf"
ROUNDS="${ROUNDS:-3}"
RUNS="${RUNS:-10}"
WARMUP="${WARMUP:-2}"
INLOCK="${INLOCK:-240}"
BACKOFF="${BACKOFF:-60}"
OUT="${OUT:?}"
mkdir -p "$OUT"
GATE="$OUT/gate.log"
COMMITS=(d405b8f 7febb53 c71798b)

gate_open() {
  awk '{ exit !($1 < 2.5 && $2 < 4) }' /proc/loadavg
}

run_one() {  # $1 round, $2 commit; returns 75 when the gate never opened
  local r="$1" c="$2" t1
  t1=$(date +%s)
  while ! gate_open; do
    (( $(date +%s) - t1 > INLOCK )) && return 75
    sleep 10
  done
  echo "round $r $c start $(date -Is) loadavg $(cat /proc/loadavg)" >> "$GATE"
  "$E/build-$c/bench_itch_replay" "$CAPTURE" "$CONF" "$RUNS" "$WARMUP" \
    > "$OUT/$c-r$r.log" 2>&1
  local rc=$?
  echo "round $r $c end   $(date -Is) loadavg $(cat /proc/loadavg) rc $rc" >> "$GATE"
  return $rc
}

for (( r = 1; r <= ROUNDS; r++ )); do
  for (( k = 0; k < ${#COMMITS[@]}; k++ )); do
    c=${COMMITS[$(( (k + r - 1) % ${#COMMITS[@]} ))]}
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
