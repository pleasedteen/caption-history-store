#!/usr/bin/env bash
# gap_replay.sh — one-command replay of the two on-duty situations the spec
# calls out when BOTH ends are behind:
#
#   Scenario A  legacy library with a MISSING HISTORY RANGE mid-log while the
#               success-receipts (tip) already run past it. The duty program
#               must distinguish this from a concentrated-edit burst using
#               only public METRICS, name the missing batches, have a
#               conflicting backfill rejected whole, accept a clean backfill,
#               and both terminals must collect every original batch number
#               in order — surviving a service restart.
#
#   Scenario B  a hard edit burst with both readers behind but still polling
#               (BURST_LAG: keep history) versus one reader that goes quiet
#               (STUCK: name the terminal). This is the public-observation
#               discrimination between "concentrated edits" and "stopped".
#
# Total wall time must stay under TIME_LIMIT seconds (default 80).
set -uo pipefail
ROOT="$(cd "$(dirname "$0")" && pwd)"
SRC="$ROOT/src"; WORK="$ROOT/work/gap"; BIN="$ROOT/build"
: "${TIME_LIMIT:=80}"
SEED=0xC0FFEE
mkdir -p "$BIN" "$WORK"

echo "================ BUILD ================"
for p in service terminal editor watchdog tool verify seed; do
  g++ -std=c++17 -O2 -pthread "$SRC/$p.cpp" -o "$BIN/$p" || { echo "build $p failed"; exit 1; }
done
T="$BIN/tool"; V="$BIN/verify"
PASS=0; FAIL=0
ok(){ printf '  \033[32m[PASS]\033[0m %s\n' "$*"; PASS=$((PASS+1)); }
bad(){ printf '  \033[31m[FAIL]\033[0m %s\n' "$*"; FAIL=$((FAIL+1)); }
note(){ printf '  ----- %s\n' "$*"; }

PIDS=()
cleanup(){ for p in "${PIDS[@]:-}"; do kill "$p" 2>/dev/null; done; }
trap cleanup EXIT

metric(){ "$T" metrics "$1" 2>/dev/null | awk -v k="$2" '$1==k{print $2}'; }
cpids(){ echo "${PIDS[*]}"; }

# ------------------------------------------------------------------ scenario A
run_gap() {
  local PORT=7410 C1=7421 C2=7422
  local D="$WORK/data-gap"
  echo
  echo "================ SCENARIO A: legacy mid-history gap ================"
  rm -rf "$D" "$WORK"/*.ev "$WORK"/*.dump "$WORK"/*.switchdump 2>/dev/null
  # 120 batch numbers, 40..60 missing, no snapshot so terminals rebuild from 1.
  "$BIN/seed" --dir "$D" --tip 120 --snap-base 0 \
      --gap-from 40 --gap-to 60 --cursor1 0 --cursor2 0 --seed "$SEED"
  "$BIN/service" --port "$PORT" --dir "$D" >"$WORK/svc-a.log" 2>&1 &
  PIDS+=($!)
  for _ in $(seq 1 100); do "$T" state "$PORT" >/dev/null 2>&1 && break; sleep 0.03; done
  note "metrics at boot:"
  "$T" metrics "$PORT" | grep -E 'tip_seq|history_missing|history_ranges' | sed 's/^/     /'

  local tip miss missrf first
  tip=$(metric "$PORT" tip_seq); miss=$(metric "$PORT" history_missing)
  missrf=$("$T" metrics "$PORT" | awk '$1=="history_missing_ranges"{print $2}')
  [ "$tip" = 120 ] && ok "tip (success receipts) runs to 120 past the hole" \
                  || bad "tip=$tip expected 120"
  [ "$miss" = 21 ] && ok "library reports 21 missing batches" || bad "missing=$miss"
  [ "$missrf" = "40-60" ] && ok "missing batch numbers listed: 40-60" \
                          || bad "missing ranges='$missrf' expected 40-60"

  # both terminals come online; they must park exactly before the hole.
  "$BIN/terminal" --id 1 --port "$PORT" --ctrl "$C1" --events "$WORK/t1.ev" \
      >"$WORK/t1-a.log" 2>&1 &
  PIDS+=($!)
  "$BIN/terminal" --id 2 --port "$PORT" --ctrl "$C2" --events "$WORK/t2.ev" \
      >"$WORK/t2-a.log" 2>&1 &
  PIDS+=($!)
  # duty program observes only METRICS
  "$BIN/watchdog" --port "$PORT" --interval 200 --log "$WORK/w-a.log" \
      >"$WORK/w-a.out" 2>&1 &
  PIDS+=($!)

  local parked=""
  for _ in $(seq 1 80); do
    local s1; s1=$("$T" ctrl "$C1" STATE 2>/dev/null | sed -n 's/.*CURSOR \([0-9]*\).*/\1/p')
    [ "$s1" = 39 ] && { parked=1; break; }
    sleep 0.05
  done
  [ "$parked" = 1 ] && ok "T1 parked at batch 39 (the batch before the hole)" \
                    || bad "T1 did not park at 39"
  # give the watchdog a couple of samples to produce its verdict
  for _ in $(seq 1 30); do grep -q 'DIAGNOSIS=HISTORY_GAP' "$WORK/w-a.log" && break; sleep 0.05; done
  local diag
  diag=$(grep -m1 'DIAGNOSIS=HISTORY_GAP' "$WORK/w-a.log" || true)
  [ -n "$diag" ] && ok "watchdog distinguishes HISTORY_GAP from concentrated edits" \
                 || bad "no HISTORY_GAP verdict"
  if [ -n "$diag" ]; then
    echo "     ${diag}"
    echo "$diag" | grep -q 'history_missing_ranges=40-60' \
      && ok "verdict lists the missing batch numbers (40-60)" \
      || bad "verdict omits missing numbers"
    echo "$diag" | grep -q 'history_missing_first=40' \
      && ok "verdict names the first missing batch (40)" \
      || bad "verdict omits first missing batch"
  fi

  # --- conflicting backfill: range 30..60 covers batches 30..39 that we
  #     ALREADY hold; corrupt batch 37 (held) -> whole submission rejected.
  local out
  out=$("$T" backfill "$PORT" 30 60 4096 "$SEED" 37 128)
  echo "     reject reply: $out"
  echo "$out" | grep -q '^ERROR CONFLICT' \
    && ok "backfill covering a received batch with conflicting content is rejected whole" \
    || bad "conflicting backfill was not rejected"
  miss=$(metric "$PORT" history_missing)
  [ "$miss" = 21 ] && ok "no partial backfill applied after rejection (still 21 missing)" \
                   || bad "rejection left partial state (missing=$miss)"
  # terminals must still be parked, not advanced past the hole
  local s1; s1=$("$T" ctrl "$C1" STATE | sed -n 's/.*CURSOR \([0-9]*\).*/\1/p')
  [ "$s1" = 39 ] && ok "T1 still parked at 39 after rejected backfill" \
                 || bad "T1 advanced to $s1 on rejected backfill"

  # --- clean backfill of the exact missing range
  out=$("$T" backfill "$PORT" 40 60 4096 "$SEED")
  echo "     accept reply: $out"
  echo "$out" | grep -q '^OK BACKFILL 40..60' && ok "clean backfill of 40-60 accepted" \
                                              || bad "clean backfill rejected"
  miss=$(metric "$PORT" history_missing)
  [ "$miss" = 0 ] && ok "library gap closed (0 missing)" || bad "gap remains (missing=$miss)"

  "$T" wait-cursor "$PORT" 1 120 8000 >/dev/null \
    && ok "T1 collected every original batch 1..120 in order" || bad "T1 did not reach 120"
  "$T" wait-cursor "$PORT" 2 120 8000 >/dev/null \
    && ok "T2 collected every original batch 1..120 in order" || bad "T2 did not reach 120"

  # --- restart: positions are durable, both must resume from confirmed cursor
  local pid; pid=$(pgrep -f "$BIN/service --port $PORT" | head -1)
  [ -n "$pid" ] && kill -KILL "$pid" 2>/dev/null
  for _ in $(seq 1 40); do kill -0 "$pid" 2>/dev/null || break; sleep 0.03; done
  "$BIN/service" --port "$PORT" --dir "$D" >>"$WORK/svc-a.log" 2>&1 &
  PIDS+=($!)
  for _ in $(seq 1 100); do "$T" state "$PORT" >/dev/null 2>&1 && break; sleep 0.03; done
  local rtip rmiss rd
  rtip=$(metric "$PORT" tip_seq); rmiss=$(metric "$PORT" history_missing)
  rd=$("$T" state "$PORT")
  [ "$rtip" = 120 ] && ok "after SIGKILL restart: tip restored at 120" || bad "restart tip=$rtip"
  [ "$rmiss" = 0 ] && ok "after restart: backfilled gap stayed closed" || bad "restart reopened gap"
  echo "     state: $rd"
  # publish 10 more batches and confirm both continue from their confirmed spot
  rm -f "$WORK/ed-a.fifo"; mkfifo "$WORK/ed-a.fifo"
  "$BIN/editor" --port "$PORT" --seed "$SEED" --start 121 <"$WORK/ed-a.fifo" \
      >"$WORK/ed-a.log" 2>&1 &
  PIDS+=($!)
  exec 9>"$WORK/ed-a.fifo"
  for _ in $(seq 1 10); do printf 'PUTBATCH 32\n' >&9; sleep 0.05; done
  exec 9>&-
  "$T" wait-cursor "$PORT" 1 130 8000 >/dev/null \
    && ok "T1 resumed and collected 121..130 after restart" || bad "T1 stalled post-restart"
  "$T" wait-cursor "$PORT" 2 130 8000 >/dev/null \
    && ok "T2 resumed and collected 121..130 after restart" || bad "T2 stalled post-restart"
  # reference over the whole deterministic trajectory 1..130
  "$T" refboard "$WORK/exp-a.dump" 130 "$SEED" >/dev/null
  "$T" ctrl "$C1" DUMP >"$WORK/t1-a.dump"
  "$V" board "$WORK/exp-a.dump" "$WORK/t1-a.dump" | sed 's/^/     /'
  [ "${PIPESTATUS[0]}" = 0 ] && ok "T1 board matches reference after backfill+restart" \
                            || bad "T1 board mismatch after backfill"
  # strict ordering of the original numbers
  "$V" seq "$WORK/t1.ev" 1..130 | sed 's/^/     /'
  [ "${PIPESTATUS[0]}" = 0 ] && ok "T1 applied 1..130 once each, in order, no skips" \
                            || bad "T1 ordering broken"

  # tear down this scenario
  "$T" ctrl "$C1" EXIT >/dev/null 2>&1 || true
  "$T" ctrl "$C2" EXIT >/dev/null 2>&1 || true
  kill "$pid" 2>/dev/null || true
  sleep 0.15
}

# ------------------------------------------------------------------ scenario B
run_burst_vs_stuck() {
  local PORT=7430 C1=7441 C2=7442
  local D="$WORK/data-burst"
  echo
  echo "================ SCENARIO B: concentrated edits vs stopped reader ========"
  rm -rf "$D"; mkdir -p "$D"
  "$BIN/service" --port "$PORT" --dir "$D" >"$WORK/svc-b.log" 2>&1 &
  PIDS+=($!)
  for _ in $(seq 1 100); do "$T" state "$PORT" >/dev/null 2>&1 && break; sleep 0.03; done
  # two SLOW but still-polling readers, so both fall behind under load
  "$BIN/terminal" --id 1 --port "$PORT" --ctrl "$C1" --read-delay 70 \
      --poll-max 262144 --events "$WORK/b1.ev" >"$WORK/t1-b.log" 2>&1 &
  PIDS+=($!)
  "$BIN/terminal" --id 2 --port "$PORT" --ctrl "$C2" --read-delay 70 \
      --poll-max 262144 --events "$WORK/b2.ev" >"$WORK/t2-b.log" 2>&1 &
  PIDS+=($!)
  "$BIN/watchdog" --port "$PORT" --interval 200 --log "$WORK/w-b.log" \
      >"$WORK/w-b.out" 2>&1 &
  PIDS+=($!)
  rm -f "$WORK/ed-b.fifo"; mkfifo "$WORK/ed-b.fifo"
  "$BIN/editor" --port "$PORT" --seed "$SEED" <"$WORK/ed-b.fifo" \
      >"$WORK/ed-b.log" 2>&1 &
  PIDS+=($!)
  exec 9>"$WORK/ed-b.fifo"
  sleep 0.2
  # ~heavy burst: 80 batches at 50 ms with 32*4 KiB each => >0.5 MiB/s sustained
  for _ in $(seq 1 80); do printf 'PUTBATCH 32\n' >&9; sleep 0.05; done

  local saw_burst=""
  for _ in $(seq 1 40); do grep -q 'DIAGNOSIS=BURST_LAG' "$WORK/w-b.log" && { saw_burst=1; break; }; sleep 0.05; done
  [ -n "$saw_burst" ] && ok "both readers behind + heavy edits => BURST_LAG (history kept)" \
                      || bad "no BURST_LAG verdict while both behind under load"

  # now STOP T2 and let it go quiet while T1 keeps draining
  "$T" ctrl "$C2" STOP >/dev/null
  # keep a light trickle so the tip moves and T2's lag is visible
  for _ in $(seq 1 20); do printf 'PUTBATCH 32\n' >&9; sleep 0.05; done
  local saw_stuck=""
  for _ in $(seq 1 80); do grep -q 'DIAGNOSIS=STUCK term=2' "$WORK/w-b.log" && { saw_stuck=1; break; }; sleep 0.05; done
  [ -n "$saw_stuck" ] && ok "quiet reader with flat cursor => STUCK naming term=2" \
                      || bad "no STUCK verdict naming term=2"
  # contrast: T1 was behind in the burst yet is never named STUCK (it polls)
  if grep -q 'DIAGNOSIS=STUCK term=1' "$WORK/w-b.log"; then
    bad "T1 wrongly named STUCK although it kept polling"
  else
    ok "slow-but-polling T1 never mislabelled STUCK (concentrated edits kept as BURST_LAG)"
  fi
  echo "     sample BURST_LAG: $(grep -m1 'BURST_LAG' "$WORK/w-b.log")"
  echo "     sample STUCK:     $(grep -m1 'STUCK' "$WORK/w-b.log")"

  # resume the stopped reader: it must receive every owed batch, in order
  "$T" ctrl "$C2" RESUME >/dev/null
  "$T" wait-cursor "$PORT" 2 100 15000 >/dev/null \
    && ok "stopped-and-resumed T2 collected every owed batch after resume" \
    || bad "T2 did not drain its backlog after resume"
  "$V" seq "$WORK/b2.ev" 1..100 | sed 's/^/     /'
  [ "${PIPESTATUS[0]}" = 0 ] && ok "T2 applied 1..100 once each in order after STUCK" \
                            || bad "T2 ordering broken after resume"

  "$T" ctrl "$C1" EXIT >/dev/null 2>&1 || true
  "$T" ctrl "$C2" EXIT >/dev/null 2>&1 || true
  exec 9>&- 2>/dev/null || true
  sleep 0.15
}

START=$(date +%s%3N)
run_gap
run_burst_vs_stuck
END=$(date +%s%3N)
ELAPSED=$(( (END-START)/1000 ))

echo
echo "================ SUMMARY ================"
echo "  total wall time: ${ELAPSED}s (limit ${TIME_LIMIT}s)"
echo "  PASS=$PASS FAIL=$FAIL"
[ "$ELAPSED" -le "$TIME_LIMIT" ] && ok "completed within ${TIME_LIMIT}s" || bad "too slow"
[ "$FAIL" = 0 ]
