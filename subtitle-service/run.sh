#!/usr/bin/env bash
# run.sh — one-command acceptance harness.
#
# Replays ONE identical editing trajectory twice against fresh data dirs:
#   round 1 (unapproved): T2 stops, catches a backlog, resumes and must
#                          receive every owed batch; no rebuild occurs.
#   round 2 (approved)  : duty officer approves a rebuild while T2 is still
#                          stopped; persisted files must shrink <=12 MiB in
#                          <=3 s; T2 switches whole board after a paced
#                          snapshot download while edits continue; T1 never
#                          skips a batch.
# Both rounds include a service restart to prove resume from persisted
# cursors. Total wall time must stay under 80 s.
set -uo pipefail

ROOT="$(cd "$(dirname "$0")" && pwd)"
SRC="$ROOT/src"; WORK="$ROOT/work"; BIN="$ROOT/build"
PORT=7100; C1=7201; C2=7202
PACE=0.05                 # one batch per 50 ms
SEED=0xC0FFEE
WATCH_LOG="$WORK/watchdog.log"
: "${TIME_LIMIT:=80}"

mkdir -p "$BIN" "$WORK"
: >"$WORK/timing.log"
CXX="${CXX:-g++}"
$CXX -std=c++17 -O2 -pthread "$SRC"/service.cpp  -o "$BIN/service"  || exit 1
$CXX -std=c++17 -O2 -pthread "$SRC"/terminal.cpp -o "$BIN/terminal" || exit 1
$CXX -std=c++17 -O2 -pthread "$SRC"/editor.cpp   -o "$BIN/editor"   || exit 1
$CXX -std=c++17 -O2 -pthread "$SRC"/watchdog.cpp -o "$BIN/watchdog" || exit 1
$CXX -std=c++17 -O2 -pthread "$SRC"/tool.cpp     -o "$BIN/tool"     || exit 1
$CXX -std=c++17 -O2 -pthread "$SRC"/verify.cpp   -o "$BIN/verify"   || exit 1

T="$BIN/tool"; V="$BIN/verify"
PASS=0; FAIL=0
ok(){ printf '  \033[32m[PASS]\033[0m %s\n' "$*"; PASS=$((PASS+1)); }
bad(){ printf '  \033[31m[FAIL]\033[0m %s\n' "$*"; FAIL=$((FAIL+1)); }

PIDS=()
cleanup(){ for p in "${PIDS[@]:-}"; do kill "$p" 2>/dev/null; done; }
trap cleanup EXIT

start_service(){ # dir
  "$BIN/service" --port "$PORT" --dir "$1" >"$WORK/service.out" 2>&1 &
  local pid=$!
  echo "$pid" >"$WORK/service.pid"
  PIDS+=("$pid")
  for _ in $(seq 1 100); do
    if "$T" state "$PORT" >/dev/null 2>&1; then return 0; fi
    sleep 0.05
  done
  echo "service failed to start"; cat "$WORK/service.out"; exit 1
}
stop_service(){
  local pid; pid=$(cat "$WORK/service.pid" 2>/dev/null || true)
  [ -n "$pid" ] && kill -TERM "$pid" 2>/dev/null || true
  for _ in $(seq 1 50); do kill -0 "$pid" 2>/dev/null || break; sleep 0.05; done
}
start_terms(){ # snap_pace
  "$BIN/terminal" --id 1 --port "$PORT" --ctrl "$C1" \
      --events "$WORK/t1.events" >"$WORK/t1.out" 2>&1 &
  PIDS+=($!)
  "$BIN/terminal" --id 2 --port "$PORT" --ctrl "$C2" \
      --snap-pace "${1:-0}" --events "$WORK/t2.events" >"$WORK/t2.out" 2>&1 &
  PIDS+=($!)
}
stop_terms(){
  "$T" ctrl "$C1" EXIT >/dev/null 2>&1 || true
  "$T" ctrl "$C2" EXIT >/dev/null 2>&1 || true
  sleep 0.1
}
watch_fifo="$WORK/watch.fifo"
start_watch(){ # approve_term(0 none)
  rm -f "$watch_fifo"; mkfifo "$watch_fifo"
  "$BIN/watchdog" --port "$PORT" --interval 250 \
      --log "$WATCH_LOG" <"$watch_fifo" >>"$WORK/watchdog.out" 2>&1 &
  PIDS+=($!)
  exec 8>"$watch_fifo"   # unblocks once the watchdog holds the read end
}
watch_cmd(){ printf '%s\n' "$*" >&8; }
ed_fifo="$WORK/ed.fifo"
start_editor(){
  rm -f "$ed_fifo"; mkfifo "$ed_fifo"
  "$BIN/editor" --port "$PORT" --seed "$SEED" <"$ed_fifo" \
      >"$WORK/editor.out" 2>&1 &
  PIDS+=($!)
  exec 9>"$ed_fifo"     # unblocks once the editor holds the read end
}
ed(){ printf '%s\n' "$*" >&9; }
# run N batches at the 50 ms cadence; args: N [ops] [len]
run_batches(){
  local n="$1" ops="${2:-32}" len="${3:-4096}"
  for _ in $(seq 1 "$n"); do
    ed PUTBATCH "$ops" "$len"; sleep "$PACE"
  done
}
wait_cursor(){ # term seq timeout — polls every 50ms
  "$T" wait-cursor "$PORT" "$1" "$2" "$3" >/dev/null 2>&1
}
metric(){ # key
  "$T" metrics "$PORT" 2>/dev/null | awk -v k="$1" '$1==k{print $2}'
}
mark(){ echo "  [t+$(( $(date +%s%3N) - ${ROUND_T0:-0} ))ms] $*" >>"$WORK/timing.log"; }

# --------------------------------------------------------------- rounds
run_round() {
  local round="$1"
  local approve="$2"
  local dir="$WORK/data-r$round"
  rm -rf "$dir"; mkdir -p "$dir"
  local exp="$WORK/expected-r$round.dump"
  local exp_switch="$WORK/expected-switch-r$round.dump"
  local lat="$WORK/latency-r$round.csv"
  local pace=0; [ "$round" = 2 ] && pace=3
  echo
  echo "================ ROUND $round (approve=$approve) ================"
  ROUND_T0=$(date +%s%3N)
  start_service "$dir"
  mark "service up"
  start_terms "$pace"
  start_watch
  start_editor
  sleep 0.2

  # Phase A: functional demo (replace + withdraw)
  ed DEMO; sleep 0.15
  # Phase B: sustained 32-op/4KiB batches at 50 ms, before any disruption.
  run_batches 320                      # batches 2..321
  mark "320 batches done"
  # --- restart: resumes must continue from persisted cursors/tip ---
  stop_service; sleep 0.2
  start_service "$dir"
  # event-driven: terminals reconnect and ACK up to the pre-restart tip
  wait_cursor 1 321 8000
  mark "restart+catchup done"
  run_batches 48                       # 322..369 -> 368 post-restart
  local pre_stop_tip
  pre_stop_tip=$(metric tip_seq)
  local dir_before
  dir_before=$("$T" dirsize "$dir")

  # Phase C: T2 stays online but stops reading; editor keeps publishing.
  "$T" ctrl "$C2" STOP >/dev/null
  # event-driven: wait until the service reports a stale poll on T2
  for _ in $(seq 1 40); do
    age=$(metric term2_last_poll_age_ms)
    [ -n "$age" ] && [ "$age" -ge 1500 ] && break
    sleep 0.1
  done
  mark "T2 observed stopped"
  run_batches 80                       # 370..449 backlog on T2
  mark "backlog built"
  local peak
  peak=$("$T" dirsize "$dir")
  echo "  dir size before release: $(numfmt --to=iec "$peak") ($peak B)"
  if [ "$approve" = 0 ]; then
    ed CHECKPOINT "$exp_switch"        # board at batch 449
  fi

  if [ "$approve" = 0 ]; then
    # ---------- UNAPPROVED: resume; all owed batches must arrive ----------
    "$T" ctrl "$C2" RESUME >/dev/null
    wait_cursor 2 449 15000
    mark "T2 drained backlog"
    run_batches 32                     # 450..481 after resume
    wait_cursor 1 481 10000
    wait_cursor 2 481 10000
  else
    # ---------- APPROVED: rebuild while T2 remains stopped ---------------
    # 16 batches covering the pending window; then writes PAUSE so the
    # duty officer can observe the stopped reader against a quiescent tip.
    run_batches 16                     # 450..465 while approval is pending
    wait_cursor 1 465 5000             # normal terminal caught up first
    # Reference board exactly at the snapshot's labelled batch (465); the
    # editor reference mirrors the service board used to build snap.bin.
    ed CHECKPOINT "$exp_switch"
    sleep 0.4                          # one watchdog sample with writes paused
    local t0 t1
    t0=$(date +%s%3N)
    local before
    before=$("$T" dirsize "$dir")
    # Duty-officer approval, driven through the watchdog over its console,
    # landing on the service's public REBUILD interface.
    watch_cmd APPROVE TERM 2
    mark "approval sent"
    local persisted
    for _ in $(seq 1 90); do
      persisted=$(metric persisted_bytes)
      [ -z "$persisted" ] && persisted=$("$T" dirsize "$dir")
      [ -n "$persisted" ] && [ "$persisted" -lt $((12*1024*1024)) ] && break
      sleep 0.05
    done
    t1=$(date +%s%3N)
    local shrink_ms=$((t1-t0))
    local actual
    actual=$("$T" dirsize "$dir")
    echo "  shrink: ${shrink_ms} ms, persisted=$persisted B," \
         "actual dir=$actual B (was $(numfmt --to=iec "$before"))"
    [ "$shrink_ms" -le 3000 ] && ok "persisted files <=12MiB within 3s" \
                            || bad "shrink took ${shrink_ms}ms"
    [ "${actual:-0}" -lt $((12*1024*1024)) ] \
        && ok "actual data dir below 12 MiB" \
        || bad "data dir still ${actual:-?} B"

    # T2 still stopped -> now resume; enters snapshot mode, old board held.
    "$T" ctrl "$C2" RESUME >/dev/null
    # 16 more batches DURING the paced snapshot download
    run_batches 16                     # 466..481 concurrent with download
    mark "post-switch batches sent"
    # barrier until the whole-board switch actually lands; the frozen
    # board is written by the terminal atomically at that instant
    "$T" ctrl "$C2" DUMP_AT_SWITCH >/dev/null
    mark "switch landed"
    cp "$WORK/t2.events.switchdump" "$WORK/t2-atswitch-r2.dump"
    wait_cursor 1 481 10000
    wait_cursor 2 481 10000

    # restart AFTER compaction: snapshot+cursor+trimmed WAL must survive
    stop_service; sleep 0.2
    start_service "$dir"
    wait_cursor 1 481 8000
    wait_cursor 2 481 8000
    run_batches 14                     # 482..495 after restart
    wait_cursor 1 495 10000
    wait_cursor 2 495 10000
  fi

  # final expected board over the identical trajectory
  ed CHECKPOINT "$exp"
  ed LAT "$lat"

  # ------------------------------------------------ final content checks
  "$T" ctrl "$C1" DUMP >"$WORK/t1-r$round.dump"
  "$T" ctrl "$C2" DUMP >"$WORK/t2-r$round.dump"
  echo "  --- content verification (round $round) ---"
  "$V" board "$exp" "$WORK/t1-r$round.dump" | sed 's/^/  /'
  [ "${PIPESTATUS[0]}" = 0 ] && ok "T1 full board matches expected content" \
                          || bad "T1 board mismatch"
  "$V" board "$exp" "$WORK/t2-r$round.dump" | sed 's/^/  /'
  [ "${PIPESTATUS[0]}" = 0 ] && ok "T2 full board matches expected content" \
                          || bad "T2 board mismatch"
  "$V" seq "$WORK/t1.events" 1..481 | sed 's/^/  /'
  [ "${PIPESTATUS[0]}" = 0 ] && ok "T1 received batches in strict order, none skipped" \
                          || bad "T1 ordering broken"
  if [ "$approve" = 0 ]; then
    "$V" seq "$WORK/t2.events" 1..481 | sed 's/^/  /'
    [ "${PIPESTATUS[0]}" = 0 ] \
        && ok "T2 received ALL owed batches after unapproved stop" \
        || bad "T2 missing owed batches"
  else
    "$V" seq "$WORK/t2.events" --allow-snapshot-jump 1..369 | sed 's/^/  /'
    [ "${PIPESTATUS[0]}" = 0 ] && ok "T2 pre-rebuild history applied in order" \
                            || bad "T2 pre-rebuild order"
    "$V" seq "$WORK/t2.events" --allow-snapshot-jump 466..495 | sed 's/^/  /'
    [ "${PIPESTATUS[0]}" = 0 ] \
        && ok "T2 post-switch batches continue in order after labelled snapshot" \
        || bad "T2 post-switch order"
    grep -q SWITCH_DONE "$WORK/t2.events" \
      && ok "T2 held old board during download then atomic switch" \
      || bad "no snapshot switch observed"
    # switched board must equal the reference at the labelled snapshot batch
    "$V" board "$exp_switch" "$WORK/t2-atswitch-r2.dump" | sed 's/^/  /'
    [ "${PIPESTATUS[0]}" = 0 ] \
        && ok "snapshot board accurately corresponds to labelled batch" \
        || bad "switched board does not match labelled batch"
    # T1 must still carry batches it was owed at approval time (370..465)
    grep -q "APPLIED seq=370" "$WORK/t1.events" && grep -q "APPLIED seq=465" "$WORK/t1.events" \
      && ok "T1 kept original order incl. batches owed at approval" \
      || bad "T1 lost approval-time batches"
  fi

  # ------------------------------------------------ persisted totals
  local final_size
  final_size=$("$T" dirsize "$dir")
  echo "  final data dir: $(numfmt --to=iec "$final_size") ($final_size B)"
  "$T" metrics "$PORT" | grep -E 'write_total_bytes|persisted_bytes|tip_seq' \
      | sed 's/^/  metric /'

  # incompressibility of accumulated replacement content
  local wal_gz wal_raw
  wal_gz=$(gzip -c "$dir/wal.log" | wc -c)
  wal_raw=$(wc -c <"$dir/wal.log")
  if [ "$wal_raw" -gt 1000 ]; then
    echo "  wal raw=$wal_raw B gzip=$wal_gz B ratio=$(
        awk -v a="$wal_gz" -v b="$wal_raw" 'BEGIN{printf "%.3f", a/b}')"
    [ "$wal_gz" -ge $((wal_raw*9/10)) ] 2>/dev/null \
        && ok "replacement content is incompressible (gzip >= 90%)" \
        || bad "content unexpectedly compressible"
  else
    echo "  wal trimmed to $wal_raw B after compaction; snapshot=$(
        wc -c <"$dir/snap.bin") B"
  fi

  exec 9>&- 2>/dev/null || true
  exec 8>&- 2>/dev/null || true
  stop_terms
  stop_service
  pkill -f "$BIN/watchdog --port $PORT" 2>/dev/null || true
  sleep 0.1
  mark "round finished"
}

START=$(date +%s%3N)
run_round 1 0
run_round 2 2
END=$(date +%s%3N)
ELAPSED=$(( (END-START)/1000 ))

echo
echo "================ PHASE TIMING ================"
sed 's/^/  /' "$WORK/timing.log"
echo
echo "================ WATCHDOG DIAGNOSTIC EVIDENCE ================"
grep -E 'DIAGNOSIS|APPROVE' "$WATCH_LOG" | tail -24 | sed 's/^/  /'
echo
  echo "  BURST_LAG observations (both behind, high write rate):"
grep -c BURST_LAG "$WATCH_LOG" | sed 's/^/    samples=/'
echo "  STUCK observations (named terminal, stale poll, flat cursor):"
grep STUCK "$WATCH_LOG" | tail -3 | sed 's/^/    /'
echo "  approval calls:"; grep -c APPROVE "$WATCH_LOG" | sed 's/^/    /'

echo
echo "================ WRITE LATENCY ================"
for r in 1 2; do
  echo "  round $r:"
  awk -F, 'NR>1{a[NR-1]=$2; s+=$2; if($2>m)m=$2; if($2>1000)o++}
    END{n=NR-1;
      for(i=1;i<=n;i++)for(j=i+1;j<=n;j++)if(a[j]<a[i]){t=a[i];a[i]=a[j];a[j]=t}
      printf "    batches=%d p50=%dms p99=%dms max=%dms avg=%dms over_1s=%d\n",
             n,a[int((n-1)*.5)+1],a[int((n-1)*.99)+1],m,s/n,o+0}' \
      "$WORK/latency-r$r.csv"
done

echo
echo "================ SUMMARY ================"
echo "  total wall time: ${ELAPSED}s (limit ${TIME_LIMIT}s)"
echo "  PASS=$PASS FAIL=$FAIL"
[ "$ELAPSED" -le "$TIME_LIMIT" ] && ok "completed within 80 s" || bad "too slow"
[ "$FAIL" = 0 ]
