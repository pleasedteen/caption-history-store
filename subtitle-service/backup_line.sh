#!/usr/bin/env bash
# backup_line.sh — acceptance for the teleprompter's backup receiving line.
#
# Encodes the task's scenario and numeric SLAs end to end:
#
#   * Both receiving lines carry a lineproxy hop adding DELAY_MS (default 60)
#     one-way per direction -> 120 ms RTT on the primary AND backup line.
#   * The editing desk publishes one batch (32 x 4 KiB) every 50 ms.
#   * T1 (normal end) stays on its primary line the whole time; at the end of
#     the continuous burst its LOCAL cursor is at most 8 batches behind tip.
#   * T2's primary proxy is FROZEN: both TCP legs stay open but no data is
#     delivered (the old line never recovers). Public METRICS let the watchdog
#     separate T1=SLOW_DRAIN (fresh poll age, cursor moving) from
#     T2=STUCK (primary connection still registered, poll age stale, cursor
#     flat). The watchdog log carries every observation.
#   * Exactly 64 batches accumulate on T2 from its frozen picture cursor.
#     The duty officer sends "SWITCH LINE TERM 2" to the watchdog console;
#     the watchdog calls the public LINE SWITCH interface; T2's control-only
#     backup standby channel observes the directive and the worker hands its
#     data loop to the backup line, replaying W+1..W+64 in order from the
#     original board (no snapshot, no restart).
#   * Time from switch initiation to T2 displaying the switch-time tail batch
#     is measured from the officer's console write to the terminal-local
#     cursor reaching the initiation-time tip and must be <= 2000 ms.
#   * Every editor WRITE latency is < 1000 ms; service and both terminals keep
#     the same PIDs for the whole run (no restart of any of the three).
#   * Final boards hash-match the editor reference and T2's event stream is
#     strictly contiguous 1..N (batch-by-batch catch-up over the backup line).
#
# Environment overrides (ports/timing) are listed near the top.
set -uo pipefail

ROOT="$(cd "$(dirname "$0")" && pwd)"
BIN="$ROOT/build"; T="$BIN/tool"; V="$BIN/verify"
WORK="$ROOT/work/backup-line"

PORT_SVC="${PORT_SVC:-7400}"     # service primary listener
PORT_BAK="${PORT_BAK:-7401}"     # service backup listener
PP1="${PP1:-7501}"                # T1 primary line proxy (-> PORT_SVC)
PP2="${PP2:-7502}"                # T2 primary line proxy (-> PORT_SVC, freezable)
PPB="${PPB:-7503}"                # shared backup line proxy (-> PORT_BAK)
CP1="${CP1:-7601}"                # T1 control port
CP2="${CP2:-7602}"                # T2 control port
PC1="${PC1:-7701}"                # proxy PP1 control
PC2="${PC2:-7702}"                # proxy PP2 control
PCB="${PCB:-7703}"                # proxy PPB control
DELAY="${DELAY_MS:-60}"          # one-way delay ms => RTT ~= 2*DELAY = 120
WARM="${WARM:-24}"                # synced warm-up batches
NFAIL="${NFAIL:-64}"              # batches T2 owes at switch initiation
POST="${POST:-16}"                # batches published after the switch
TAIL_LIMIT_MS=2000
LAG_LIMIT=8
WRITE_LIMIT_MS=1000

PASS=0; FAIL=0
ok(){ printf '  \033[32m[PASS]\033[0m %s\n' "$*"; PASS=$((PASS+1)); }
bad(){ printf '  \033[31m[FAIL]\033[0m %s\n' "$*"; FAIL=$((FAIL+1)); }
note(){ printf '  \033[36m[info]\033[0m %s\n' "$*"; }

mkdir -p "$WORK"
: >"$WORK/timing.log"
mark(){ echo "  [t+$(( $(date +%s%3N) - RUN_T0 ))ms] $*" >>"$WORK/timing.log"; }
RUN_T0=$(date +%s%3N)

# Clear leftovers from an aborted earlier run of this exact topology.
pkill -f "lineproxy --listen $PP1 " 2>/dev/null || true
pkill -f "lineproxy --listen $PP2 " 2>/dev/null || true
pkill -f "lineproxy --listen $PPB " 2>/dev/null || true
pkill -f "service --port $PORT_SVC --backup-port $PORT_BAK" 2>/dev/null || true
pkill -f "terminal --id 1 --port $PP1 " 2>/dev/null || true
pkill -f "terminal --id 2 --port $PP2 " 2>/dev/null || true
pkill -f "watchdog --port $PORT_SVC --interval 100" 2>/dev/null || true
pkill -f "editor --port $PORT_SVC --seed" 2>/dev/null || true
sleep 0.2
rm -rf "$WORK/data"; mkdir -p "$WORK/data"

PIDS=()
cleanup(){
  exec 9>&- 2>/dev/null || true
  exec 8>&- 2>/dev/null || true
  for p in "${PIDS[@]:-}"; do kill "$p" 2>/dev/null || true; done
  sleep 0.1
  for p in "${PIDS[@]:-}"; do kill -9 "$p" 2>/dev/null || true; done
}
trap cleanup EXIT

if [ ! -x "$BIN/service" ] || [ ! -x "$BIN/lineproxy" ]; then
  make -C "$ROOT" >"$WORK/build.log" 2>&1 || { cat "$WORK/build.log"; exit 1; }
fi

metric(){ "$T" metrics "$PORT_SVC" 2>/dev/null | awk -v k="$1" '$1==k{print $2; exit}'; }
tstate(){ "$T" ctrl "$1" STATE 2>/dev/null; }
tcursor(){ tstate "$1" | sed -n 's/.* CURSOR \([0-9][0-9]*\).*/\1/p' | head -1; }
ed(){ printf '%s\n' "$*" >&9; }
wcmd(){ printf '%s\n' "$*" >&8; }

wait_port_line(){ # port  command  expected-substring  tries
  local port="$1" cmd="$2" want="$3" i
  for i in $(seq 1 "${4:-100}"); do
    local out; out=$("$T" ctrl "$port" "$cmd" 2>/dev/null)
    case "$out" in *"$want"*) return 0;; esac
    sleep 0.05
  done
  return 1
}

echo "================ BACKUP LINE ACCEPTANCE ================"
echo "  RTT emulation: ${DELAY}ms one-way x2 = $((2*DELAY))ms on each line"
echo "  warm=$WARM failed-owed=$NFAIL post=$POST  tail deadline=${TAIL_LIMIT_MS}ms"

# ------------------------------------------------------------- processes
"$BIN/service" --port "$PORT_SVC" --backup-port "$PORT_BAK" \
    --dir "$WORK/data" >"$WORK/svc.log" 2>&1 &
SVC_PID=$!; PIDS+=("$SVC_PID"); echo "$SVC_PID" >"$WORK/svc.pid"
for _ in $(seq 1 100); do "$T" state "$PORT_SVC" >/dev/null 2>&1 && break; sleep 0.05; done
"$T" state "$PORT_SVC" >/dev/null || { echo "service failed"; cat "$WORK/svc.log"; exit 1; }
mark "service up (pid $SVC_PID, primary $PORT_SVC backup $PORT_BAK)"

"$BIN/lineproxy" --listen "$PP1" --upstream-port "$PORT_SVC" --delay-ms "$DELAY" \
    --ctrl "$PC1" >"$WORK/proxy-p1.log" 2>&1 &
P1_PID=$!; PIDS+=("$P1_PID")
"$BIN/lineproxy" --listen "$PP2" --upstream-port "$PORT_SVC" --delay-ms "$DELAY" \
    --ctrl "$PC2" >"$WORK/proxy-p2.log" 2>&1 &
P2_PID=$!; PIDS+=("$P2_PID")
"$BIN/lineproxy" --listen "$PPB" --upstream-port "$PORT_BAK" --delay-ms "$DELAY" \
    --ctrl "$PCB" >"$WORK/proxy-pb.log" 2>&1 &
PB_PID=$!; PIDS+=("$PB_PID")
wait_port_line "$PC1" PING PONG || { echo "proxy P1 failed"; cat "$WORK/proxy-p1.log"; exit 1; }
wait_port_line "$PC2" PING PONG || { echo "proxy P2 failed"; cat "$WORK/proxy-p2.log"; exit 1; }
wait_port_line "$PCB" PING PONG || { echo "proxy PB failed"; cat "$WORK/proxy-pb.log"; exit 1; }
p1st=$("$T" ctrl "$PC1" STATUS 2>/dev/null | sed 's/^OK //')
p2st=$("$T" ctrl "$PC2" STATUS 2>/dev/null | sed 's/^OK //')
pbst=$("$T" ctrl "$PCB" STATUS 2>/dev/null | sed 's/^OK //')
note "proxy P1 $p1st"
note "proxy P2 $p2st"
note "proxy PB $pbst"
mark "three line proxies up (RTT $((2*DELAY))ms)"

"$BIN/terminal" --id 1 --port "$PP1" --backup-port "$PPB" \
    --ctrl "$CP1" --events "$WORK/t1.ev" >"$WORK/t1.out" 2>&1 &
T1_PID=$!; PIDS+=("$T1_PID")
"$BIN/terminal" --id 2 --port "$PP2" --backup-port "$PPB" \
    --ctrl "$CP2" --events "$WORK/t2.ev" >"$WORK/t2.out" 2>&1 &
T2_PID=$!; PIDS+=("$T2_PID")
for _ in $(seq 1 100); do
  tstate "$CP1" | grep -q '^OK ' && tstate "$CP2" | grep -q '^OK ' && break
  sleep 0.05
done
tstate "$CP1" >/dev/null || { echo "T1 ctrl failed"; cat "$WORK/t1.out"; exit 1; }
tstate "$CP2" >/dev/null || { echo "T2 ctrl failed"; cat "$WORK/t2.out"; exit 1; }
mark "both terminals up (T1 pid $T1_PID via P1, T2 pid $T2_PID via P2; backup via PB)"

WATCH_FIFO="$WORK/watch.fifo"; rm -f "$WATCH_FIFO"; mkfifo "$WATCH_FIFO"
"$BIN/watchdog" --port "$PORT_SVC" --interval 100 \
    --log "$WORK/watchdog.log" <"$WATCH_FIFO" >"$WORK/watchdog.out" 2>&1 &
W_PID=$!; PIDS+=("$W_PID")
exec 8>"$WATCH_FIFO"
mark "watchdog up"

ED_FIFO="$WORK/ed.fifo"; rm -f "$ED_FIFO"; mkfifo "$ED_FIFO"
"$BIN/editor" --port "$PORT_SVC" --seed 0xB10C <"$ED_FIFO" \
    >"$WORK/editor.out" 2>&1 &
E_PID=$!; PIDS+=("$E_PID")
exec 9>"$ED_FIFO"
sleep 0.3

# ------------------------------------------------- Phase 0: warm-up sync
for _ in $(seq 1 "$WARM"); do ed PUTBATCH 32 4096; sleep 0.05; done
"$T" wait-cursor "$PORT_SVC" 1 "$WARM" 15000 >/dev/null
"$T" wait-cursor "$PORT_SVC" 2 "$WARM" 15000 >/dev/null
sleep 0.8   # idle long-poll cycles + several backup heartbeats
mark "warm-up $WARM batches synced"
echo "  warm-up metrics: tip=$(metric tip_seq) c1=$(metric term1_cursor) c2=$(metric term2_cursor)"

b1body0=$(metric term1_backup_batch_bytes); b2body0=$(metric term2_backup_batch_bytes)
b1beats0=$(metric term1_backup_beats);   b2beats0=$(metric term2_backup_beats)
b2beatage=$(metric term2_backup_beat_age_ms)
echo "  backup standby before switch: T1 beats=$b1beats0 body_bytes=$b1body0 |" \
     "T2 beats=$b2beats0 body_bytes=$b2body0 beat_age=${b2beatage}ms"
[ "${b1body0:-x}" = "0" ] && [ "${b2body0:-x}" = "0" ] \
  && ok "backup line normally carries NO subtitle body (both backup_batch_bytes=0)" \
  || bad "backup line carried body before switch: t1=$b1body0 t2=$b2body0"
[ "${b2beats0:-0}" -ge 3 ] && [ "${b2beatage:-9999}" -lt 1000 ] \
  && ok "T2 backup standby control channel alive (beats=$b2beats0 age=${b2beatage}ms)" \
  || bad "T2 backup heartbeat not healthy (beats=$b2beats0 age=$b2beatage)"

# --------------------------------------------- Phase 1: freeze T2 primary
"$T" ctrl "$PC2" FREEZE | sed 's/^/  /'
mark "T2 primary proxy P2 FROZEN (TCP legs kept open)"
# Let the service's view of T2's primary poll age go stale (no publish yet).
age2=0
for _ in $(seq 1 60); do
  age2=$(metric term2_last_poll_age_ms)
  [ -n "$age2" ] && [ "$age2" -ge 1500 ] && break
  sleep 0.1
done
echo "  T2 last_poll_age after freeze settle: ${age2}ms; primary_conns=$(metric term2_primary_conns)"
[ "${age2:-0}" -ge 1500 ] && ok "service observes T2 data polling go stale (age=${age2}ms)" \
  || bad "T2 poll age did not go stale (age=$age2)"
[ "$(metric term2_primary_conns)" = "1" ] \
  && ok "T2 primary TCP connection still registered at service while stopped (conn=1)" \
  || bad "T2 primary connection not observed alive: conns=$(metric term2_primary_conns)"

# ----------------------- Phase 2: continuous 50ms/32x4KiB edit burst ----
BURST_T0=$(date +%s%3N)
for _ in $(seq 1 "$NFAIL"); do ed PUTBATCH 32 4096; sleep 0.05; done
BURST_T1=$(date +%s%3N)
TAIL=$((WARM + NFAIL))
for _ in $(seq 1 200); do [ "$(metric tip_seq)" = "$TAIL" ] && break; sleep 0.02; done
mark "burst of $NFAIL batches done in $((BURST_T1-BURST_T0))ms; tip=$TAIL"

c1local=$(tcursor "$CP1"); c2local=$(tcursor "$CP2")
lag1=$((TAIL - ${c1local:-0})); owed2=$((TAIL - ${c2local:-0}))
echo "  end-of-edit: T1 local cursor=$c1local lag=${lag1} batches (limit $LAG_LIMIT)"
echo "  end-of-edit: T2 local cursor=$c2local service_cursor=$(metric term2_cursor)" \
     "owed=$owed2 batches (target $NFAIL)"
[ "${lag1:-99}" -le "$LAG_LIMIT" ] \
  && ok "normal receiving terminal T1 is at most $LAG_LIMIT batches behind at end of continuous edit (lag=$lag1, line RTT $((2*DELAY))ms)" \
  || bad "T1 lag=$lag1 exceeds $LAG_LIMIT"
[ "${c2local:-x}" = "$WARM" ] \
  && ok "stalled T2 still displays/holds the original picture at batch $WARM (cursor frozen)" \
  || bad "T2 cursor moved despite frozen line: c2=$c2local expected $WARM"
[ "$owed2" -eq "$NFAIL" ] \
  && ok "faulty T2 owes exactly $NFAIL batches at switch initiation" \
  || bad "T2 owed $owed2, expected $NFAIL"

# Let the watchdog accumulate the distinguishing verdicts over the burst.
sleep 0.5
echo "  --- watchdog per-terminal observations (latest each) ---"
grep 'TERM_DIAG term=1 verdict=SLOW_DRAIN' "$WORK/watchdog.log" | tail -1 | sed 's/^/    /' || true
grep 'TERM_DIAG term=2 verdict=STUCK'       "$WORK/watchdog.log" | tail -1 | sed 's/^/    /' || true
grep -q 'TERM_DIAG term=1 verdict=SLOW_DRAIN' "$WORK/watchdog.log" \
  && ok "duty program distinguishes still-slow T1: SLOW_DRAIN from public metrics" \
  || bad "no SLOW_DRAIN verdict for T1"
grep -q 'TERM_DIAG term=2 verdict=STUCK' "$WORK/watchdog.log" \
  && ok "duty program distinguishes stopped T2: STUCK named with observations" \
  || bad "no STUCK verdict for T2"
last_stuck=$(grep 'TERM_DIAG term=2 verdict=STUCK' "$WORK/watchdog.log" | tail -1 || true)
case "$last_stuck" in *"primary_conn_count=1"*)
  ok "STUCK evidence quotes connection still alive (primary_conn_count=1) plus stale age/flat cursor" ;;
  *) bad "STUCK evidence missing alive-connection observation: $last_stuck" ;;
esac
grep -q 'DIAGNOSIS=STUCK term=2' "$WORK/watchdog.log" \
  && ok "aggregate watchdog diagnosis names STUCK term=2" || bad "aggregate STUCK missing"
slow_samples=$(grep -c 'TERM_DIAG term=1 verdict=SLOW_DRAIN' "$WORK/watchdog.log" || true)
stuck_samples=$(grep -c 'TERM_DIAG term=2 verdict=STUCK' "$WORK/watchdog.log" || true)
note "verdict samples during run: SLOW_DRAIN(T1)=$slow_samples STUCK(T2)=$stuck_samples"

# Reference board exactly at the switch-initiation tail batch.
ed CHECKPOINT "$WORK/expected-tail.dump"
sleep 0.2

# ----------------- Phase 3: officer switches ONLY T2; measure deadline --
# Two equivalent control planes are supported via SW_VIA:
#   watchdog (default): officer -> watchdog FIFO -> public SERVICE LINE SWITCH
#                       -> T2 backup standby directive -> worker handoff
#   ctrl               : officer/harness -> terminal control port SWITCH_LINE
SW_VIA="${SW_VIA:-watchdog}"
echo "  --- initiating line switch for T2 via $SW_VIA ---"
SW_T0=$(date +%s%3N)
SW_CTRL_PID=""
if [ "$SW_VIA" = "ctrl" ]; then
  "$T" ctrl "$CP2" SWITCH_LINE backup >"$WORK/switch-ctrl.out" 2>&1 &
  SW_CTRL_PID=$!
else
  wcmd "SWITCH LINE TERM 2"
fi
SW_T1=0
for _ in $(seq 1 120); do
  c2now=$(tcursor "$CP2")
  if [ -n "$c2now" ] && [ "$c2now" -ge "$TAIL" ]; then SW_T1=$(date +%s%3N); break; fi
  if [ $(( $(date +%s%3N) - SW_T0 )) -ge "$TAIL_LIMIT_MS" ]; then break; fi
  sleep 0.02
done
if [ "$SW_T1" -ne 0 ]; then SW_MS=$((SW_T1 - SW_T0)); else SW_MS=$(( $(date +%s%3N) - SW_T0 )); fi
mark "switch ($SW_VIA) initiated -> T2 displayed tail $TAIL in ${SW_MS}ms (limit $TAIL_LIMIT_MS)"
echo "  switch-to-tail: ${SW_MS} ms (deadline ${TAIL_LIMIT_MS} ms); T2 STATE:"
tstate "$CP2" | sed 's/^/    /'

if [ "$SW_VIA" = "ctrl" ]; then
  for _ in $(seq 1 100); do kill -0 "$SW_CTRL_PID" 2>/dev/null || break; sleep 0.02; done
  wait "$SW_CTRL_PID" 2>/dev/null || true
  echo "  direct ctrl switch reply: $(tr '\n' ' ' <"$WORK/switch-ctrl.out" 2>/dev/null)"
  grep -q 'OK SWITCHED LINE backup .*LANDED 1' "$WORK/switch-ctrl.out" \
    && ok "terminal control plane completed the line handoff (SWITCH_LINE LANDED)" \
    || bad "direct SWITCH_LINE did not report LANDED"
else
  for _ in $(seq 1 50); do grep -q 'LINE_SWITCH term=2 -> OK' "$WORK/watchdog.log" 2>/dev/null && break; sleep 0.05; done
  grep 'LINE_SWITCH' "$WORK/watchdog.log" | tail -3 | sed 's/^/  /'
fi
for _ in $(seq 1 100); do
  sw2now=$(metric term2_switches)
  [ "$(metric term2_line)" = "1" ] && { [ "${sw2now:-0}" -ge 1 ] || [ "$SW_VIA" = "ctrl" ]; } && break
  sleep 0.02
done
echo "  service line state: T1 line=$(metric term1_line) switches=$(metric term1_switches)" \
     "| T2 line=$(metric term2_line) switch_req=$(metric term2_switch_req)" \
     "switches=$(metric term2_switches) backup_polls=$(metric term2_backup_polls)"

if [ "$SW_T1" -ne 0 ] && [ "$SW_MS" -le "$TAIL_LIMIT_MS" ]; then
  ok "from switch initiation to displaying initiation-time tail batch $TAIL in ${SW_MS}ms (<= ${TAIL_LIMIT_MS}ms)"
else
  bad "T2 tail display timeout/slow: ${SW_MS}ms cursor=$(tcursor "$CP2") want $TAIL"
fi

# Content of the board displayed at the tail instant.
"$T" ctrl "$CP2" DUMP >"$WORK/t2-tail.dump" 2>"$WORK/t2-tail.err" || true
"$V" board "$WORK/expected-tail.dump" "$WORK/t2-tail.dump" | sed 's/^/  /'
[ "${PIPESTATUS[0]}" = 0 ] \
  && ok "T2 board after batch-by-batch backup catch-up equals editor reference at batch $TAIL" \
  || bad "T2 switched-tail board mismatch"

# --------------------------------------------- Phase 4: keep editing live
for _ in $(seq 1 "$POST"); do ed PUTBATCH 32 4096; sleep 0.05; done
FINAL=$((TAIL + POST))
"$T" wait-cursor "$PORT_SVC" 1 "$FINAL" 15000 >/dev/null
"$T" wait-cursor "$PORT_SVC" 2 "$FINAL" 15000 >/dev/null
mark "post-switch $POST batches delivered; both cursors at $FINAL"

ed CHECKPOINT "$WORK/expected-final.dump"
ed LAT "$WORK/lat.csv"
ed QUIT
for _ in $(seq 1 100); do
  [ -s "$WORK/expected-final.dump" ] && [ -s "$WORK/lat.csv" ] && break
  sleep 0.05
done
sleep 0.3

# ------------------------------------------------------- content checks
"$T" ctrl "$CP1" DUMP >"$WORK/t1-final.dump" 2>/dev/null || true
"$T" ctrl "$CP2" DUMP >"$WORK/t2-final.dump" 2>/dev/null || true
echo "  --- final content verification ---"
"$V" board "$WORK/expected-final.dump" "$WORK/t1-final.dump" | sed 's/^/  /'
[ "${PIPESTATUS[0]}" = 0 ] && ok "T1 (never switched) final board matches reference" || bad "T1 final board mismatch"
"$V" board "$WORK/expected-final.dump" "$WORK/t2-final.dump" | sed 's/^/  /'
[ "${PIPESTATUS[0]}" = 0 ] && ok "T2 (via backup line) final board matches reference" || bad "T2 final board mismatch"
"$V" seq "$WORK/t1.ev" "1..$FINAL" | sed 's/^/  /'
[ "${PIPESTATUS[0]}" = 0 ] && ok "T1 event stream strict 1..$FINAL (primary line)" || bad "T1 ordering broken"
"$V" seq "$WORK/t2.ev" "1..$FINAL" | sed 's/^/  /'
[ "${PIPESTATUS[0]}" = 0 ] \
  && ok "T2 event stream strict 1..$FINAL with NO snapshot jump (batch-by-batch from original picture)" \
  || bad "T2 ordering/gap broken over backup catch-up"
grep -q 'LINE_SWITCH_DONE line=backup' "$WORK/t2.ev" \
  && ok "T2 logged the data-line handoff to backup" || bad "no LINE_SWITCH_DONE event for T2"
grep -q '^BACKUP_STANDBY connected port=' "$WORK/t2.ev" \
  && ok "T2 logged a clean control-only backup standby record before switching" \
  || bad "no clean BACKUP_STANDBY event (possible interleaved event log)"
grep -q "^WORKER_START id=2 primary=$PP2 backup=$PPB" "$WORK/t2.ev" \
  && ok "T2 event log header records both line endpoints without interleaving" \
  || bad "T2 event log startup records malformed/interleaved"

# ------------------------------------------------- line attribution checks
l1=$(metric term1_line); l2=$(metric term2_line)
sw2=$(metric term2_switches)
b1polls=$(metric term1_backup_polls); b1bytes=$(metric term1_backup_batch_bytes)
b2frames=$(metric term2_backup_batch_frames); b2bytes=$(metric term2_backup_batch_bytes)
p2age=$(metric term2_primary_poll_age_ms)
echo "  --- line attribution ---"
echo "  T1: line=$l1 primary_polls=$(metric term1_primary_polls) backup_polls=$b1polls backup_body=$b1bytes"
echo "  T2: line=$l2 primary_polls=$(metric term2_primary_polls) primary_age_ms=$p2age" \
     "backup_polls=$(metric term2_backup_polls) backup_frames=$b2frames backup_body=$b2bytes"
[ "$l1" = "0" ] && ok "only the stalled terminal was switched: T1 remains on primary" \
  || bad "T1 unexpectedly on line=$l1"
if [ "$SW_VIA" = "ctrl" ]; then
  t2line_state=$(tstate "$CP2" | sed -n 's/.* LINE \([a-z]*\) WANT.*/\1/p' | head -1)
  t2ls=$(tstate "$CP2" | sed -n 's/.* LINE_SWITCHES \([0-9][0-9]*\).*/\1/p' | head -1)
  [ "$l2" = "1" ] && [ "$t2line_state" = "backup" ] && [ "${t2ls:-0}" -ge 1 ] \
    && ok "T2 is active on backup via direct ctrl handoff (terminal LINE_SWITCHES=$t2ls, service line=$l2)" \
    || bad "T2 ctrl switch not reflected: service line=$l2 state_line=$t2line_state terminal_switches=$t2ls"
else
  [ "$l2" = "1" ] && [ "${sw2:-0}" -ge 1 ] \
    && ok "T2 is active on backup line (service switch count=$sw2)" \
    || bad "T2 not active on backup: line=$l2 switches=$sw2"
fi
[ "${b1polls:-0}" = "0" ] && [ "${b1bytes:-x}" = "0" ] \
  && ok "the untouched T1 never sent data traffic over the backup line" \
  || bad "T1 backup data traffic: polls=$b1polls bytes=$b1bytes"
[ "${b2frames:-0}" -ge "$NFAIL" ] && [ "${b2bytes:-0}" -gt 0 ] \
  && ok "backup line delivered the owed $NFAIL+ batches as subtitle bodies only after switch ($b2frames frames, $b2bytes B)" \
  || bad "backup delivery counters wrong: frames=$b2frames bytes=$b2bytes"
[ "${p2age:-0}" -ge 1500 ] || [ "${p2age:-0}" = "-1" ] \
  && ok "T2 old primary line never resumed (primary data age=${p2age}ms at end)" \
  || note "T2 primary data age at end = ${p2age}ms (line may have had late traffic)"

# ------------------------------------------------------- write latency SLA
echo "  --- editor write latency (all batches, direct to service) ---"
awk -F, 'NR>1{n++; if($2>mx)mx=$2; s+=$2; if($2>1000)o++; if(NR==2||$2<mn)mn=$2}
  END{printf "  writes=%d min=%dms avg=%dms max=%dms over_1s=%d\n", n, mn, s/n, mx, o+0;
      exit (o>0 || mx>1000)?1:0}' "$WORK/lat.csv"
LAT_RC=$?
[ "$LAT_RC" = 0 ] && ok "every write succeeded with latency < 1000 ms" \
  || bad "at least one editor write exceeded 1000 ms"

# --------------------------------------------- no-restart / PID continuity
# The spec's no-restart clause covers the service and the two terminals; the
# editor is a scripted desk that exits normally after QUIT, and the proxies/
# watchdog are harness infrastructure, so they are not part of this check.
for pair in "service:$SVC_PID" "terminal1:$T1_PID" "terminal2:$T2_PID"; do
  name=${pair%%:*}; pid=${pair##*:}
  if kill -0 "$pid" 2>/dev/null; then ok "$name pid=$pid stayed alive for the whole run (no restart)";
  else bad "$name pid=$pid exited (possible restart/crash)"; fi
done
[ "$(pgrep -x service | wc -l)" -eq 1 ] && ok "exactly one service process exists (service not restarted)" \
  || bad "service process count=$(pgrep -x service | wc -l)"
[ "$(pgrep -x terminal | wc -l)" -eq 2 ] && ok "exactly two terminal processes exist (both ends not restarted)" \
  || bad "terminal process count=$(pgrep -x terminal | wc -l)"
grep -q 'primary line listening' "$WORK/svc.log" && grep -q 'backup line listening' "$WORK/svc.log" \
  && ok "single service process serves both primary and backup listeners" || bad "service listener log incomplete"

# ------------------------------------------------------------- evidence
echo
echo "================ TIMING ================"
sed 's/^/  /' "$WORK/timing.log"
echo
echo "================ WATCHDOG EVIDENCE (tail) ================"
grep -E 'TERM_DIAG|LINE_SWITCH|DIAGNOSIS=STUCK' "$WORK/watchdog.log" | tail -12 | sed 's/^/  /'
echo
echo "================ PROXY STATUS (final) ================"
for pc in "$PC1" "$PC2" "$PCB"; do "$T" ctrl "$pc" STATUS 2>/dev/null | sed 's/^/  /'; done
echo
echo "================ DATA DIR ================"
"$T" dirsize "$WORK/data" | awk '{printf "  data dir logical size: %d B\n", $1}'
echo "  logs: $WORK/{svc,t1,t2,watchdog,proxy-p1,proxy-p2,proxy-pb}.log"

echo
echo "================ BACKUP LINE SUMMARY ================"
echo "  switch-to-tail measured: ${SW_MS} ms / limit ${TAIL_LIMIT_MS} ms"
echo "  T1 end-of-burst lag: ${lag1} batches / limit ${LAG_LIMIT}"
echo "  PASS=$PASS FAIL=$FAIL"
[ "$FAIL" = 0 ]
