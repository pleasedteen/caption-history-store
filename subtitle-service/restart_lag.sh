#!/usr/bin/env bash
# restart_lag.sh — prove resume from each terminal's confirmed cursor when
# the service restarts while BOTH terminals are behind (the hard case the
# spec calls out: receipts are durable, so after a restart the desk can keep
# publishing and every terminal resumes from its own persisted cursor).
set -uo pipefail
ROOT="$(cd "$(dirname "$0")" && pwd)"
BIN="$ROOT/build"; WORK="$ROOT/work/restart-lag"
PORT=7310; C1=7321; C2=7322
rm -rf "$WORK"; mkdir -p "$WORK"
PASS=0; FAIL=0
ok(){ printf '  \033[32m[PASS]\033[0m %s\n' "$*"; PASS=$((PASS+1)); }
bad(){ printf '  \033[31m[FAIL]\033[0m %s\n' "$*"; FAIL=$((FAIL+1)); }
cleanup(){ pkill -x service; pkill -x terminal; pkill -x editor; }
trap cleanup EXIT

"$BIN/service" --port "$PORT" --dir "$WORK/data" >"$WORK/svc.log" 2>&1 &
for _ in $(seq 1 100); do "$BIN/tool" state "$PORT" >/dev/null 2>&1 && break; sleep 0.05; done
"$BIN/terminal" --id 1 --port "$PORT" --ctrl "$C1" --events "$WORK/t1.ev" >"$WORK/t1.log" 2>&1 &
"$BIN/terminal" --id 2 --port "$PORT" --ctrl "$C2" --events "$WORK/t2.ev" >"$WORK/t2.log" 2>&1 &
sleep 0.4

rm -f "$WORK/ed.fifo"; mkfifo "$WORK/ed.fifo"
"$BIN/editor" --port "$PORT" --seed 42 <"$WORK/ed.fifo" >"$WORK/ed.log" 2>&1 &
exec 9>"$WORK/ed.fifo"

# 60 batches, then stop BOTH terminals while more batches land
for _ in $(seq 1 60); do printf 'PUTBATCH 32\n' >&9; sleep 0.05; done
"$BIN/tool" ctrl "$C1" STOP >/dev/null
"$BIN/tool" ctrl "$C2" STOP >/dev/null
sleep 0.5
for _ in $(seq 1 40); do printf 'PUTBATCH 32\n' >&9; sleep 0.05; done   # 61..100
printf 'CHECKPOINT %s/exp.dump\n' "$WORK" >&9
sleep 0.3

# cursors persisted before restart must be <= 60 (whatever each confirmed)
"$BIN/tool" metrics "$PORT" | grep -E 'term[12]_cursor' | sed 's/^/  before restart: /'

# hard kill (SIGKILL) proves durability, not graceful shutdown
PID=$(pgrep -x service | head -1)
kill -KILL "$PID"
for _ in $(seq 1 40); do kill -0 "$PID" 2>/dev/null || break; sleep 0.05; done
echo "  service SIGKILLed; restarting on same data dir"
"$BIN/service" --port "$PORT" --dir "$WORK/data" >>"$WORK/svc2.log" 2>&1 &
for _ in $(seq 1 100); do "$BIN/tool" state "$PORT" >/dev/null 2>&1 && break; sleep 0.05; done
grep -E 'restored|replay' "$WORK/svc2.log" | sed 's/^/  /'

# keep publishing across the restart
for _ in $(seq 1 30); do printf 'PUTBATCH 32\n' >&9; sleep 0.05; done   # 101..130
# terminals come back online and must drain everything from their cursor
"$BIN/tool" ctrl "$C1" RESUME >/dev/null
"$BIN/tool" ctrl "$C2" RESUME >/dev/null
"$BIN/tool" wait-cursor "$PORT" 1 130 20000 >/dev/null
"$BIN/tool" wait-cursor "$PORT" 2 130 20000 >/dev/null
for _ in $(seq 1 20); do printf 'PUTBATCH 32\n' >&9; sleep 0.05; done   # 131..150
printf 'CHECKPOINT %s/final.dump\nLAT %s/lat.csv\nQUIT\n' "$WORK" "$WORK" >&9
sleep 1
"$BIN/tool" wait-cursor "$PORT" 1 150 15000 >/dev/null
"$BIN/tool" wait-cursor "$PORT" 2 150 15000 >/dev/null

"$BIN/tool" ctrl "$C1" DUMP >"$WORK/t1.dump"
"$BIN/tool" ctrl "$C2" DUMP >"$WORK/t2.dump"
"$BIN/verify" board "$WORK/final.dump" "$WORK/t1.dump" | sed 's/^/  /'
[ "${PIPESTATUS[0]}" = 0 ] && ok "T1 board correct after kill-restart" || bad "T1 board"
"$BIN/verify" board "$WORK/final.dump" "$WORK/t2.dump" | sed 's/^/  /'
[ "${PIPESTATUS[0]}" = 0 ] && ok "T2 board correct after kill-restart" || bad "T2 board"
"$BIN/verify" seq "$WORK/t1.ev" 1..150 | sed 's/^/  /'
[ "${PIPESTATUS[0]}" = 0 ] && ok "T1 no gaps/dups across restart" || bad "T1 seq"
"$BIN/verify" seq "$WORK/t2.ev" 1..150 | sed 's/^/  /'
[ "${PIPESTATUS[0]}" = 0 ] && ok "T2 no gaps/dups across restart" || bad "T2 seq"
exec 9>&-
echo "  RESTART-LAG PASS=$PASS FAIL=$FAIL"
[ "$FAIL" = 0 ]
