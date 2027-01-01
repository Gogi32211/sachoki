#!/bin/bash
# What update_all.sh must do when the 1H/4H trust gate fails.
#
# On 2026-09-22 the dual writer returned NOT PASS and exited 2, and eight downstream stages then
# built a derived layer on a store the gate had just refused to certify — because every stage was
# written as `command || echo "⚠ failed"`, which turns an exit code into a sentence. The opposite
# reflex is just as bad: killing the run would have cost the independent stages too.
#
# So the contract is dependency-aware: skip what READS the 1H/4H canonical, run everything else,
# and FAILED only when the 1D bars themselves were not updated. The two GEX loggers must NOT start:
# the options plan was cancelled on 2026-12-31 and has no replacement source. These tests stub every python
# call, so nothing touches a store or the vendor.
set -uo pipefail
ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
PASS=0; FAIL=0
ok(){ if [ "$1" = "1" ]; then echo "  ✓ $2"; PASS=$((PASS+1)); else echo "  ✗ $2"; FAIL=$((FAIL+1)); fi; }
ran(){ grep -q "^$1\$" "$T/calls" && echo 1 || echo 0; }

no_gex(){
  ok "$([ "$(ran gex_edge_logger.py)" = "0" ] && echo 1 || echo 0)" "GEX edge logger NOT started (options plan cancelled)"
  ok "$([ "$(ran gex_daily_logger.py)" = "0" ] && echo 1 || echo 0)" "GEX daily logger NOT started"
}

setup(){
  T="$(mktemp -d)"; export T
  mkdir -p "$T/backend/.venv/bin" "$T/Library/Logs"
  cp "$ROOT/update_all.sh" "$T/update_all.sh"
  printf '#!/bin/bash\nexit 0\n' > "$T/update_db.sh"; chmod +x "$T/update_db.sh"
  # stub interpreter: records the script name, and fails the one named in FAIL_SCRIPT
  cat > "$T/backend/.venv/bin/python" <<'PY'
#!/bin/bash
s=""
for a in "$@"; do case "$a" in *.py) s="$(basename "$a")"; break;; esac; done
[ -n "$s" ] && echo "$s" >> "$T/calls"
if [ "$s" = "${FAIL_SCRIPT:-}" ]; then exit "${FAIL_CODE:-2}"; fi
exit 0
PY
  chmod +x "$T/backend/.venv/bin/python"
  # stub curl + own lock (2026-12-26): the script used to reach the LIVE backend (POST edge-refresh-intraday, minutes of work) and held the real nightly lock
  mkdir -p "$T/stub"; printf '#!/bin/bash\necho "curl $*" >> "$T/curl_calls"\nexit 0\n' > "$T/stub/curl"; chmod +x "$T/stub/curl"
  : > "$T/calls"
}
run(){ ( export HOME="$T" PATH="$T/stub:$PATH" SACHOKI_UPDATE_LOCK="$T/update.lock"; cd "$T" && BACKEND_PORT="${BACKEND_PORT:-8080}" bash ./update_all.sh ); echo $? > "$T/rc"; }

echo "── 1 · trust gate PASSES: everything runs, status PASS ──"
setup; FAIL_SCRIPT="" run
ok "$(ran update_intraday_db.py)" "dual writer ran"
ok "$(ran backfill_intraday_fwd.py)" "1H/4H forward labels ran"
ok "$(ran lbal_build.py)" "LBAL ran"
ok "$(ran anatomy_build.py)" "anatomy ran"
ok "$(ran shape_ctx_build.py)" "SHAPE_CTX ran"
no_gex
ok "$(grep -qc 'STATUS: PASS' "$T/Library/Logs/sachoki_update.log" && echo 1 || echo 0)" "status line says PASS"
ok "$([ "$(cat "$T/rc")" = "0" ] && echo 1 || echo 0)" "exit 0"

echo "── 2 · trust gate FAILS: dependents skipped, independents still run ──"
setup; FAIL_SCRIPT="update_intraday_db.py" FAIL_CODE=2 run
ok "$([ "$(ran backfill_intraday_fwd.py)" = "0" ] && echo 1 || echo 0)" "forward labels SKIPPED (read 1H/4H)"
ok "$([ "$(ran lbal_build.py)" = "0" ] && echo 1 || echo 0)" "LBAL SKIPPED (ATTACHes studio_1h)"
ok "$([ "$(ran anatomy_build.py)" = "0" ] && echo 1 || echo 0)" "anatomy SKIPPED (opens studio_1h)"
ok "$(ran build_15m_base.py)" "15m base STILL RAN (independent)"
ok "$(ran derive_intraday.py)" "15m enriched STILL RAN (independent)"
ok "$(ran shape_ctx_build.py)" "SHAPE_CTX STILL RAN (1D only)"
no_gex
ok "$(grep -q 'GEX' "$T/Library/Logs/sachoki_update.log" && echo 0 || echo 1)" "the log does not claim that GEX ran"
ok "$(grep -qc 'STATUS: DEGRADED' "$T/Library/Logs/sachoki_update.log" && echo 1 || echo 0)" "status line says DEGRADED"
ok "$([ "$(cat "$T/rc")" = "3" ] && echo 1 || echo 0)" "exit 3"
ok "$(grep -qc 'TRUST GATE FAILED' "$T/Library/Logs/sachoki_update.log" && echo 1 || echo 0)" "the gate failure is stated, not implied"

echo "── 3 · 1D update fails: the whole night is FAILED, not merely degraded ──"
setup; printf '#!/bin/bash\nexit 1\n' > "$T/update_db.sh"; FAIL_SCRIPT="" run
ok "$(grep -qc 'STATUS: FAILED' "$T/Library/Logs/sachoki_update.log" && echo 1 || echo 0)" "status line says FAILED"
ok "$(grep -qc 'reason: 1D delta failed' "$T/Library/Logs/sachoki_update.log" && echo 1 || echo 0)" "the reason is stated"
ok "$([ "$(cat "$T/rc")" = "1" ] && echo 1 || echo 0)" "exit 1"
ok "$(ran lbal_build.py)" "the 1H branch still ran"
no_gex

echo
echo "passed $PASS · failed $FAIL"
[ "$FAIL" = "0" ]
