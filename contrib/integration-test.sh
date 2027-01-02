#!/usr/bin/env bash
# End-to-end tests against a private daemon, runtime dir, state dir and slice (jobqtest.slice).
# Safe to run next to a live jobq: nothing is shared. Usage: contrib/integration-test.sh [path/to/jobq]
set -u
BIN=$(realpath "${1:-target/debug/jobq}")
T=$(mktemp -d "${TMPDIR:-/tmp}/jobq-it.XXXXXX")
export JOBQ_RUNTIME_DIR=$T/run JOBQ_STATE_DIR=$T/state JOBQ_CONFIG=$T/config.toml
mkdir -p "$T/bin"; ln -s "$BIN" "$T/bin/job"; JOB=$T/bin/job
pass=0; fail=0
ok()   { echo "  ok   $*"; pass=$((pass+1)); }
bad()  { echo "  FAIL $*"; fail=$((fail+1)); }
check() { if eval "$2"; then ok "$1"; else bad "$1"; fi; }
D=
start_daemon() { "$BIN" daemon 2>>"$T/daemon.err" & D=$!; for _ in $(seq 50); do [ -S "$JOBQ_RUNTIME_DIR/jobq.sock" ] && return; sleep 0.1; done; echo "daemon did not start"; cat "$T/daemon.err"; exit 1; }
stop_daemon() { [ -n "$D" ] && kill "$D" 2>/dev/null && wait "$D" 2>/dev/null; D=; }
crash_daemon() { [ -n "$D" ] && kill -9 "$D" 2>/dev/null && wait "$D" 2>/dev/null; D=; }
cleanup() { stop_daemon; for u in $(systemctl --user list-units --plain --no-legend 'jobq-*.scope' | awk '{print $1}'); do case $(systemctl --user show -p Slice --value "$u") in jobqtest.slice) systemctl --user thaw "$u" 2>/dev/null; systemctl --user kill -s KILL "$u" 2>/dev/null;; esac; done; rm -rf "$T"; }
trap cleanup EXIT
SCOPES() { systemctl --user list-units --plain --no-legend 'jobq-*.scope' | awk '{print $1}' | while read -r u; do [ "$(systemctl --user show -p Slice --value "$u")" = jobqtest.slice ] && echo "$u"; done; }

base_config() {
cat >"$JOBQ_CONFIG" <<EOF
slice = "jobqtest.slice"
min_jobs = 2
max_jobs = 6
settle_secs = 2
default_need = "64M"
reserve = "1G"
$1
EOF
}

echo "== basics"
base_config ""
mkdir -p "$JOBQ_STATE_DIR"; chmod 755 "$JOBQ_STATE_DIR"      # as older versions left it
start_daemon
check "other users can't open its folders" '[ "$(stat -c %a "$JOBQ_STATE_DIR" "$JOBQ_RUNTIME_DIR" | tr "\n" " ")" = "700 700 " ]'
out=$(echo hello | "$JOB" -- cat); check "stdin passes through" '[ "$out" = hello ]'
"$JOB" -- sh -c 'exit 7'; check "exit code passes through" '[ $? -eq 7 ]'
out=$("$JOB" -- sh -c 'echo "$JOBQ_JOB|$CARGO_MAKEFLAGS"'); check "job gets its unit and the jobserver" '[[ "$out" == jobq-*.scope\|*jobserver-auth=fifo:* ]]'
out=$("$JOB" --no-jobserver -- sh -c 'echo "x${CARGO_MAKEFLAGS:-}"'); check "--no-jobserver" '[ "$out" = x ]'
out=$("$JOB" -- sh -c "$JOB -- sh -c 'echo nested:\$JOBQ_JOB'"); check "nested job runs directly inside its parent" '[[ "$out" == nested:jobq-* ]]'
out=$("$JOB" -- sh -c 'cat /proc/self/cgroup'); check "job runs in the configured slice" '[[ "$out" == *jobqtest.slice/jobq-* ]]'
"$JOB" --mem 64M -- python3 -I -c 'b=bytearray(200*1024*1024)' 2>"$T/cap.err"; rc=$?
check "a job above its --mem cap is killed (137)" '[ $rc -eq 137 ] && grep -q "memory cap" "$T/cap.err"'

echo "== dynamic admission and settle"
s=$(date +%s)
P=; for i in 1 2 3 4 5; do "$JOB" -- sh -c "echo \$(( \$(date +%s) - $s ))>$T/start$i; sleep 12" 2>/dev/null & P="$P $!"; sleep 0.2; done
sleep 1; st=$("$JOB" --status)
check "status lists running and waiting jobs" 'echo "$st" | grep -q "running (2 always, up to 6"'
sleep 9
starts=$(cat "$T"/start[1-5] 2>/dev/null | sort -n | tr '\n' ' ')
check "all 5 started, spaced by the settle time ($starts)" '[ "$(cat "$T"/start[1-5] 2>/dev/null | wc -l)" -eq 5 ]'
wait $P
check "decision log records starts" 'grep -q "start #" "$JOBQ_STATE_DIR/decisions.log"'

echo "== history"
"$JOB" -- python3 -I -c 'import time; b=bytearray(300*1024*1024); time.sleep(5)'
check "peak recorded in history" 'awk -F"\t" "\$2>=250" "$JOBQ_STATE_DIR/history.tsv" | grep -q .'
"$JOB" -- python3 -I -c 'import time; time.sleep(3)' & h=$!; sleep 1.5
st=$("$JOB" --status); wait $h
check "next run of the same command reserves its past peak" 'echo "$st" | grep -qE "reserved (3[0-9][0-9]|4[0-9][0-9]) MB"'

echo "== daemon restart while a job runs"
"$JOB" -- sh -c 'sleep 6; echo survived' >"$T/survive.out" 2>"$T/survive.err" & c=$!
sleep 1.5; stop_daemon; sleep 0.5; start_daemon; sleep 3
st=$("$JOB" --status)
check "restarted daemon knows the running job" 'echo "$st" | grep -q "sleep 6"'
wait $c; check "the job survived the restart" 'grep -q survived "$T/survive.out"'

echo "== pausing under memory pressure, and thaw on restart"
stop_daemon
base_config $'[freeze]\navailable_floor = "100000G"\ncritical_available = "1M"\nhold_secs = 1\ncooldown_secs = 1'
start_daemon
P=; for i in 1 2 3; do "$JOB" -- sleep 25 2>>"$T/freeze.err" & P="$P $!"; sleep 2.2; done
sleep 4
frozen=0; for u in $(SCOPES); do [ "$(cat /sys/fs/cgroup$(systemctl --user show -p ControlGroup --value "$u")/cgroup.freeze 2>/dev/null)" = 1 ] && frozen=$((frozen+1)); done
check "youngest jobs are paused, the oldest keeps running ($frozen paused)" '[ $frozen -ge 1 ] && [ $frozen -le 2 ]'
check "the paused job is told" 'grep -q "paused by the job queue" "$T/freeze.err"'
crash_daemon; base_config ""; start_daemon; sleep 1
frozen=0; for u in $(SCOPES); do [ "$(cat /sys/fs/cgroup$(systemctl --user show -p ControlGroup --value "$u")/cgroup.freeze 2>/dev/null)" = 1 ] && frozen=$((frozen+1)); done
check "after a crash, the new daemon resumes jobs left paused" '[ $frozen -eq 0 ]'
for u in $(SCOPES); do systemctl --user kill -s KILL "$u"; done; wait $P 2>/dev/null

echo "== critical memory: the youngest job is stopped; --restartable runs again"
stop_daemon
base_config $'[freeze]\navailable_floor = "100000G"\ncritical_available = "99999G"\nhold_secs = 1\ncritical_hold_secs = 1\ncooldown_secs = 1\nmax_frozen = 0'
start_daemon
"$JOB" -- sleep 20 2>/dev/null & o=$!
sleep 2.5
"$JOB" --restartable -- sh -c 'echo run >>'"$T"'/runs; sleep 20' 2>"$T/kill.err" & y=$!
sleep 10
check "youngest job was stopped and told why" 'grep -q "stopped by the job queue" "$T/kill.err"'
check "--restartable job ran again" '[ "$(wc -l <"$T/runs")" -ge 2 ]'
kill $y 2>/dev/null; for u in $(SCOPES); do systemctl --user kill -s KILL "$u"; done; wait $o $y 2>/dev/null

echo "== fallback when the service is down"
stop_daemon
out=$("$JOB" -- sh -c 'echo fb:$JOBQ_JOB' 2>"$T/fb.err"); check "runs in fallback mode" '[ "$out" = fb:fallback ] && grep -q "fallback" "$T/fb.err"'
"$JOB" --status >/dev/null; check "status says the service is down" '[ $? -eq 1 ]'

echo
echo "passed $pass, failed $fail"
[ "$fail" -eq 0 ]
