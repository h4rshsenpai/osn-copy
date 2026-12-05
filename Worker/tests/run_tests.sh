#!/usr/bin/env bash
# Smoke tests for the worker's job runner (Section 5), driven through jobctl.
# Usage: make check        (or: sudo ./tests/run_tests.sh  to test privilege dropping)
set -u
cd "$(dirname "$0")/.."

OUT=$(mktemp)
trap 'rm -f "$OUT"' EXIT

./jobctl >"$OUT" 2>&1 <<'EOF'
run 901 -ram 100 -time 10 ./tests/bin/hello
run 902 -ram 100 -time 10 does_not_exist_cmd
run 903 -ram 100 -time 10 ./tests/bin/segfault
run 904 -ram 100 -time 10 ./tests/bin/fpe
run 905 -ram 100 -time 10 ./tests/bin/exit_code 3
run 906 -ram 100 -time 2 ./tests/bin/sleeper 20
run 907 -ram 100 -time 3 ./tests/bin/infinite_loop
run 908 -ram 100 -time 30 ./tests/bin/sleeper 30
run 909 -ram 60 -time 30 ./tests/bin/memleak
run 910 -ram 100 -time 10 ls
sleep 2
cancel 908
wait
quit
EOF

PASS=0
FAIL=0

expect() { # <description> <extended regex>
    if grep -Eq -- "$2" "$OUT"; then
        echo "PASS  $1"; PASS=$((PASS + 1))
    else
        echo "FAIL  $1   (wanted: $2)"; FAIL=$((FAIL + 1))
    fi
}

expect "binary file runs and completes"        "Job 901 RUNNING -> COMPLETED"
expect "stdout is captured and forwarded"      "\[Job 901 output\] Hello from job"
expect "stderr is captured too"                "\[Job 901 output\] this line went to stderr"
expect "job runs in /tmp/osn_job_<id>"         "\[Job 901 output\] cwd: (/private)?/tmp/osn_job_901"
expect "missing command -> exit 127"           "Job 902 Failed. Diagnosis: Exited with code 127 \(command not found\)"
expect "SIGSEGV is explained"                  "Job 903 Failed. Diagnosis: Terminated by signal 11 \(SIGSEGV - Segmentation Fault\)"
expect "SIGFPE is explained"                   "Job 904 Failed. Diagnosis: Terminated by signal 8 \(SIGFPE - Floating Point Exception\)"
expect "non-zero exit code is reported"        "Job 905 Failed. Diagnosis: Exited with code 3"
expect "sleeping job hits wall-clock deadline" "Job 906 Failed. Diagnosis: Wall-clock timeout exceeded \(2s limit\)"
expect "output streams while job runs"         "\[Job 906 output\] tick 1/20"
expect "CPU-bound job hits the time limit"     "Job 907 Failed. Diagnosis: Wall-clock timeout exceeded \(3s limit\)"
expect "running job can be cancelled"          "Job 908 RUNNING -> CANCELLED"
expect "memory limit is enforced"              "Job 909 Failed. Diagnosis: (Memory limit exceeded|Exited with code 1)"
expect "PATH command runs without a copy"      "Job 910 RUNNING -> COMPLETED"

# Nothing a job prints may appear unprefixed (i.e. in the worker's own output).
if grep -Ev '^\[|^  \[Job [0-9]+ output\]' "$OUT" | grep -Eq 'Hello from job|tick [0-9]|allocated [0-9]'; then
    echo "FAIL  job output leaked into the worker terminal"; FAIL=$((FAIL + 1))
else
    echo "PASS  no job output leaked into the worker terminal"; PASS=$((PASS + 1))
fi

if ls -d /tmp/osn_job_90[0-9] /tmp/osn_job_910 >/dev/null 2>&1; then
    echo "FAIL  job directories were not cleaned up"; FAIL=$((FAIL + 1))
else
    echo "PASS  job directories cleaned up"; PASS=$((PASS + 1))
fi

if pgrep -f 'tests/bin/|osn_job_' >/dev/null 2>&1; then
    echo "FAIL  stray job processes left behind"; FAIL=$((FAIL + 1))
else
    echo "PASS  no stray job processes"; PASS=$((PASS + 1))
fi

echo
echo "$PASS passed, $FAIL failed"
if [ "$FAIL" -ne 0 ]; then
    echo "--- jobctl output ---"
    cat "$OUT"
    exit 1
fi
