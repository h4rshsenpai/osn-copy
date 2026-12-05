# Distributed Compute Cluster: Worker Job Runner (Section 5)

This is the part of the worker that actually runs jobs: it isolates them,
limits them, captures their output, cancels them, measures them and explains
why they died. The scheduler and networking sections plug into it through
the callbacks in `worker/job_runner.h`.

## Layout

| Path | What it does |
|---|---|
| `common/log.[ch]` | `log_line()`, the single timestamped logger (Section 7) |
| `common/job.[ch]` | Job states, kill reasons, job spec / telemetry / result structs shared by all programs |
| `worker/sandbox.[ch]` | 5A: job directory, `chown`, drop to `nobody`, `RLIMIT_CPU/AS/NPROC`; 5B: output redirect |
| `worker/job_runner.[ch]` | `fork()` + `execvp()`, monitor thread: reaping, wall-clock deadline, RSS watchdog, output streaming, cancel |
| `worker/telemetry.[ch]` | 5D: live RSS / page faults / CPU time (`proc_pidinfo` on macOS, `/proc` on Linux) |
| `worker/diagnosis.[ch]` | 5E: turns a `waitpid()` status into plain words |
| `tools/jobctl.c` | Local harness that drives the job runner without a scheduler |
| `tests/progs/` | Small programs that misbehave on purpose |
| `tests/run_tests.sh` | Automated smoke tests (`make check`) |

## Build and test

```sh
make            # builds ./jobctl and tests/bin/*
make check      # runs the smoke tests
sudo make check # same, with privilege dropping to nobody
```

## Trying it by hand

```sh
sudo ./jobctl
jobctl> run 1 -ram 100 -time 5 ./tests/bin/hello
jobctl> run 2 -ram 100 -time 3 ./tests/bin/infinite_loop
jobctl> run 3 -ram 80 -time 30 ./tests/bin/memleak
jobctl> status 3
jobctl> run 4 -ram 100 -time 60 ./tests/bin/sleeper 60
jobctl> cancel 4
jobctl> run 5 -ram 100 -time 5 ./tests/bin/escape
jobctl> run 6 -ram 100 -time 5 ls -la
```

A program given as a path (contains `/`) is treated like a binary that was
transferred to the worker and is copied into the job directory. A bare name
such as `ls` is run through `PATH` without a copy.

## How a job runs

In the child, between `fork()` and `execvp()`, in this order:

1. `mkdir /tmp/osn_job_<id>`, `chdir` into it, copy the binary in, `chown` the directory to `nobody`
2. `setgroups`, `setgid`, `setuid` to `nobody` (verified: the child must not be able to regain root)
3. `setrlimit(RLIMIT_CPU, time)`: SIGXCPU at the soft limit, SIGKILL one second later
4. `setrlimit(RLIMIT_AS, ram MB)`
5. `setrlimit(RLIMIT_NPROC, 64)`
6. stdout/stderr go to `output.log`, stdin comes from `/dev/null`, other inherited fds are closed

If any step fails, the child writes the step and `errno` to a close-on-exec
pipe and exits. The parent reports that as the diagnosis instead of running
the job. EOF on the pipe means `execvp()` succeeded.

A single monitor thread wakes every 100 ms and:

- reaps finished jobs with `wait4(WNOHANG)`, so there are no zombies;
- samples live telemetry for each running job;
- SIGKILLs the job's process group when the wall-clock deadline passes, or when resident memory goes over `-ram`;
- every 500 ms, forwards new bytes of `output.log` through `on_output()`.

When a job ends, the rest of its output is sent first, then `on_finished()`
with the diagnosis and the final peak RAM and CPU time. After that,
`/tmp/osn_job_<id>` is deleted.

If the worker killed the job itself (timeout, memory, cancel, and later
preemption or migration), the result carries that reason instead of a bare
signal number.

## Platform notes

- **Root:** only root can switch users. Without `sudo`, the runner prints a
  warning and skips the `chown` and step 2. Jobs then run as you and can
  write to your home directory (the `escape` test shows this).
- **RLIMIT_NPROC** counts processes per *user*. All jobs run as `nobody`, so
  they share the budget of 64. Without `sudo` the limit applies to your own
  user, which usually already has more than 64 processes. A job's `fork()`
  then fails immediately (the `forker` test shows this).
- **macOS ignores RLIMIT_AS.** The RSS watchdog enforces `-ram` there. It
  runs on Linux too, where the address-space limit normally triggers first.
  macOS compresses memory, so RSS can be lower than what a program
  allocated.
- **First run on macOS:** a freshly copied binary is scanned before its
  first exec, which can take about a second. That time counts toward `-time`.
- Integer division by zero does not trap on ARM, so `tests/progs/fpe.c`
  raises SIGFPE itself when the division doesn't trap.
- The worker must not set `SIGCHLD` to `SIG_IGN`, otherwise `wait4()`
  cannot collect exit statuses.
