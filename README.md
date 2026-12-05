# courseproject

## Requirements

- A C compiler that supports C23 (GCC 14+ or Clang 18+)
- [Meson](https://mesonbuild.com/) and [Ninja](https://ninja-build.org/)

On Fedora:

```sh
sudo dnf install gcc meson ninja-build
```

On Ubuntu/Debian:

```sh
sudo apt install build-essential meson ninja-build
```

## Building

Run these from the **repository root**, not from inside `build/`:

```sh
meson setup build        # one-time: configures the build directory
meson compile -C build   # or: ninja -C build
```

This creates three binaries: `build/scheduler`, `build/worker` and `build/client`.

After editing source files, just run `meson compile -C build` again.
You only need to run `meson setup` again if the `build/` directory is deleted.

> If `build/` exists but has no `build.ninja` in it, it was never configured.
> Delete it and run `meson setup build` again from the repo root.

## Running

```sh
./build/scheduler <port> <FIFO|PRIORITY> [-discovery-port <port>]
sudo ./build/worker [<scheduler_ip> <scheduler_port>] -cores <num> -ram <MB> [-gpu <num>] [-discovery-port <port>]
./build/client [<scheduler_ip> <scheduler_port>] [-user <username>] [-discovery-port <port>]
```

Workers and clients find the scheduler with a UDP broadcast on the discovery
port (default 9999); the ip/port on their command line is only a fallback.
Without `sudo` the worker warns and runs jobs without dropping privileges.

Several workers on one machine each need their own cache folder:

```sh
OSN_CACHE_DIR=/tmp/w1cache ./build/worker -cores 2 -ram 1024
OSN_CACHE_DIR=/tmp/w2cache OSN_CACHE_SIZE_MB=2 ./build/worker -cores 2 -ram 1024
```

Type `drain` (or press Ctrl+C) in a worker to let it finish its jobs and leave.

## Client commands

| Command | What it does |
|---|---|
| `nodes` | every worker: state, free/total cores, RAM, GPUs, running jobs |
| `submit <binary> -cores N -ram MB -time S -prio 1-3 [flags] [-- args]` | submit a job (or a cron template with `-every`) |
| `status <job_id>` | state, worker, live RAM / page faults / CPU time, checkpoint, failure reason |
| `logs <job_id> [-f]` | output so far; `-f` follows it live until the job ends or Ctrl+C |
| `cancel <job_id>` | cancel a QUEUED, WAITING or RUNNING job |
| `migrate <job_id>` | stop a RUNNING job and resume it from its checkpoint on another worker |
| `crons` / `cancel-cron <id>` | list cron templates / stop future copies of one |

Optional submit flags: `-gpu N`, `-depends-on 1,2,g3` (jobs, or every job in a
group at submit time), `-group N`, `-preemptible`, `-every S`.

`<binary>` is either a path the scheduler can read (it is hashed, sent to the
worker once and cached there) or a bare command found in `PATH`, like `ls`.

## Layout

| Path | What it does |
|---|---|
| `common.[ch]`, `messages.h` | framing (`u32 len, u8 type, payload`), encoders, message types: shared by all three programs |
| `src/scheduler/main.c` | event loop (`select()` over every socket, at least one scheduling pass a second) |
| `src/scheduler/policy.c` | the scheduling pass: aging, ordering, preempt hold, quota, match, choose, preempt |
| `src/scheduler/jobs.c`, `deps.c` | submit (bounded queue of 1024), status, dependencies and groups |
| `src/scheduler/job_events.c` | job state changes reported by workers, `[Event]`s to job owners |
| `src/scheduler/heartbeat.c` | worker heartbeats, SUSPECTED/DEAD, job rescue with a retry limit of 3 |
| `src/scheduler/control.c`, `preempt.c` | cancel, migrate, checkpoints; preemption |
| `src/scheduler/binaries.c`, `cron.c` | program hashing and per-worker cache tracking; cron templates |
| `src/client/` | discovery, login and reconnect, the `client>` prompt and commands |
| `Worker/` | the worker: networking (`worker.c`), sandboxed job runner, telemetry, cache. See `Worker/README.md` |
