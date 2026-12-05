# Architecture

This project builds three binaries from one tree: `scheduler`, `client` and `worker`. This document covers the scheduler and the client (`src/`). The worker lives in `Worker/` and has its own `Worker/README.md`.

Section numbers such as "§4C" refer to `Course_Project.pdf`.

```
               UDP discovery (§2C)
  client  ─────────────────────────┐
    │                               ▼
    │  TCP (messages.h)        scheduler  ◄─── TCP ───  worker × N
    └──────────────────────►  (one select() loop, §4A)
```

## Layout and build

```
common.c / common.h   framing (send_message/recv_message), put_*/get_* codecs,
                      sched_log (§7), state-name strings. Linked into all three binaries
messages.h            every message type on the wire, shared with Worker/
src/shared/           protocol pieces both scheduler and client use
src/scheduler/        scheduler binary only
src/client/           client binary only
Worker/               worker binary (see Worker/README.md)
```

`meson.build` compiles each binary from its own folder plus `src/shared/` and `common.c`. The scheduler's include path never contains `src/client/` and the client's never contains `src/scheduler/`, so files with the same name on each side (`jobs.c`, `logs.c`, `discovery.c`, `main.c`) don't clash.

```
meson setup build && meson compile -C build
```

## Spec sections → files

| § | Topic | Scheduler (`src/scheduler/`) | Client (`src/client/`) | Elsewhere |
|---|---|---|---|---|
| 2A | Scheduler command line and startup | `main.c` | | |
| 2B | Worker registration (ID assignment) | `workers.c` (`handle_worker_register`) | | `Worker/` |
| 2C | UDP discovery | `discovery.c` | `discovery.c`, `main.c` (fallback address) | `shared/discovery.h` |
| 3 | Login | `session.c` | `main.c` (`valid_username`, `prompt_username`, `cmd_login`) | |
| 3 | Commands, submit flags, events | `jobs.c`, `main.c` (`nodes`), `job_events.c` (event fan-out) | `repl.c` (parsing and async events), `jobs.c` | `shared/job_event.*` |
| 4A | Concurrency model: one `select()` event loop, scheduling at least once a second | `main.c` | `main.c`, `repl.c` (`select()` on stdin and socket, reply queue) | |
| 4B | FIFO / PRIORITY and aging, the scheduling pass | `policy.c` | | |
| 4C | Heartbeats, SUSPECTED/DEAD, job rescue, retry limit | `heartbeat.c` | `repl.c` (`WORKER_STATUS_EVENT` warnings) | |
| 4D | Load-aware worker choice | `policy.c` (`less_busy`, `push_job_to_worker`) | | |
| 5C | Cancellation | `control.c` | `jobs.c` (`cmd_cancel`) | `Worker/` does the kill |
| 6 | Streaming logs, 64 KB per-job buffer | `logs.c` | `logs.c` | |
| 7 | Timestamped central logging | every `sched_log` call | | `common.c` (`sched_log`) |
| 9 | Graceful worker draining | `heartbeat.c` (`handle_worker_mark_draining`, `handle_worker_disconnect`), `workers.c` (`worker_fits` accepts only ALIVE) | `repl.c` (DRAINING event) | `Worker/` |
| 11 | Fair-share user quotas | `policy.c` (`quota_skip` and helpers) | | |
| 14 | Checkpoints and live migration | `control.c` (store checkpoint, migrate, requeue), `policy.c` (send checkpoint first, avoid the old worker) | `jobs.c` (`cmd_migrate`, checkpoint line in `cmd_status`) | `Worker/` |
| "Order of Scheduling Decisions" | Pass order | `policy.c` | | |

### Not in `src/`, or different from the spec

- **§8 dependencies and groups, §10 preemption, §12 cron jobs:** not implemented. The client has no `-depends-on`, `-group`, `-preemptible`, `-every`, `crons` or `cancel-cron`.
- **§13 executable caching (scheduler side):** `main.c` ignores `WORKER_CACHE_INVENTORY` and `WORKER_CACHE_MISSING`. `policy.c` always sends the full binary in `WORKER_START_JOB`, and worker choice doesn't use the "idle first" or "cached first" tiebreaks. Only CPU load, then running-job count, are used.
- **§4A queue capacity:** `MAX_JOBS` in `sched_state.h` is 64; the spec asks for 1024. Job slots are never freed, so the 64 counts every job since the scheduler started.

## Scheduler (`src/scheduler/`)

All state lives in a single `struct sched_state` (`sched_state.h`), and only one thread touches it: the `select()` loop in `main.c`. Per-job data is stored in parallel arrays indexed by `job_index(st, job)`.

| File | Role | § |
|---|---|---|
| `sched_state.h` | Data only: `struct sched_state` (clients, jobs, workers and per-job side arrays for cancels, checkpoints, migration and output), `worker_slot`, `job_checkpoint`, `job_output`, limits, `KILL_REASON_*`, and `job_index()`. | 4A, 9, 11, 14 |
| `main.c` | Parses the command line, prints the startup banner and binds the TCP listener. Answers `NODES_REQUEST`. `handle_client_message` dispatches each message type to its handler. The event loop runs `select()` over discovery, the listener and every connection, then calls `check_worker_heartbeats` and `schedule_pending_jobs` on every pass (at least once a second). `drop_connection` handles a socket that closed. | 2A, 3 (`nodes`), 4A |
| `session.h/.c` | Connection slots (clients and workers share them): `accept_client`, `find_client_index`, `handle_client_disconnect` (also clears pending cancel replies), `handle_login_request`, `client_display_name` for log lines. | 3 |
| `workers.h/.c` | Worker registry and resource accounting: `find_worker`, `find_worker_by_socket`, `worker_fits` (ALIVE and enough cores, RAM and GPU), `running_job_count`, `release_job` (returns resources), `handle_worker_register`, `send_kill_job`. | 2B, 4B step 2, 9 |
| `heartbeat.h/.c` | Worker health. `handle_worker_heartbeat` updates CPU load and turns SUSPECTED back into ALIVE. `check_worker_heartbeats`: 1 missed heartbeat → SUSPECTED, 3 missed → DEAD, then each RUNNING job goes LOST → QUEUED, or FAILED_PERMANENT after `MAX_JOB_ATTEMPTS`. Also handles draining and a worker disconnecting (a drained worker leaves, any other becomes SUSPECTED). Tells clients about every worker state change. | 4C, 9 |
| `policy.h/.c` | The scheduling pass, with `schedule_pending_jobs` as its only public function. *Which job:* `quota_skip` (§11), `fifo_next_job` (the oldest job blocks the rest), `priority_next_job` with `effective_priority` aging, and `log_priority_aging`. *Which worker:* `push_job_to_worker` picks the least busy worker that fits (`less_busy`), skips the worker a migrated job left (`skip_migrated_from`), sends the checkpoint before `WORKER_START_JOB`, logs the choice and reserves resources. | 4B, 4D, 11, 14 |
| `job_events.h/.c` | Job state changes. `handle_worker_job_event` applies worker-reported transitions and frees resources when a job ends; a RUNNING → QUEUED report is a migrate stop and goes to `requeue_stopped_job`. `forward_job_event` sends a `JOB_EVENT` to the owner's connections and ends `logs -f` follows. `announce_job_state` covers changes the scheduler makes itself: queued cancel, worker death, migrate requeue. `job_state_is_final`. | 3 (events), 4C |
| `jobs.h/.c` | `find_job`. `handle_submit_job` reads the executable from disk (`load_executable`) and queues the job, or returns 0 when the queue is full, the file can't be read or it's too large. `handle_status_request` returns state, worker, owner and the latest checkpoint. | 3, 14 (status) |
| `logs.h/.c` | Job output. `handle_worker_job_output` keeps the last `JOB_OUTPUT_KEEP` (64 KB) per job and forwards each chunk to followers. Also handles `logs` (`handle_logs_request`), `logs -f` subscribe and unsubscribe, and `notify_log_followers` (sends `LOG_END` when a job finishes). | 6 |
| `control.h/.c` | Stopping running jobs. Cancel: a QUEUED job is cancelled immediately; for a RUNNING job a `KILL_JOB` is sent and the client's reply waits for `KILL_JOB_RESPONSE` (`reply_pending_cancel`). Migrate: `KILL_REASON_MIGRATE`, then `requeue_stopped_job` puts the job back in QUEUED without using an attempt. `handle_worker_checkpoint` stores the latest checkpoint and skips duplicates. | 5C, 14 |
| `discovery.c` | UDP responder: `discovery_listen` (with `SO_REUSEADDR`/`SO_REUSEPORT`) and `discovery_respond`. | 2C |

### One scheduling pass (`policy.c`), mapped to "Order of Scheduling Decisions"

1. `log_priority_aging` / `effective_priority`: aging (PRIORITY only).
2. `fifo_next_job` or `priority_next_job`: ordering, QUEUED jobs only.
3. `quota_skip`: user quota check (§11).
4. `job_has_fit` / `worker_fits`: resource match on ALIVE workers only, which leaves out SUSPECTED, DEAD and DRAINING. `skip_migrated_from` applies the §14 exclusion.
5. `push_job_to_worker` → `less_busy`: lowest CPU load, then fewest running jobs (§4D).
6. When nothing fits, FIFO stops the pass and PRIORITY tries the next job (`priority_next_job` only returns jobs that fit).
7. Once a worker is chosen: `send_checkpoint`, then `send_start_job`.

## Client (`src/client/`)

| File | Role | § |
|---|---|---|
| `client.h` | `struct ClientState` (connection, username, queue for messages that arrive while waiting for a reply), limits, and declarations for every function shared between client files. | 3 |
| `main.c` | Startup: parses the command line (`[ip port] [-user] [-discovery-port]`), runs discovery and falls back to the given address, connects with a reply timeout, and logs in (`valid_username`, `prompt_username`, `cmd_login`). Installs the SIGINT handler (Ctrl+C never exits the client) and runs the prompt loop, a `select()` over stdin and the scheduler socket. | 2C, 3, 4A |
| `repl.c` | Request/reply plumbing: `client_request` sends a request and waits for its reply type, queueing anything else; `client_request_job` does the same for job-id-only requests. `parse_int`, `print_help`, `handle_command` (parses and dispatches the command line), and `handle_message` for unprompted messages (`JOB_EVENT`, worker status warnings, heartbeats). | 3, 4C, 9 |
| `jobs.c` | `print_job_event` (`[Event]` lines) and the commands `submit` (flag parsing), `status`, `cancel`, `migrate` and `nodes`. | 3, 5C, 14 |
| `logs.c` | `logs <id>` (output so far) and `logs <id> -f`: subscribes, replays queued messages, streams `LOG_OUTPUT` until `LOG_END` or Ctrl+C (then sends `LOG_UNSUBSCRIBE`). | 6 |
| `discovery.c` | `discovery_find`: broadcasts up to 3 times and waits 2 s for each reply. | 2C |

## Shared (`src/shared/`)

| File | Role | § |
|---|---|---|
| `job_event.h/.c` | `JobEvent` encoder and decoder, used in `JOB_EVENT`, `STATUS_RESPONSE` and events the scheduler creates. | 3 |
| `discovery.h` | Discovery wire format and constants (default port 9999, request/response sizes) and the declarations for each side. | 2C |

## Message routing

| Message (from) | Handled in |
|---|---|
| `LOGIN_REQUEST` (client) | `scheduler/session.c` |
| `NODES_REQUEST` (client) | `scheduler/main.c` |
| `SUBMIT_JOB`, `STATUS_REQUEST` (client) | `scheduler/jobs.c` |
| `LOGS_REQUEST`, `LOG_SUBSCRIBE_REQUEST`, `LOG_UNSUBSCRIBE` (client) | `scheduler/logs.c` |
| `CANCEL_JOB`, `MIGRATE_JOB` (client) | `scheduler/control.c` |
| `CLIENT_HEARTBEAT` (client) | echoed in `scheduler/main.c` |
| `WORKER_REGISTER` (worker) | `scheduler/workers.c` |
| `WORKER_HEARTBEAT`, `MARK_DRAINING` (worker) | `scheduler/heartbeat.c` |
| `WORKER_JOB_EVENT` (worker) | `scheduler/job_events.c` |
| `WORKER_JOB_OUTPUT` (worker) | `scheduler/logs.c` |
| `WORKER_CHECKPOINT`, `KILL_JOB_RESPONSE` (worker) | `scheduler/control.c` |
| `JOB_EVENT`, `WORKER_STATUS_EVENT` (scheduler) | `client/repl.c` → `client/jobs.c` (`print_job_event`) |
| `LOG_OUTPUT`, `LOG_END` (scheduler) | `client/logs.c` |
