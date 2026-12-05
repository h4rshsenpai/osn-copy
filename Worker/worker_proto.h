#ifndef WORKER_PROTO_H
#define WORKER_PROTO_H

#include <stdbool.h>
#include <stdint.h>

#include "common.h"   /* enum JobState etc., needed by messages.h */
#include "messages.h"

/*
 * Worker <-> scheduler payloads, as the worker reads and writes them.
 * Encoding is the shared one from common.h: u8, u32 (network order), and
 * str/bytes = u32 length + raw bytes.
 *
 * The extension types (WORKER_JOB_OUTPUT, WORKER_CHECKPOINT,
 * SCHED_JOB_CHECKPOINT, WORKER_CACHE_INVENTORY, WORKER_CACHE_MISSING) now live
 * in messages.h; their payloads are documented below.
 *
 * ---- existing types ----
 *
 * WORKER_REGISTER            w->s  u32 cores, u32 ram_mb, u32 gpu
 * WORKER_REGISTER_RESPONSE   s->w  u32 worker_id (0 = rejected)
 *
 * WORKER_START_JOB           s->w  u32 state, u32 job_id, u32 prio, u32 cores,
 *                                  u32 ram_mb, u32 time_sec, u32 gpu,
 *                                  str path, bytes executable,
 *                                  [optional] str sha256_hex ("" for none),
 *                                  [optional] str args (space-separated)
 *     - executable non-empty: the program; the worker caches it (Section 13).
 *     - executable empty + sha256 given: "you already have this one". If the
 *       worker doesn't, it answers WORKER_CACHE_MISSING instead of running.
 *     - executable empty, no sha256, path without '/': PATH command (ls).
 *     - executable empty, no sha256, path with '/': a local file on the
 *       worker's machine (same-machine testing only).
 *
 * WORKER_JOB_EVENT           w->s  u32 job_id, u32 state, u32 ram_mb,
 *                                  u32 page_faults, u32 cpu_ms,
 *                                  str failure_reason, str logs(always "")
 *     state is RUNNING when started, then COMPLETED / FAILED / CANCELLED,
 *     or QUEUED when the worker stopped it for preemption or migration.
 *     ram_mb is the peak for a finished job.
 *
 * KILL_JOB                   s->w  u32 job_id, [optional] u32 reason
 *     reason (kill_reason_t from job.h): 3 = cancel (default),
 *     4 = preempt (SIGKILL), 5 = migrate (SIGTERM, SIGKILL 2 s later).
 * KILL_JOB_RESPONSE          w->s  u32 job_id, u8 ok
 *
 * WORKER_HEARTBEAT           w->s  u32 worker_id, u32 cpu_load_percent,
 *                                  u32 n_jobs, then per running job:
 *                                    u32 job_id, u32 state(RUNNING),
 *                                    u32 ram_mb, u32 page_faults, u32 cpu_ms,
 *                                    str failure_reason(""), str logs("")
 *     sent every 2 s (Sections 4C, 4D, 5D).
 * WORKER_HEARTBEAT_RESPONSE  s->w  (optional, ignored)
 *
 * MARK_DRAINING              w->s  (no payload)  Section 9
 */

#endif /* WORKER_PROTO_H */
