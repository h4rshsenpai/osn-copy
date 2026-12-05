#ifndef WORKER_JOB_RUNNER_H
#define WORKER_JOB_RUNNER_H

#include <stddef.h>

#include "job.h"

/*
 * Section 5: runs jobs on the worker.
 *
 * job_runner_start() forks a sandboxed child per job. One monitor thread then,
 * every 100 ms:
 *   - reaps finished children with wait4() (no zombies),
 *   - samples live telemetry (5D),
 *   - enforces the wall-clock deadline and the RSS limit (5A),
 *   - every 500 ms, forwards new bytes of output.log (5B).
 * When a job ends it sends the remaining output, then the result, then
 * deletes /tmp/osn_job_<id>.
 *
 * Callbacks run on the monitor thread, never with the runner's lock held, so
 * they may call back into job_runner_*(). The network layer plugs in here.
 */

#define MAX_RUNNING_JOBS 64

/* Section 14: each job gets OSN_CHECKPOINT_DIR=<job dir>/checkpoint. */
#define JOB_CHECKPOINT_SUBDIR "checkpoint"
#define JOB_CHECKPOINT_FILE "state"
#define JOB_CHECKPOINT_MAX (64 * 1024) /* larger state files are not forwarded */
#define JOB_MIGRATE_GRACE_MS 2000     /* SIGTERM, then SIGKILL this much later */

typedef struct {
    void (*on_output)(int job_id, const char *data, size_t len, void *ctx);
    /* A new $OSN_CHECKPOINT_DIR/state appeared (checked every 500 ms, and
     * once more after the job exits). `seq` counts checkpoints of this run. */
    void (*on_checkpoint)(int job_id, int seq, const void *data, size_t len, void *ctx);
    void (*on_finished)(const job_result_t *result, void *ctx);
    void *ctx;
} job_callbacks_t;

/* Returns 0, or -1 if running as root but the dummy user is missing. */
int job_runner_init(const job_callbacks_t *callbacks);

/* Forks and starts the job. Returns 0, or -1 (duplicate id, table full, fork failed). */
int job_runner_start(const job_spec_t *spec);

/* SIGKILLs a running job; the monitor reaps it and reports `reason`. 0 or -1 if unknown. */
int job_runner_kill(int job_id, kill_reason_t reason);

/*
 * SIGTERMs a running job so it can write a last checkpoint, then SIGKILLs it
 * `grace_ms` later if it is still alive (migrate, Section 14). 0 or -1.
 */
int job_runner_stop(int job_id, kill_reason_t reason, int grace_ms);

/* Kills every running job (e.g. the scheduler connection dropped). */
void job_runner_kill_all(kill_reason_t reason);

/* Live numbers for one job. 0, or -1 if it is not running. */
int job_runner_get_telemetry(int job_id, job_telemetry_t *out);

/* Fills up to `max` entries for heartbeats; returns how many. */
int job_runner_snapshot(job_telemetry_t *out, int max);

int job_runner_active_count(void);

/* Kills all jobs, waits for them to be reaped and reported, stops the thread. */
void job_runner_shutdown(void);

#endif /* WORKER_JOB_RUNNER_H */
