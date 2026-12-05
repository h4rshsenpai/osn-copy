#ifndef COMMON_JOB_H
#define COMMON_JOB_H

#include <stddef.h>
#include <stdint.h>
#include <sys/types.h>

/*
 * Job definitions shared by the scheduler, worker and client.
 * The full lifecycle is declared up front (Section 1, "State Machines"),
 * even for states that later milestones introduce.
 */

#define JOB_PROGRAM_MAX 512
#define JOB_ARGS_MAX 512
#define JOB_REASON_MAX 256

typedef enum {
    JOB_WAITING,
    JOB_QUEUED,
    JOB_RUNNING,
    JOB_COMPLETED,
    JOB_FAILED,
    JOB_CANCELLED,
    JOB_LOST,
    JOB_FAILED_PERMANENT
} job_state_t;

/* Why the worker killed a job itself. KILL_NONE means it died on its own. */
typedef enum {
    KILL_NONE,
    KILL_TIMEOUT,  /* wall-clock deadline passed (5A) */
    KILL_MEMORY,   /* resident memory went over -ram (5A, macOS) */
    KILL_CANCEL,   /* cancel <job_id> (5C) */
    KILL_PREEMPT,  /* make room for a priority 1 job (10) */
    KILL_MIGRATE,  /* migrate <job_id> (14) */
    KILL_SHUTDOWN  /* worker lost its scheduler / is exiting (2B) */
} kill_reason_t;

/* Everything the worker needs to start one job. */
typedef struct {
    int job_id;
    char program[JOB_PROGRAM_MAX]; /* file to run, or a bare PATH command */
    int copy_binary;               /* 1: program is a local file, copy it into the job dir */
    char args[JOB_ARGS_MAX];       /* optional, space-separated arguments */
    int cores;                     /* scheduler bookkeeping only */
    int gpus;                      /* scheduler bookkeeping only */
    int ram_mb;                    /* enforced: RLIMIT_AS (+ RSS watchdog) */
    int time_sec;                  /* enforced: RLIMIT_CPU + wall-clock deadline */
    int prio;
    /* Name of the copy inside the job dir. Empty: basename of `program`.
     * Used when `program` is a cache file such as cache/hello-<sha256>. */
    char binary_name[128];
    /* Saved checkpoint to restore into $OSN_CHECKPOINT_DIR/state before the
     * job starts (Section 14). Only read during job_runner_start(). */
    const void *checkpoint_data;
    size_t checkpoint_len;
} job_spec_t;

/* Live numbers for a running job, sent along with heartbeats (5D). */
typedef struct {
    int job_id;
    pid_t pid;
    uint64_t rss_kb;
    uint64_t peak_rss_kb;
    uint64_t page_faults;
    uint64_t cpu_ms;
    int ram_limit_mb;
} job_telemetry_t;

/* Final report for a finished job (5B + 5E). */
typedef struct {
    int job_id;
    job_state_t state;       /* COMPLETED, FAILED, CANCELLED, or QUEUED (preempt/migrate) */
    int exited;              /* WIFEXITED */
    int exit_code;           /* valid if exited */
    int term_signal;         /* valid if !exited */
    kill_reason_t kill_reason;
    char diagnosis[JOB_REASON_MAX];
    uint64_t peak_rss_kb;
    uint64_t page_faults;
    uint64_t cpu_ms;
    uint64_t wall_ms;
} job_result_t;

const char *job_state_name(job_state_t state);
const char *kill_reason_name(kill_reason_t reason);

#endif /* COMMON_JOB_H */
