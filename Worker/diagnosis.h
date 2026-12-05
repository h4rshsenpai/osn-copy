#ifndef WORKER_DIAGNOSIS_H
#define WORKER_DIAGNOSIS_H

#include <stddef.h>
#include <stdint.h>

#include "job.h"

/*
 * Section 5E: turn a waitpid() status into a plain-words explanation.
 * If the worker killed the job itself, the known reason wins over the
 * signal number.
 */

typedef struct {
    int wait_status;
    kill_reason_t kill_reason;
    int setup_stage;      /* setup_stage_t, STAGE_NONE if exec succeeded */
    int setup_errno;
    int time_limit_sec;
    int ram_limit_mb;
    uint64_t rss_at_kill_kb;
    uint64_t cpu_ms;
} exit_info_t;

/* Fills buf with the diagnosis and returns the job's final state. */
job_state_t diagnose_exit(const exit_info_t *info, char *buf, size_t len);

/* "SIGSEGV - Segmentation Fault" */
const char *signal_description(int sig);

#endif /* WORKER_DIAGNOSIS_H */
