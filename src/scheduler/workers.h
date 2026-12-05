#ifndef WORKERS_H
#define WORKERS_H

#include "sched_state.h"

/* Worker registry and resource bookkeeping. Workers are never removed, only
 * marked WORKER_DEAD (or left, after a drain). */
struct worker_slot *find_worker(struct sched_state *st, int worker_id);
// the live (not DEAD) worker on this connection, if any
struct worker_slot *find_worker_by_socket(struct sched_state *st, int sock);
// ALIVE and enough free cores, ram and gpu for the job
bool worker_fits(const struct WorkerInfo *w, const struct Job *job);
// number of RUNNING jobs placed on the worker
int running_job_count(const struct sched_state *st, int worker_id);
// give a job's cores/ram/gpu back to the worker it ran on
void release_job(struct sched_state *st, struct Job *job);

// WORKER_REGISTER payload: cores, ram, gpu -> u32 worker_id (0 if full)
void handle_worker_register(struct sched_state *st, int sock, const struct Message *m);
// KILL_JOB payload: job_id, reason (KILL_REASON_*)
bool send_kill_job(int worker_socket, int job_id, uint32_t reason);

#endif
