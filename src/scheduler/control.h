#ifndef CONTROL_H
#define CONTROL_H

#include "sched_state.h"

/* Stopping running jobs: cancel, migrate (Section 14) and the checkpoints a
 * migrated job resumes from. */
void handle_cancel_job(struct sched_state *st, int client_socket, const struct Message *m);
void handle_migrate_job(struct sched_state *st, int client_socket, const struct Message *m);
void handle_kill_job_response(struct sched_state *st, const struct Message *m);
void handle_worker_checkpoint(struct sched_state *st, int sock, const struct Message *m);
// answer the client waiting on a cancel of jobs[idx], if any
void reply_pending_cancel(struct sched_state *st, int idx, bool cancelled);
// the worker stopped a job for a migrate: put it back in the queue
void requeue_stopped_job(struct sched_state *st, struct Job *job);

#endif
