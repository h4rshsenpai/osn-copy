#ifndef LOGS_H
#define LOGS_H

#include "sched_state.h"

/* Job output: the scheduler keeps the last JOB_OUTPUT_KEEP bytes of each job
 * and streams new output to clients following it with logs -f. */
void handle_logs_request(struct sched_state *st, int client_socket, const struct Message *m);
void handle_log_subscribe_request(struct sched_state *st, int client_socket, const struct Message *m);
void handle_log_unsubscribe(struct sched_state *st, int client_socket, const struct Message *m);
void handle_worker_job_output(struct sched_state *st, int sock, const struct Message *m);
// if the job has reached a final state, send LOG_END to its followers
void notify_log_followers(struct sched_state *st, const struct Job *job);

#endif
