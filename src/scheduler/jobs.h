#ifndef JOBS_H
#define JOBS_H

#include "sched_state.h"

struct Job *find_job(struct sched_state *st, int job_id);

// SUBMIT_JOB payload: str file_path, u32 priority, cores, ram, max_time, gpu,
// u8 argc, str argv * argc -> u32 job_id (0 on failure)
void handle_submit_job(struct sched_state *st, int client_socket, const struct Message *m);
// STATUS_REQUEST payload: u32 job_id -> see handle_status_request
void handle_status_request(struct sched_state *st, int client_socket, const struct Message *m);

#endif
