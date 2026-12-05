#ifndef JOBS_H
#define JOBS_H

#include "sched_state.h"

struct Job *find_job(struct sched_state *st, int job_id);

// jobs waiting to run (QUEUED or WAITING), bounded by QUEUE_CAPACITY
int queued_job_count(const struct sched_state *st);

// what a new job is made of; shared by submit and cron templates
struct job_params {
  const char *path;
  const char *args;
  struct blob *binary; // the job takes its own reference
  const char *owner;
  int priority, cores, ram, max_time, gpu, group_id;
  bool preemptible;
  int cron_id, cron_run;
};
// adds a QUEUED job to the table (the caller checks capacity first)
struct Job *create_job(struct sched_state *st, const struct job_params *p);

/* SUBMIT_JOB payload: str file_path, u32 priority, cores, ram, max_time, gpu,
 * u8 argc, str argv * argc, u32 group_id (0 = none), u8 preemptible,
 * u32 every_sec (0 = not a cron), u32 n_deps, then per dependency
 * u8 is_group, u32 id.
 * SUBMIT_JOB_RESPONSE: u8 status (enum SubmitStatus), u32 job_id,
 * u32 template_id, u32 initial state, str message */
void handle_submit_job(struct sched_state *st, int client_socket, const struct Message *m);
// STATUS_REQUEST payload: u32 job_id -> see handle_status_request
void handle_status_request(struct sched_state *st, int client_socket, const struct Message *m);

#endif
