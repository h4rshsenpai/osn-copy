#include "job_events.h"
#include "common.h"
#include "control.h"
#include "jobs.h"
#include "job_event.h"
#include "logs.h"
#include "messages.h"
#include "workers.h"
#include <string.h>

bool job_state_is_final(enum JobState s) {
  return s == COMPLETED || s == FAILED || s == CANCELLED || s == FAILED_PERMANENT;
}

// payload: job_id, state, ram, page_fault_count, cpu_time, failure_reason, logs
void handle_worker_job_event(struct sched_state *st, const struct Message *m) {
  size_t off = 0;
  int job_id = get_u32(m->data, &off);
  enum JobState state = get_u32(m->data, &off);
  (void)get_u32(m->data, &off); // ram
  (void)get_u32(m->data, &off); // page faults
  (void)get_u32(m->data, &off); // cpu time
  char *failure_reason = get_str(m->data, &off);
  char *logs = get_str(m->data, &off);

  struct Job *job = find_job(st, job_id);
  if (job && job->state == RUNNING && state == QUEUED) {
    // the worker stopped it for us (migrate): back in the queue, no attempt used
    requeue_stopped_job(st, job);
  } else if (job && job->state == RUNNING) {
    if (state != job->state) {
      if (failure_reason[0]) {
        sched_log("[SCHEDULER] Job %d %s -> %s (%s)", job_id, job_state_str(job->state), job_state_str(state), failure_reason);
      } else {
        sched_log("[SCHEDULER] Job %d %s -> %s", job_id, job_state_str(job->state), job_state_str(state));
      }
    }
    job->state = state;
    if (state != RUNNING) {
      release_job(st, job);
      st->job_migrating[job_index(st, job)] = false;
    }
    forward_job_event(st, job, m);
  }
  free(failure_reason);
  free(logs);
}

// JOB_EVENT payload: u32 worker_id (0 if the job never ran), then the JobEvent bytes of m.
// Every job state change goes through here, so it also ends logs -f follows
void forward_job_event(struct sched_state *st, const struct Job *job, const struct Message *m) {
  notify_log_followers(st, job);
  if (job->owner_username == NULL) {
    return;
  }
  uint8_t *payload = malloc(2 * sizeof(uint32_t) + m->data_len);
  size_t off = 0;
  put_u32(payload, &off, st->job_worker_ids[job_index(st, job)]);
  put_u32(payload, &off, job->attempts);
  memcpy(payload + off, m->data, m->data_len);
  off += m->data_len;
  for (int i = 0; i < st->client_count; i++) {
    const char *username = st->client_usernames[i];
    if (username && strcmp(username, job->owner_username) == 0) {
      send_message(st->client_sockets[i], JOB_EVENT, payload, off);
    }
  }
  free(payload);
}

void announce_job_state(struct sched_state *st, const struct Job *job, const char *reason) {
  struct JobEvent event = {
      .job_id = job->job_id,
      .state = job->state,
      .failure_reason = reason,
      .logs = "",
  };
  uint8_t *event_buf = malloc(32 + strlen(reason));
  size_t event_len = 0;
  encode_job_event(event_buf, &event_len, &event);
  struct Message event_msg = {
      .type = WORKER_JOB_EVENT, .data_len = event_len, .data = event_buf};
  forward_job_event(st, job, &event_msg);
  free(event_buf);
}
