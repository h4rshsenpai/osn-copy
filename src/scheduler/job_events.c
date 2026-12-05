#include "job_events.h"
#include "common.h"
#include "control.h"
#include "deps.h"
#include "job_event.h"
#include "jobs.h"
#include "logs.h"
#include "messages.h"
#include "preempt.h"
#include "workers.h"
#include <string.h>

bool job_state_is_final(enum JobState s) {
  return s == COMPLETED || s == FAILED || s == CANCELLED || s == FAILED_PERMANENT;
}

static void record_telemetry(struct job_meta *meta, const struct JobEvent *e) {
  meta->has_telemetry = true;
  meta->ram_mb = e->ram;
  if (e->ram > meta->peak_ram_mb) {
    meta->peak_ram_mb = e->ram;
  }
  meta->page_faults = e->page_fault_count;
  meta->cpu_ms = e->cpu_time;
}

void handle_worker_job_event(struct sched_state *st, int sock, const struct Message *m) {
  size_t off = 0;
  struct JobEvent e;
  decode_job_event(m->data, &off, &e);

  struct Job *job = find_job(st, e.job_id);
  struct worker_slot *w = find_worker_by_socket(st, sock);
  // only the worker the job is on gets a say about it
  if (!job || !w || job->state != RUNNING || st->job_worker_ids[job_index(st, job)] != w->info.worker_id) {
    free_job_event(&e);
    return;
  }
  int idx = job_index(st, job);
  struct job_meta *meta = &st->job_meta[idx];

  if (e.state == RUNNING) {
    sched_log("[SCHEDULER] Job %d started on Worker %d (attempt %d)", job->job_id, w->info.worker_id, job->attempts);
    announce_job_state(st, job, "");
  } else if (e.state == QUEUED) {
    // the worker stopped it because we asked: migrate or preemption
    if (e.ram > 0) {
      record_telemetry(meta, &e);
    }
    if (st->job_migrating[idx]) {
      requeue_stopped_job(st, job);
    } else {
      requeue_preempted_job(st, job);
    }
  } else {
    record_telemetry(meta, &e);
    char reason[300];
    if (e.state == CANCELLED && meta->cancel_requester) {
      snprintf(reason, sizeof reason, "RUNNING -> CANCELLED (requested by %s)", meta->cancel_requester);
    } else {
      snprintf(reason, sizeof reason, "%s", e.failure_reason);
    }
    if (e.failure_reason[0]) {
      sched_log("[SCHEDULER] Job %d RUNNING -> %s (%s)", job->job_id, job_state_str(e.state), e.failure_reason);
    } else {
      sched_log("[SCHEDULER] Job %d RUNNING -> %s", job->job_id, job_state_str(e.state));
    }
    job->state = e.state;
    release_job(st, job);
    st->job_migrating[idx] = false;
    meta->preempt_kill_sent = false;
    job_reached_final(st, job, reason);
  }
  free_job_event(&e);
}

// JOB_EVENT payload: u32 worker_id (0 if the job never ran), u32 attempt,
// then the JobEvent bytes of m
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
  uint8_t *event_buf = malloc(64 + strlen(reason));
  size_t event_len = 0;
  encode_job_event(event_buf, &event_len, &event);
  struct Message event_msg = {
      .type = WORKER_JOB_EVENT, .data_len = event_len, .data = event_buf};
  forward_job_event(st, job, &event_msg);
  free(event_buf);
}

void job_reached_final(struct sched_state *st, struct Job *job, const char *reason) {
  struct job_meta *meta = job_meta_of(st, job);
  if (reason && reason[0]) {
    free(meta->reason);
    meta->reason = copy_string(reason);
  }
  announce_job_state(st, job, reason ? reason : "");
  dependencies_on_job_final(st, job);
}

// TEXT_EVENT payload: str text
void send_text_event(struct sched_state *st, const char *user, const char *text) {
  uint8_t *buf = malloc(4 + strlen(text));
  size_t off = 0;
  put_str(buf, &off, text);
  for (int i = 0; i < st->client_count; i++) {
    const char *username = st->client_usernames[i];
    if (username && user && strcmp(username, user) == 0) {
      send_message(st->client_sockets[i], TEXT_EVENT, buf, off);
    }
  }
  free(buf);
}
