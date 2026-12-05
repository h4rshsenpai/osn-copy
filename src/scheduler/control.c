#include "control.h"
#include "common.h"
#include "job_events.h"
#include "jobs.h"
#include "messages.h"
#include "session.h"
#include "workers.h"
#include <string.h>

/* ---------------- cancel ---------------- */

// CANCEL_JOB_RESPONSE payload: u8 ok, str message
static void send_cancel_response(int client_socket, bool cancelled, const char *message) {
  uint8_t buf[300];
  size_t off = 0;
  char text[256];
  snprintf(text, sizeof text, "%s", message);
  put_u8(buf, &off, cancelled);
  put_str(buf, &off, text);
  send_message(client_socket, CANCEL_JOB_RESPONSE, buf, off);
}

// answer the client waiting on a cancel of jobs[idx], if any
void reply_pending_cancel(struct sched_state *st, int idx, bool cancelled) {
  int client_socket = st->job_cancel_clients[idx];
  if (client_socket == -1) {
    return;
  }
  st->job_cancel_clients[idx] = -1;
  char msg[128];
  int job_id = st->jobs[idx].job_id;
  if (cancelled) {
    snprintf(msg, sizeof msg, "Job %d killed on its worker", job_id);
  } else {
    snprintf(msg, sizeof msg, "Job %d could not be killed (it may have just finished)", job_id);
  }
  send_cancel_response(client_socket, cancelled, msg);
}

// A QUEUED or WAITING job is cancelled on the spot. A RUNNING job is killed
// by its worker: we send KILL_JOB and hold the client's reply until the
// worker's KILL_JOB_RESPONSE arrives (see handle_kill_job_response). The job
// itself moves to CANCELLED, and its resources are released, when the worker
// reports that through a WORKER_JOB_EVENT.
// payload: u32 job_id -> u8 ok, str message
void handle_cancel_job(struct sched_state *st, int client_socket, const struct Message *m) {
  size_t off = 0;
  int job_id = get_u32(m->data, &off);
  struct Job *job = find_job(st, job_id);
  const char *requester = client_display_name(st, client_socket);
  char msg[256];

  if (!job) {
    snprintf(msg, sizeof msg, "Job %d does not exist", job_id);
    send_cancel_response(client_socket, false, msg);
    return;
  }
  if (job->state == QUEUED || job->state == WAITING) {
    char reason[160];
    snprintf(reason, sizeof reason, "%s -> CANCELLED (requested by %s)", job_state_str(job->state), requester);
    job->state = CANCELLED;
    sched_log("[SCHEDULER] Job %d %s", job_id, reason);
    snprintf(msg, sizeof msg, "Job %d cancelled", job_id);
    send_cancel_response(client_socket, true, msg);
    job_reached_final(st, job, reason); // tells the owner, cancels dependents
    return;
  }
  if (job->state != RUNNING) {
    snprintf(msg, sizeof msg, "Job %d is already %s", job_id, job_state_str(job->state));
    send_cancel_response(client_socket, false, msg);
    return;
  }

  int idx = job_index(st, job);
  // cancel_requester stays set from the kill until the worker reports the job
  // gone, so a second cancel in between doesn't send another kill
  if (st->job_cancel_clients[idx] != -1 || st->job_meta[idx].cancel_requester || st->job_migrating[idx] || st->job_meta[idx].preempt_kill_sent) {
    snprintf(msg, sizeof msg, "Job %d is already being stopped", job_id);
    send_cancel_response(client_socket, false, msg);
    return;
  }
  struct worker_slot *w = find_worker(st, st->job_worker_ids[idx]);
  if (!w || w->info.worker_status == WORKER_DEAD || !send_kill_job(w->socket, job_id, KILL_REASON_CANCEL)) {
    snprintf(msg, sizeof msg, "could not reach the worker running Job %d", job_id);
    send_cancel_response(client_socket, false, msg);
    return;
  }
  st->job_cancel_clients[idx] = client_socket;
  free(st->job_meta[idx].cancel_requester);
  st->job_meta[idx].cancel_requester = copy_string(requester);
  sched_log("[SCHEDULER] Job %d RUNNING -> CANCELLED (kill sent, requested by %s)", job_id, requester);
}

// payload: job_id, status (u8: 1 if the worker killed the job)
void handle_kill_job_response(struct sched_state *st, const struct Message *m) {
  size_t off = 0;
  int job_id = get_u32(m->data, &off);
  bool killed = get_u8(m->data, &off);
  sched_log("[SCHEDULER] Worker %s Job %d", killed ? "killed" : "could not kill", job_id);
  struct Job *job = find_job(st, job_id);
  if (job) {
    int idx = job_index(st, job);
    reply_pending_cancel(st, idx, killed);
    if (!killed) {
      // a cancel or migrate can be retried
      st->job_migrating[idx] = false;
      st->job_meta[idx].preempt_kill_sent = false;
      free(st->job_meta[idx].cancel_requester);
      st->job_meta[idx].cancel_requester = NULL;
    }
  }
}

/* ---------------- migrate and checkpoints (Section 14) ---------------- */

static void send_migrate_response(int client_socket, bool ok, int worker_id, int checkpoint, const char *error) {
  uint8_t buf[64 + 256];
  size_t off = 0;
  put_u8(buf, &off, ok);
  put_u32(buf, &off, worker_id);
  put_u32(buf, &off, checkpoint);
  put_str(buf, &off, error);
  send_message(client_socket, MIGRATE_JOB_RESPONSE, buf, off);
}

// Section 14: the worker SIGTERMs the job (so it can write a last checkpoint)
// and SIGKILLs it 2 s later, then reports it QUEUED. The job stays RUNNING
// here until that report arrives (see requeue_stopped_job below).
// payload: u32 job_id -> see MIGRATE_JOB_RESPONSE
void handle_migrate_job(struct sched_state *st, int client_socket, const struct Message *m) {
  size_t off = 0;
  int job_id = get_u32(m->data, &off);
  struct Job *job = find_job(st, job_id);
  char error[256];

  if (!job) {
    snprintf(error, sizeof error, "Job %d does not exist", job_id);
    send_migrate_response(client_socket, false, 0, 0, error);
    return;
  }
  if (job->state != RUNNING) {
    snprintf(error, sizeof error, "Job %d is %s, only a RUNNING job can be migrated", job_id, job_state_str(job->state));
    send_migrate_response(client_socket, false, 0, 0, error);
    return;
  }
  int idx = job_index(st, job);
  if (st->job_migrating[idx] || st->job_cancel_clients[idx] != -1 || st->job_meta[idx].preempt_kill_sent) {
    snprintf(error, sizeof error, "Job %d is already being stopped", job_id);
    send_migrate_response(client_socket, false, 0, 0, error);
    return;
  }
  struct worker_slot *w = find_worker(st, st->job_worker_ids[idx]);
  if (!w || w->info.worker_status == WORKER_DEAD || !send_kill_job(w->socket, job_id, KILL_REASON_MIGRATE)) {
    snprintf(error, sizeof error, "could not reach the worker running Job %d", job_id);
    send_migrate_response(client_socket, false, 0, 0, error);
    return;
  }
  st->job_migrating[idx] = true;

  const char *requester = client_display_name(st, client_socket);
  sched_log("[SCHEDULER] Job %d migrating off Worker %d (stop sent, requested by %s)", job_id, w->info.worker_id, requester);
  send_migrate_response(client_socket, true, w->info.worker_id, st->job_checkpoints[idx].number, "");
}

// migrate: keep the job's latest checkpoint 
// payload: job_id, seq (per run, unused), bytes state
void handle_worker_checkpoint(struct sched_state *st, int sock, const struct Message *m) {
  size_t off = 0;
  int job_id = get_u32(m->data, &off);
  (void)get_u32(m->data, &off);
  uint32_t len;
  const uint8_t *data = get_bytes(m->data, &off, &len);
  struct Job *job = find_job(st, job_id);
  struct worker_slot *w = find_worker_by_socket(st, sock);
  if (!job || !w || job->state != RUNNING || st->job_worker_ids[job_index(st, job)] != w->info.worker_id) {
    return;
  }
  struct job_checkpoint *ck = &st->job_checkpoints[job_index(st, job)];
  // a resumed job's restored state file looks new to the worker; it's the
  // checkpoint we already have, so don't count it again
  if (ck->data && ck->len == len && memcmp(ck->data, data, len) == 0) {
    return;
  }
  uint8_t *copy = malloc(len ? len : 1);
  memcpy(copy, data, len);
  free(ck->data);
  ck->data = copy;
  ck->len = len;
  ck->number++;
  ck->received_ms = monotonic_ms();
  sched_log("[SCHEDULER] Job %d checkpoint #%d (%u bytes) from Worker %d", job_id, ck->number, len, st->job_worker_ids[job_index(st, job)]);
}

// a migrated job is back in the queue, resumes from its latest checkpoint wherever it starts next
void requeue_stopped_job(struct sched_state *st, struct Job *job) {
  int idx = job_index(st, job);
  int from = st->job_worker_ids[idx];
  int ckpt = st->job_checkpoints[idx].number;
  release_job(st, job);
  job->state = QUEUED;
  job->attempts--;
  job->enqueue_time_ms = monotonic_ms();
  job->last_logged_priority = job->priority;
  st->job_worker_ids[idx] = 0;
  st->job_migrated_from[idx] = from;
  st->job_migrating[idx] = false;

  char reason[128];
  if (ckpt > 0) {
    snprintf(reason, sizeof reason, "stopped on Worker %d and moved back to QUEUED; it resumes from checkpoint #%d", from, ckpt);
  } 
  else {
    snprintf(reason, sizeof reason, "stopped on Worker %d and moved back to QUEUED; no checkpoint, it restarts from the beginning",from);
  }
  sched_log("[SCHEDULER] Job %d RUNNING -> QUEUED (migrated off Worker %d, checkpoint #%d)", job->job_id, from, ckpt);
  announce_job_state(st, job, reason);
}
