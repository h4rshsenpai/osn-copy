#include "logs.h"
#include "common.h"
#include "job_events.h"
#include "jobs.h"
#include "messages.h"
#include "session.h"
#include "workers.h"
#include <string.h>

// u32 job_id + bytes, as LOG_OUTPUT. Nothing is sent for an empty chunk
static void send_log_output(int client_socket, int job_id, const uint8_t *data, uint32_t len) {
  if (len == 0) {
    return;
  }
  uint8_t *buf = malloc(2 * sizeof(uint32_t) + len);
  size_t off = 0;
  put_u32(buf, &off, job_id);
  put_bytes(buf, &off, data, len);
  send_message(client_socket, LOG_OUTPUT, buf, off);
  free(buf);
}

static void send_log_end(int client_socket, const struct Job *job) {
  uint8_t buf[2 * sizeof(uint32_t)];
  size_t off = 0;
  put_u32(buf, &off, job->job_id);
  put_u32(buf, &off, job->state);
  send_message(client_socket, LOG_END, buf, off);
}

// payload: u32 job_id -> u8 status, bytes logs (the last 64 KB of output)
void handle_logs_request(struct sched_state *st, int client_socket, const struct Message *m) {
  size_t off = 0;
  int job_id = get_u32(m->data, &off);
  struct Job *job = find_job(st, job_id);
  const struct job_output *out = job ? &st->job_outputs[job_index(st, job)] : NULL;
  uint32_t len = out ? out->len : 0;

  uint8_t *response = malloc(1 + sizeof(uint32_t) + len);
  off = 0;
  put_u8(response, &off, job != NULL);
  put_bytes(response, &off, out ? out->data : NULL, len);
  send_message(client_socket, LOGS_RESPONSE, response, off);
  free(response);
}

// payload: u32 job_id -> u8 status. Then the output so far as one
// LOG_OUTPUT, new output as it arrives, and LOG_END when the job finishes.
// A client follows one job at a time
void handle_log_subscribe_request(struct sched_state *st, int client_socket, const struct Message *m) {
  size_t off = 0;
  int job_id = get_u32(m->data, &off);
  struct Job *job = find_job(st, job_id);
  int client_index = find_client_index(st, client_socket);

  uint8_t response = job != NULL && client_index != -1;
  send_message(client_socket, LOG_SUBSCRIBE_RESPONSE, &response, sizeof response);
  if (!response) {
    return;
  }
  const char *username = st->client_usernames[client_index];
  sched_log("[SCHEDULER] Client '%s' following Job %d logs", username ? username : "unnamed", job_id);

  const struct job_output *out = &st->job_outputs[job_index(st, job)];
  send_log_output(client_socket, job_id, out->data, out->len);
  if (job_state_is_final(job->state)) {
    send_log_end(client_socket, job);
    st->client_following[client_index] = 0;
  } else {
    st->client_following[client_index] = job_id;
  }
}

// payload: u32 job_id, no reply. Ctrl+C on a client's logs -f
void handle_log_unsubscribe(struct sched_state *st, int client_socket, const struct Message *m) {
  size_t off = 0;
  int job_id = get_u32(m->data, &off);
  int client_index = find_client_index(st, client_socket);
  if (client_index != -1 && st->client_following[client_index] == job_id) {
    st->client_following[client_index] = 0;
  }
}

// logs: keep the last JOB_OUTPUT_KEEP bytes and pass the chunk to followers.
// The worker sends all of a job's output before its final WORKER_JOB_EVENT,
// so followers get every byte before LOG_END.
// payload: u32 job_id, bytes data
void handle_worker_job_output(struct sched_state *st, int sock, const struct Message *m) {
  size_t off = 0;
  int job_id = get_u32(m->data, &off);
  uint32_t len;
  const uint8_t *data = get_bytes(m->data, &off, &len);
  struct Job *job = find_job(st, job_id);
  struct worker_slot *w = find_worker_by_socket(st, sock);
  // output only counts from the worker the job is on
  if (!job || !w || len == 0 || st->job_worker_ids[job_index(st, job)] != w->info.worker_id) {
    return;
  }

  struct job_output *out = &st->job_outputs[job_index(st, job)];
  if (out->data == NULL) {
    out->data = malloc(JOB_OUTPUT_KEEP);
    out->len = 0;
  }
  const uint8_t *keep = data;
  uint32_t keep_len = len;
  if (keep_len > JOB_OUTPUT_KEEP) {
    keep += keep_len - JOB_OUTPUT_KEEP;
    keep_len = JOB_OUTPUT_KEEP;
  }
  if (out->len + keep_len > JOB_OUTPUT_KEEP) {
    uint32_t drop = out->len + keep_len - JOB_OUTPUT_KEEP;
    memmove(out->data, out->data + drop, out->len - drop);
    out->len -= drop;
  }
  memcpy(out->data + out->len, keep, keep_len);
  out->len += keep_len;

  for (int i = 0; i < st->client_count; i++) {
    if (st->client_following[i] == job_id) {
      send_log_output(st->client_sockets[i], job_id, data, len);
    }
  }
}

void notify_log_followers(struct sched_state *st, const struct Job *job) {
  if (!job_state_is_final(job->state)) {
    return;
  }
  for (int i = 0; i < st->client_count; i++) {
    if (st->client_following[i] == job->job_id) {
      send_log_end(st->client_sockets[i], job);
      st->client_following[i] = 0;
    }
  }
}
