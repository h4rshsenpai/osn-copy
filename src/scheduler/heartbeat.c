#include "common.h"
#include "heartbeat.h"
#include "control.h"
#include "job_events.h"
#include "messages.h"
#include "sched_state.h"
#include "session.h"
#include "workers.h"

constexpr int MAX_JOB_ATTEMPTS = 3;

// tell every logged-in client about a worker's new status
static void notify_worker_status(struct sched_state *st, const struct worker_slot *w) {
  uint8_t payload[8];
  size_t off = 0;
  put_u32(payload, &off, w->info.worker_id);
  put_u32(payload, &off, w->info.worker_status);
  for (int i = 0; i < st->client_count; i++) {
    if (st->client_usernames[i]) {
      send_message(st->client_sockets[i], WORKER_STATUS_EVENT, payload, off);
    }
  }
}

// payload: worker_id, cpu_load_percent, n_jobs, then per-job records
void handle_worker_heartbeat(struct sched_state *st, int sock, const struct Message *m) {
  
  size_t off = 0;
  int worker_id = get_u32(m->data, &off);
  uint32_t cpu_load = get_u32(m->data, &off);
  struct worker_slot *w = find_worker_by_socket(st, sock);
  if (!w || w->info.worker_id != worker_id) {
    return;
  }

  w->last_heartbeat_ms = monotonic_ms();
  w->cpu_load_percent = cpu_load;
  if (w->info.worker_status == WORKER_SUSPECTED) {
    w->info.worker_status = WORKER_ALIVE;
    sched_log("[SCHEDULER] Worker %d SUSPECTED -> ALIVE (heartbeat received)", worker_id);
    notify_worker_status(st, w);
  }
  send_message(sock, WORKER_HEARTBEAT_RESPONSE, NULL, 0);
}

// Drain
// (worker_fits only accepts ALIVE)
void handle_worker_mark_draining(struct sched_state *st, int sock) {
  struct worker_slot *w = find_worker_by_socket(st, sock);
  if (!w || w->info.worker_status == WORKER_DRAINING) {
    return;
  }
  sched_log("[SCHEDULER] Worker %d %s -> DRAINING (%d running job(s), no new jobs)", w->info.worker_id, worker_state_str(w->info.worker_status), running_job_count(st, w->info.worker_id));
  w->info.worker_status = WORKER_DRAINING;
  notify_worker_status(st, w);
}

// worker connection dropped. Anything other than draining worker is SUSPECTED until check_worker_heartbeats declares it DEAD and rescues its jobs.
// caller closes the socket
void handle_worker_disconnect(struct sched_state *st, struct worker_slot *w) {
  
  w->socket = -1;
  if (w->info.worker_status == WORKER_DRAINING) {
    int running = running_job_count(st, w->info.worker_id);
    if (running == 0) {  
      w->left = true;
      sched_log("[SCHEDULER] Worker %d drain complete, left the cluster", w->info.worker_id);
    } 
    else {
      // left before its jobs finished: the heartbeat timeout rescues them
      sched_log("[SCHEDULER] Worker %d lost while DRAINING with %d running job(s)", w->info.worker_id, running);
    }
    return;
  }
  if (w->info.worker_status == WORKER_ALIVE) {
    w->info.worker_status = WORKER_SUSPECTED;
    sched_log("[SCHEDULER] Worker %d ALIVE -> SUSPECTED (connection lost)", w->info.worker_id);
    notify_worker_status(st, w);
  }
}

// Section 4C: heartbeats every 2 s. 1 missed -> SUSPECTED, 3 missed -> DEAD,
// and each job RUNNING on a dead worker goes LOST -> QUEUED, or
// FAILED_PERMANENT once it has used MAX_JOB_ATTEMPTS
void check_worker_heartbeats(struct sched_state *st) {
  uint64_t now = monotonic_ms();
  for (int i = 0; i < st->worker_count; i++) {
    struct worker_slot *w = &st->workers[i];
    if (w->info.worker_status == WORKER_DEAD || w->left) {
      continue;
    }
    // 500 ms of slack so a heartbeat that's just on time isn't a miss
    uint64_t elapsed = now - w->last_heartbeat_ms;
    uint64_t missed = elapsed <= 500 ? 0 : (elapsed - 500) / 2000;

    if (missed >= 1 && missed < 3 && w->info.worker_status == WORKER_ALIVE) {
      w->info.worker_status = WORKER_SUSPECTED;
      sched_log("[SCHEDULER] Worker %d ALIVE -> SUSPECTED (missed heartbeat)", w->info.worker_id);
      notify_worker_status(st, w);
    }
    if (missed < 3) {
      continue;
    }

    sched_log("[SCHEDULER] Worker %d %s -> DEAD (3 missed heartbeats)", w->info.worker_id, worker_state_str(w->info.worker_status));
    w->info.worker_status = WORKER_DEAD;
    // still connected but silent (hung): drop the connection
    if (w->socket != -1) {
      int client_index = find_client_index(st, w->socket);
      if (client_index != -1) {
        handle_client_disconnect(st, client_index);
      }
      w->socket = -1;
    }
    notify_worker_status(st, w);

    for (int j = 0; j < st->job_count; j++) {
      struct Job *job = &st->jobs[j];
      if (st->job_worker_ids[j] != w->info.worker_id || job->state != RUNNING) {
        continue;
      }
      sched_log("[SCHEDULER] Job %d RUNNING -> LOST", job->job_id);
      job->state = LOST;
      // the kill can no longer be confirmed
      reply_pending_cancel(st, j, false);

      if (job->attempts < MAX_JOB_ATTEMPTS) {
        job->state = QUEUED;
        st->job_worker_ids[j] = 0;
        sched_log("[SCHEDULER] Job %d LOST -> QUEUED (attempt %d lost)", job->job_id, job->attempts);
      } else {
        job->state = FAILED_PERMANENT;
        sched_log("[SCHEDULER] Job %d LOST -> FAILED_PERMANENT (%d attempts used)", job->job_id, job->attempts);
      }
      announce_job_state(st, job, "");
    }
  }
}
