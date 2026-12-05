#include "common.h"
#include "heartbeat.h"
#include "binaries.h"
#include "job_event.h"
#include "jobs.h"
#include "control.h"
#include "job_events.h"
#include "messages.h"
#include "sched_state.h"
#include "session.h"
#include "workers.h"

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

  // Section 5D: live numbers for each job running there
  uint32_t n_jobs = m->data_len >= 12 ? get_u32(m->data, &off) : 0;
  for (uint32_t i = 0; i < n_jobs && off + 5 * 4 + 2 * 4 <= m->data_len; i++) {
    struct JobEvent e;
    decode_job_event(m->data, &off, &e);
    struct Job *job = find_job(st, e.job_id);
    if (job && job->state == RUNNING && st->job_worker_ids[job_index(st, job)] == worker_id) {
      struct job_meta *meta = job_meta_of(st, job);
      meta->has_telemetry = true;
      meta->ram_mb = e.ram;
      if (e.ram > meta->peak_ram_mb) {
        meta->peak_ram_mb = e.ram;
      }
      meta->page_faults = e.page_fault_count;
      meta->cpu_ms = e.cpu_time;
    }
    free_job_event(&e);
  }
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

    worker_forget_programs(w);

    for (int j = 0; j < st->job_count; j++) {
      struct Job *job = &st->jobs[j];
      if (st->job_worker_ids[j] != w->info.worker_id || job->state != RUNNING) {
        continue;
      }
      struct job_meta *meta = &st->job_meta[j];
      job->state = LOST;
      st->job_migrating[j] = false;
      meta->preempt_kill_sent = false;
      meta->has_telemetry = false;

      if (st->job_cancel_clients[j] != -1) {
        // it was being cancelled anyway, and it isn't running any more
        char reason[160];
        snprintf(reason, sizeof reason, "RUNNING -> CANCELLED (requested by %s; Worker %d died)", meta->cancel_requester ? meta->cancel_requester : "a user", w->info.worker_id);
        job->state = CANCELLED;
        sched_log("[SCHEDULER] Job %d RUNNING -> LOST -> CANCELLED (cancel was in flight)", job->job_id);
        reply_pending_cancel(st, j, true);
        job_reached_final(st, job, reason);
        continue;
      }

      if (job->attempts < MAX_JOB_ATTEMPTS) {
        job->state = QUEUED;
        st->job_worker_ids[j] = 0;
        job->enqueue_time_ms = monotonic_ms();
        job->last_logged_priority = job->priority;
        sched_log("[SCHEDULER] Job %d RUNNING -> LOST -> QUEUED (attempt %d of %d lost)", job->job_id, job->attempts, MAX_JOB_ATTEMPTS);
        announce_job_state(st, job, "");
      } else {
        char reason[160];
        snprintf(reason, sizeof reason, "Worker %d died; retry limit reached (%d attempts)", w->info.worker_id, job->attempts);
        job->state = FAILED_PERMANENT;
        sched_log("[SCHEDULER] Job %d RUNNING -> LOST -> FAILED_PERMANENT (%d attempts used)", job->job_id, job->attempts);
        job_reached_final(st, job, reason);
      }
    }
  }
}
