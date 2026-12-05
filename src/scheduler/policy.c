#include "policy.h"
#include "common.h"
#include "messages.h"
#include "sched_state.h"
#include "workers.h"
#include <string.h>

constexpr uint64_t PRIORITY_AGE_INTERVAL_MS = 10000;

/* ---------------- which job: fair-share user quotas ---------------- */

// cores held by a user's RUNNING jobs
static int user_running_cores(const struct sched_state *st, const char *user) {
  int cores = 0;
  for (int i = 0; i < st->job_count; i++) {
    const struct Job *job = &st->jobs[i];
    if (job->state == RUNNING && strcmp(job->owner_username, user) == 0) {
      cores += job->cores;
    }
  }
  return cores;
}

// total cores of every worker still in the cluster (not DEAD, not drained away)
static int cluster_cores(const struct sched_state *st) {
  int cores = 0;
  for (int i = 0; i < st->worker_count; i++) {
    const struct worker_slot *w = &st->workers[i];
    if (w->info.worker_status != WORKER_DEAD && !w->left) {
      cores += w->info.total_cores;
    }
  }
  return cores;
}

// more than 50% of the cluster's cores; exactly 50% is not over
static bool over_quota(const struct sched_state *st, const char *user) {
  return 2 * user_running_cores(st, user) > cluster_cores(st);
}

// true if the quota check says skip this job: its user is over quota and a
// different user who isn't has a QUEUED job. Logs each (job, rival) pair once
static bool quota_skip(struct sched_state *st, const struct Job *job) {
  int idx = job_index(st, job);
  if (!over_quota(st, job->owner_username)) {
    st->job_quota_logged_rival[idx] = 0;
    return false;
  }
  const struct Job *rival = NULL;
  for (int i = 0; i < st->job_count && !rival; i++) {
    const struct Job *other = &st->jobs[i];
    if (other->state == QUEUED && strcmp(other->owner_username, job->owner_username) != 0 && !over_quota(st, other->owner_username)) {
      rival = other;
    }
  }
  if (!rival) {
    st->job_quota_logged_rival[idx] = 0;
    return false;
  }
  if (st->job_quota_logged_rival[idx] != rival->job_id) {
    st->job_quota_logged_rival[idx] = rival->job_id;
    sched_log("[SCHEDULER] Skipping Job %d (user %s, quota exceeded) in favor of Job %d (user %s)", job->job_id, job->owner_username, rival->job_id, rival->owner_username);
  }
  return true;
}

/* ---------------- which job: FIFO and PRIORITY ---------------- */

static bool job_has_fit(struct sched_state *st, const struct Job *job) {
  for (int i = 0; i < st->worker_count; i++) {
    if (worker_fits(&st->workers[i].info, job)) {
      return true;
    }
  }
  return false;
}

// the oldest QUEUED job blocks everything behind it, unless the quota skips it
static struct Job *fifo_next_job(struct sched_state *st) {
  for (int i = 0; i < st->job_count; i++) {
    struct Job *job = &st->jobs[i];
    if (job->state != QUEUED || quota_skip(st, job)) {
      continue;
    }
    return job_has_fit(st, job) ? job : NULL;
  }
  return NULL;
}

// submitted priority improved by 1 for every PRIORITY_AGE_INTERVAL_MS the job has waited, never below 1
static int effective_priority(const struct Job *job) {
  uint64_t steps = (monotonic_ms() - job->enqueue_time_ms) / PRIORITY_AGE_INTERVAL_MS;
  if (steps >= (uint64_t)(job->priority - 1)) {
    return 1;
  }
  return job->priority - (int)steps;
}

static struct Job *priority_next_job(struct sched_state *st) {
  struct Job *best = NULL;
  for (int i = 0; i < st->job_count; i++) {
    struct Job *job = &st->jobs[i];
    if (job->state != QUEUED || quota_skip(st, job) || !job_has_fit(st, job)) {
      continue;
    }

    if (best == NULL) {
      best = job; // first candidate
    } 
    else {
      int jp = effective_priority(job);
      int bp = effective_priority(best);

      if (jp < bp) {
        best = job;      // more urgent
      } else if (jp == bp && job->job_id < best->job_id) {
        best = job;       // same priority, submitted earlier
      }
    }
  }
  return best;
}

// print each priority improvement of a queued job once
static void log_priority_aging(struct sched_state *st) {
  for (int i = 0; i < st->job_count; i++) {
    struct Job *job = &st->jobs[i];
    if (job->state != QUEUED) {
      continue;
    }
    int priority = effective_priority(job);
    if (priority < job->last_logged_priority) {
      sched_log("[SCHEDULER] Job %d aged: priority %d -> %d (waited %llus)", job->job_id, job->last_logged_priority, priority, (unsigned long long)((monotonic_ms() - job->enqueue_time_ms) / 1000));
      job->last_logged_priority = priority;
    }
  }
}

static struct Job *next_scheduled_job(struct sched_state *st) {
  if (st->alg == PRIORITY) {
    log_priority_aging(st);
    return priority_next_job(st);
  }
  return fifo_next_job(st);
}

/* ---------------- which worker: load-aware placement ---------------- */

// payload: state, job_id, priority, cores, ram, max_time, gpu, executable_path,
// executable_size, executable_data
static bool send_start_job(int worker_socket, const struct Job *job) {
  size_t size = 9 * sizeof(uint32_t) + strlen(job->executable_path) + job->executable_size;
  uint8_t *buf = malloc(size);
  size_t off = 0;
  put_u32(buf, &off, job->state);
  put_u32(buf, &off, job->job_id);
  put_u32(buf, &off, job->priority);
  put_u32(buf, &off, job->cores);
  put_u32(buf, &off, job->ram);
  put_u32(buf, &off, job->max_time);
  put_u32(buf, &off, job->gpu);
  put_str(buf, &off, job->executable_path);
  put_bytes(buf, &off, job->executable_data, job->executable_size);
  bool sent = send_message(worker_socket, WORKER_START_JOB, buf, off);
  free(buf);
  return sent;
}

// true if a is less busy than b: lower CPU load, then fewer running jobs
static bool less_busy(struct sched_state *st, const struct worker_slot *a, const struct worker_slot *b) {
  if (a->cpu_load_percent != b->cpu_load_percent) {
    return a->cpu_load_percent < b->cpu_load_percent;
  }
  return running_job_count(st, a->info.worker_id) < running_job_count(st, b->info.worker_id);
}

// Section 14: send the job's saved checkpoint to the worker about to run it.
// payload: job_id, bytes state
static bool send_checkpoint(struct sched_state *st, struct worker_slot *w, const struct Job *job) {
  const struct job_checkpoint *ck = &st->job_checkpoints[job_index(st, job)];
  if (ck->data == NULL) {
    return true;
  }
  uint8_t *buf = malloc(2 * sizeof(uint32_t) + ck->len);
  size_t off = 0;
  put_u32(buf, &off, job->job_id);
  put_bytes(buf, &off, ck->data, ck->len);
  bool sent = send_message(w->socket, SCHED_JOB_CHECKPOINT, buf, off);
  free(buf);
  if (sent) {
    sched_log("[SCHEDULER] Job %d: sent checkpoint #%d (%u bytes) -> Worker %d", job->job_id, ck->number, ck->len, w->info.worker_id);
  }
  return sent;
}

// Section 14: a migrated job avoids the worker it left, if another one fits
static bool skip_migrated_from(struct sched_state *st, const struct Job *job, const struct worker_slot *w) {
  int from = st->job_migrated_from[job_index(st, job)];
  if (from == 0 || w->info.worker_id != from) {
    return false;
  }
  for (int i = 0; i < st->worker_count; i++) {
    const struct worker_slot *other = &st->workers[i];
    if (other->info.worker_id != from && worker_fits(&other->info, job)) {
      return true;
    }
  }
  return false;
}

// Load-aware scheduling 
static bool push_job_to_worker(struct sched_state *st, struct Job *job) {
  struct worker_slot *best = NULL;
  struct worker_slot *runner_up = NULL;
  for (int i = 0; i < st->worker_count; i++) {
    struct worker_slot *w = &st->workers[i];
    if (!worker_fits(&w->info, job) || skip_migrated_from(st, job, w)) {
      continue;
    }
    if (!best || less_busy(st, w, best)) {
      runner_up = best;
      best = w;
    } else if (!runner_up || less_busy(st, w, runner_up)) {
      runner_up = w;
    }
  }
  // the checkpoint goes first, so the worker has it when the job starts
  if (!best || !send_checkpoint(st, best, job) || !send_start_job(best->socket, job)) {
    return false;
  }

  if (!runner_up) {
    sched_log("[SCHEDULER] Job %d -> Worker %d (only qualifying worker)", job->job_id, best->info.worker_id);
  } else if (best->cpu_load_percent != runner_up->cpu_load_percent) {
    sched_log("[SCHEDULER] Job %d -> Worker %d (chosen over %d: CPU %u%% vs %u%%)", job->job_id, best->info.worker_id, runner_up->info.worker_id, best->cpu_load_percent, runner_up->cpu_load_percent);
  } else {
    sched_log("[SCHEDULER] Job %d -> Worker %d (chosen over %d: CPU %u%% vs %u%%, jobs %d vs %d)", job->job_id, best->info.worker_id, runner_up->info.worker_id, best->cpu_load_percent, runner_up->cpu_load_percent, running_job_count(st, best->info.worker_id), running_job_count(st, runner_up->info.worker_id));
  }

  job->state = RUNNING;
  job->attempts++;
  st->job_worker_ids[job_index(st, job)] = best->info.worker_id;
  st->job_migrated_from[job_index(st, job)] = 0;
  st->job_migrating[job_index(st, job)] = false;
  best->info.free_cores -= job->cores;
  best->info.free_ram -= job->ram;
  best->info.free_gpu -= job->gpu;
  return true;
}

void schedule_pending_jobs(struct sched_state *st) {
  struct Job *job;
  while ((job = next_scheduled_job(st)) != NULL) {
    if (!push_job_to_worker(st, job)) {
      break;
    }
  }
}
