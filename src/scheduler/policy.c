#include "policy.h"
#include "binaries.h"
#include "common.h"
#include "messages.h"
#include "preempt.h"
#include "sched_state.h"
#include "workers.h"
#include <stdlib.h>
#include <string.h>

constexpr uint64_t PRIORITY_AGE_INTERVAL_MS = 10000;

/* ---------------- fair-share user quotas (Section 11) ---------------- */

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

/* ---------------- ordering: FIFO and PRIORITY with aging ---------------- */

int effective_priority(const struct sched_state *st, const struct Job *job) {
  if (st->alg != PRIORITY) {
    return job->priority;
  }
  uint64_t steps = (monotonic_ms() - job->enqueue_time_ms) / PRIORITY_AGE_INTERVAL_MS;
  if (steps >= (uint64_t)(job->priority - 1)) {
    return 1;
  }
  return job->priority - (int)steps;
}

// print each priority improvement of a queued job once
static void log_priority_aging(struct sched_state *st) {
  for (int i = 0; i < st->job_count; i++) {
    struct Job *job = &st->jobs[i];
    if (job->state != QUEUED) {
      continue;
    }
    int priority = effective_priority(st, job);
    if (priority < job->last_logged_priority) {
      sched_log("[SCHEDULER] Job %d aged: priority %d -> %d (waited %llus)", job->job_id, job->last_logged_priority, priority, (unsigned long long)((monotonic_ms() - job->enqueue_time_ms) / 1000));
      job->last_logged_priority = priority;
    }
  }
}

struct order_key {
  int idx;
  int prio; // effective priority; equal for every job under FIFO
  int job_id;
};

static int order_cmp(const void *a, const void *b) {
  const struct order_key *x = a, *y = b;
  if (x->prio != y->prio) {
    return x->prio - y->prio;
  }
  return x->job_id - y->job_id; // older submission first
}

/* ---------------- choosing a worker (4D, 13) ---------------- */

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

struct candidate {
  struct worker_slot *w;
  bool idle;
  bool cached;
  int jobs;
};

static struct candidate make_candidate(struct sched_state *st, struct worker_slot *w, const struct job_meta *meta) {
  int jobs = running_job_count(st, w->info.worker_id);
  return (struct candidate){
      .w = w,
      .idle = jobs == 0,
      .cached = meta->binary && worker_has_program(w, meta->binary->hash),
      .jobs = jobs,
  };
}

// idle > binary cached > lowest CPU load > fewest running jobs
static bool better(const struct candidate *a, const struct candidate *b) {
  if (a->idle != b->idle) {
    return a->idle;
  }
  if (a->cached != b->cached) {
    return a->cached;
  }
  if (a->w->cpu_load_percent != b->w->cpu_load_percent) {
    return a->w->cpu_load_percent < b->w->cpu_load_percent;
  }
  return a->jobs < b->jobs;
}

static void log_choice(const struct Job *job, const struct candidate *best, const struct candidate *runner_up) {
  int id = best->w->info.worker_id;
  if (!runner_up) {
    sched_log("[SCHEDULER] Job %d -> Worker %d (only qualifying worker)", job->job_id, id);
    return;
  }
  int other = runner_up->w->info.worker_id;
  if (best->idle != runner_up->idle) {
    sched_log("[SCHEDULER] Job %d -> Worker %d (chosen over %d: idle vs busy)", job->job_id, id, other);
  } else if (best->cached != runner_up->cached) {
    sched_log("[SCHEDULER] Job %d -> Worker %d (chosen over %d: binary cached vs not cached, both %s)", job->job_id, id, other, best->idle ? "idle" : "busy");
  } else if (best->w->cpu_load_percent != runner_up->w->cpu_load_percent) {
    sched_log("[SCHEDULER] Job %d -> Worker %d (chosen over %d: CPU %u%% vs %u%%)", job->job_id, id, other, best->w->cpu_load_percent, runner_up->w->cpu_load_percent);
  } else if (best->jobs != runner_up->jobs) {
    sched_log("[SCHEDULER] Job %d -> Worker %d (chosen over %d: CPU %u%% vs %u%%, jobs %d vs %d)", job->job_id, id, other, best->w->cpu_load_percent, runner_up->w->cpu_load_percent, best->jobs, runner_up->jobs);
  } else {
    sched_log("[SCHEDULER] Job %d -> Worker %d (chosen over %d: tie on idle, cache, CPU %u%% and jobs)", job->job_id, id, other, best->w->cpu_load_percent);
  }
}

// step 2 (match) and step 3 (choose). NULL if no worker qualifies
static struct worker_slot *choose_worker(struct sched_state *st, const struct Job *job) {
  const struct job_meta *meta = job_meta_of(st, job);
  struct candidate best = {}, runner_up = {};
  for (int i = 0; i < st->worker_count; i++) {
    struct worker_slot *w = &st->workers[i];
    if (!worker_fits(&w->info, job) || skip_migrated_from(st, job, w)) {
      continue;
    }
    struct candidate c = make_candidate(st, w, meta);
    if (!best.w || better(&c, &best)) {
      runner_up = best;
      best = c;
    } else if (!runner_up.w || better(&c, &runner_up)) {
      runner_up = c;
    }
  }
  if (best.w) {
    log_choice(job, &best, runner_up.w ? &runner_up : NULL);
  }
  return best.w;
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

// after a worker is chosen: checkpoint first, then the program
static bool start_job_on(struct sched_state *st, struct Job *job, struct worker_slot *w) {
  int idx = job_index(st, job);
  // the start message carries the RUNNING state the job is about to be in
  job->state = RUNNING;
  if (!send_checkpoint(st, w, job) || !send_start_job(st, w, job, false)) {
    job->state = QUEUED; // the connection is going; heartbeats will sort it out
    return false;
  }
  job->attempts++;
  st->job_worker_ids[idx] = w->info.worker_id;
  st->job_migrated_from[idx] = 0;
  st->job_migrating[idx] = false;
  st->job_quota_logged_rival[idx] = 0;
  w->info.free_cores -= job->cores;
  w->info.free_ram -= job->ram;
  w->info.free_gpu -= job->gpu;
  sched_log("[SCHEDULER] Job %d QUEUED -> RUNNING on Worker %d (attempt %d)", job->job_id, w->info.worker_id, job->attempts);
  return true;
}

/* ---------------- the pass ---------------- */

void schedule_pending_jobs(struct sched_state *st) {
  // before looking at any job: QUEUED only, aging, ordering
  if (st->alg == PRIORITY) {
    log_priority_aging(st);
  }
  struct order_key *order = malloc(sizeof *order * (size_t)(st->job_count + 1));
  int n = 0;
  for (int i = 0; i < st->job_count; i++) {
    if (st->jobs[i].state == QUEUED) {
      order[n++] = (struct order_key){i, effective_priority(st, &st->jobs[i]), st->jobs[i].job_id};
    }
  }
  qsort(order, (size_t)n, sizeof *order, order_cmp);

  for (int k = 0; k < n; k++) {
    struct Job *job = &st->jobs[order[k].idx];
    if (job->state != QUEUED) {
      continue;
    }
    // 1. preempted-job hold, 2. user quota
    if (preempt_hold(st, job) || quota_skip(st, job)) {
      continue;
    }
    // 3. resource match, 4. choose a worker
    struct worker_slot *w = choose_worker(st, job);
    if (w && start_job_on(st, job, w)) {
      continue;
    }
    // 5. no match: a priority 1 job tries preemption, then FIFO stops
    if (!w && job->priority == 1) {
      try_preempt(st, job);
    }
    if (st->alg == FIFO) {
      break;
    }
  }
  free(order);
}
