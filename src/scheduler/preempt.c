#include "preempt.h"
#include "common.h"
#include "job_events.h"
#include "jobs.h"
#include "workers.h"
#include <limits.h>
#include <stdlib.h>

bool preempt_hold(struct sched_state *st, struct Job *job) {
  struct job_meta *meta = job_meta_of(st, job);
  if (meta->held_for == 0) {
    return false;
  }
  const struct Job *winner = find_job(st, meta->held_for);
  if (winner && winner->state == QUEUED) {
    return true;
  }
  meta->held_for = 0; // it started, or will never start: the hold is over
  return false;
}

// a running job on the worker that we may kill for a priority 1 job
static bool can_be_victim(struct sched_state *st, int idx, int worker_id) {
  const struct Job *job = &st->jobs[idx];
  const struct job_meta *meta = &st->job_meta[idx];
  return job->state == RUNNING && st->job_worker_ids[idx] == worker_id && meta->preemptible && job->priority > 1 && !meta->preempt_kill_sent && !st->job_migrating[idx] && st->job_cancel_clients[idx] == -1;
}

static const struct sched_state *g_sort_st; // for the qsort comparator

// lowest priority (highest number) first; among equals, newest first
static int victim_order(const void *a, const void *b) {
  const struct Job *x = &g_sort_st->jobs[*(const int *)a];
  const struct Job *y = &g_sort_st->jobs[*(const int *)b];
  if (x->priority != y->priority) {
    return y->priority - x->priority;
  }
  return y->job_id - x->job_id;
}

// the fewest victims on w that free enough for job; returns how many were
// written to victims (0 if this worker can't make room)
static int pick_victims(struct sched_state *st, const struct worker_slot *w, const struct Job *job, int *victims) {
  const struct WorkerInfo *info = &w->info;
  if (info->worker_status != WORKER_ALIVE || info->total_cores < job->cores || info->total_ram < job->ram || info->total_gpu < job->gpu) {
    return 0;
  }
  int *candidates = malloc(sizeof(int) * (size_t)(st->job_count + 1));
  int n_candidates = 0;
  for (int i = 0; i < st->job_count; i++) {
    if (can_be_victim(st, i, info->worker_id)) {
      candidates[n_candidates++] = i;
    }
  }
  g_sort_st = st;
  qsort(candidates, (size_t)n_candidates, sizeof *candidates, victim_order);

  int lack_cores = job->cores - info->free_cores;
  int lack_ram = job->ram - info->free_ram;
  int lack_gpu = job->gpu - info->free_gpu;
  int n = 0;
  for (int c = 0; c < n_candidates && (lack_cores > 0 || lack_ram > 0 || lack_gpu > 0); c++) {
    const struct Job *v = &st->jobs[candidates[c]];
    // only kill a job that frees something we're short of
    bool helps = (lack_cores > 0 && v->cores > 0) || (lack_ram > 0 && v->ram > 0) || (lack_gpu > 0 && v->gpu > 0);
    if (!helps) {
      continue;
    }
    victims[n++] = candidates[c];
    lack_cores -= v->cores;
    lack_ram -= v->ram;
    lack_gpu -= v->gpu;
  }
  free(candidates);
  return lack_cores > 0 || lack_ram > 0 || lack_gpu > 0 ? 0 : n;
}

bool try_preempt(struct sched_state *st, struct Job *job) {
  // victims already being stopped for this job: wait for them
  for (int i = 0; i < st->job_count; i++) {
    if (st->job_meta[i].held_for == job->job_id && st->job_meta[i].preempt_kill_sent && st->jobs[i].state == RUNNING) {
      return true;
    }
  }

  struct worker_slot *best = NULL;
  int *best_victims = malloc(sizeof(int) * (size_t)(st->job_count + 1));
  int *victims = malloc(sizeof(int) * (size_t)(st->job_count + 1));
  int best_n = INT_MAX;
  for (int i = 0; i < st->worker_count; i++) {
    int n = pick_victims(st, &st->workers[i], job, victims);
    if (n > 0 && n < best_n) {
      best = &st->workers[i];
      best_n = n;
      int *tmp = best_victims;
      best_victims = victims;
      victims = tmp;
    }
  }
  free(victims);
  if (!best) {
    free(best_victims);
    return false;
  }

  for (int v = 0; v < best_n; v++) {
    int idx = best_victims[v];
    struct Job *victim = &st->jobs[idx];
    if (!send_kill_job(best->socket, victim->job_id, KILL_REASON_PREEMPT)) {
      continue;
    }
    st->job_meta[idx].preempt_kill_sent = true;
    st->job_meta[idx].held_for = job->job_id;
    sched_log("[SCHEDULER] Preempting Job %d (priority %d, user %s) on Worker %d to make room for Job %d (priority 1, user %s)", victim->job_id, victim->priority, victim->owner_username, best->info.worker_id, job->job_id, job->owner_username);
  }
  free(best_victims);
  return true;
}

void requeue_preempted_job(struct sched_state *st, struct Job *job) {
  int idx = job_index(st, job);
  struct job_meta *meta = &st->job_meta[idx];
  int from = st->job_worker_ids[idx];
  release_job(st, job);
  job->state = QUEUED;
  job->attempts--; // a preemption isn't a fault
  job->enqueue_time_ms = monotonic_ms();
  job->last_logged_priority = job->priority;
  st->job_worker_ids[idx] = 0;
  meta->preempt_kill_sent = false;

  int ckpt = st->job_checkpoints[idx].number;
  sched_log("[SCHEDULER] Job %d RUNNING -> QUEUED (preempted on Worker %d for Job %d, no attempt used)", job->job_id, from, meta->held_for);
  char reason[200];
  if (ckpt > 0) {
    snprintf(reason, sizeof reason, "was preempted on Worker %d for priority 1 Job %d and moved back to QUEUED; it resumes from checkpoint #%d", from, meta->held_for, ckpt);
  } else {
    snprintf(reason, sizeof reason, "was preempted on Worker %d for priority 1 Job %d and moved back to QUEUED", from, meta->held_for);
  }
  announce_job_state(st, job, reason);
}
