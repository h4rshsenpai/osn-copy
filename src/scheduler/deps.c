#include "deps.h"
#include "common.h"
#include "job_events.h"
#include "jobs.h"
#include <string.h>

static bool contains(const int *ids, int n, int id) {
  for (int i = 0; i < n; i++) {
    if (ids[i] == id) {
      return true;
    }
  }
  return false;
}

bool resolve_dependencies(struct sched_state *st, const struct dep_ref *refs, int n, int **out, int *n_out, char *err, size_t err_len) {
  *out = NULL;
  *n_out = 0;
  int cap = 0;
  for (int r = 0; r < n; r++) {
    bool found = false;
    for (int j = 0; j < st->job_count; j++) {
      const struct Job *job = &st->jobs[j];
      bool match = refs[r].is_group ? st->job_meta[j].group_id == refs[r].id : job->job_id == refs[r].id;
      if (!match) {
        continue;
      }
      found = true;
      if (contains(*out, *n_out, job->job_id)) {
        continue;
      }
      if (*n_out == cap) {
        cap = cap ? 2 * cap : 8;
        *out = realloc(*out, (size_t)cap * sizeof **out);
      }
      (*out)[(*n_out)++] = job->job_id;
    }
    if (!found) {
      snprintf(err, err_len, refs[r].is_group ? "group %d does not exist" : "Job %d does not exist", refs[r].id);
      free(*out);
      *out = NULL;
      *n_out = 0;
      return false;
    }
  }
  return true;
}

static bool dependency_failed(enum JobState s) {
  return s == FAILED || s == FAILED_PERMANENT || s == CANCELLED;
}

// the first dependency that failed, or NULL. *all_done: every one COMPLETED
static const struct Job *check_dependencies(struct sched_state *st, const struct Job *job, bool *all_done) {
  const struct job_meta *meta = job_meta_of(st, job);
  *all_done = true;
  for (int i = 0; i < meta->n_deps; i++) {
    const struct Job *dep = find_job(st, meta->deps[i]);
    if (!dep) {
      continue;
    }
    if (dependency_failed(dep->state)) {
      return dep;
    }
    if (dep->state != COMPLETED) {
      *all_done = false;
    }
  }
  return NULL;
}

void apply_initial_dependency_state(struct sched_state *st, struct Job *job, char *why, size_t why_len) {
  why[0] = '\0';
  bool all_done;
  const struct Job *failed = check_dependencies(st, job, &all_done);
  if (failed) {
    job->state = CANCELLED;
    snprintf(why, why_len, "dependency Job %d is already %s", failed->job_id, job_state_str(failed->state));
  } else {
    job->state = all_done ? QUEUED : WAITING;
  }
}

void describe_pending_dependencies(struct sched_state *st, const struct Job *job, char *buf, size_t len) {
  const struct job_meta *meta = job_meta_of(st, job);
  size_t used = 0;
  int pending = 0;
  buf[0] = '\0';
  for (int i = 0; i < meta->n_deps; i++) {
    const struct Job *dep = find_job(st, meta->deps[i]);
    if (!dep || dep->state == COMPLETED) {
      continue;
    }
    int n = snprintf(buf + used, len - used, "%s%d", pending ? ", " : "", dep->job_id);
    if (n < 0 || (size_t)n >= len - used) {
      break;
    }
    used += (size_t)n;
    pending++;
  }
  if (pending > 0) {
    // "Job 1" or "Jobs 1, 2"
    char *list = copy_string(buf);
    snprintf(buf, len, "%s %s", pending == 1 ? "Job" : "Jobs", list);
    free(list);
  }
}

void dependencies_on_job_final(struct sched_state *st, const struct Job *done) {
  for (int i = 0; i < st->job_count; i++) {
    struct Job *job = &st->jobs[i];
    if (job->state != WAITING || !contains(st->job_meta[i].deps, st->job_meta[i].n_deps, done->job_id)) {
      continue;
    }
    if (dependency_failed(done->state)) {
      char reason[160];
      snprintf(reason, sizeof reason, "WAITING -> CANCELLED (dependency Job %d %s)", done->job_id, job_state_str(done->state));
      job->state = CANCELLED;
      sched_log("[SCHEDULER] Job %d %s", job->job_id, reason);
      job_reached_final(st, job, reason); // cascades down the chain
      continue;
    }
    bool all_done;
    if (check_dependencies(st, job, &all_done) == NULL && all_done) {
      job->state = QUEUED;
      job->enqueue_time_ms = monotonic_ms();
      job->last_logged_priority = job->priority;
      sched_log("[SCHEDULER] Job %d WAITING -> QUEUED (dependencies satisfied)", job->job_id);
      announce_job_state(st, job, "moved from WAITING to QUEUED (dependency satisfied)");
    }
  }
}
