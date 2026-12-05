#ifndef DEPS_H
#define DEPS_H

#include "sched_state.h"

/* Section 8: job dependencies and groups.
 *
 * A job with dependencies starts WAITING and is ignored by scheduling. Once
 * every dependency is COMPLETED it becomes QUEUED. If any dependency ends up
 * FAILED, FAILED_PERMANENT or CANCELLED, it becomes CANCELLED too, and so on
 * down the chain. A group dependency (g3) is resolved at submit time into the
 * jobs that are in the group at that moment. */

struct dep_ref {
  int id;
  bool is_group;
};

// turns the -depends-on list into job ids (groups expanded, duplicates
// removed). False, with err filled in, if a job or group doesn't exist.
// *out is malloc'd (NULL when there are none)
bool resolve_dependencies(struct sched_state *st, const struct dep_ref *refs, int n, int **out, int *n_out, char *err, size_t err_len);

// for a new job with dependencies: CANCELLED if one has already failed,
// QUEUED if all are COMPLETED, otherwise WAITING. Sets job->state, and fills
// why with the dependency that failed, if any
void apply_initial_dependency_state(struct sched_state *st, struct Job *job, char *why, size_t why_len);

// "Job 1" / "Jobs 1, 2, 3": the dependencies the job is still waiting on
void describe_pending_dependencies(struct sched_state *st, const struct Job *job, char *buf, size_t len);

// a job reached a final state: release or cancel the jobs waiting on it
void dependencies_on_job_final(struct sched_state *st, const struct Job *job);

#endif
