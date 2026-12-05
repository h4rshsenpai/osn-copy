#ifndef PREEMPT_H
#define PREEMPT_H

#include "sched_state.h"

/* Section 10: preemptible jobs.
 *
 * When no worker qualifies for a priority 1 job (step 4 of the pass), the
 * scheduler looks for a worker where killing some preemptible jobs would free
 * enough cores, RAM and GPUs, and kills just enough of them: lowest priority
 * first, most recently submitted first among equals. A preempted job goes back
 * to QUEUED without using an attempt, and isn't tried again until the
 * priority 1 job has started (or was cancelled / failed before starting). */

// true if the job made room for a priority 1 job that hasn't started yet
bool preempt_hold(struct sched_state *st, struct Job *job);
// try to make room for job; true if kills were sent (or are still in flight)
bool try_preempt(struct sched_state *st, struct Job *job);
// the worker stopped a victim: back to QUEUED, no attempt used
void requeue_preempted_job(struct sched_state *st, struct Job *job);

#endif
