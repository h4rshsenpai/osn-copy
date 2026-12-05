#ifndef POLICY_H
#define POLICY_H

#include "sched_state.h"

/* One scheduling pass, in the order of "Order of Scheduling Decisions":
 *
 * Before looking at any job: only QUEUED jobs, aging (PRIORITY), ordering.
 * Then for each job: preempted-job hold, user quota, resource match, choose
 * a worker (idle > cached > CPU load > fewest jobs), and if nothing matches,
 * preemption for a priority 1 job, then stop (FIFO) or move on (PRIORITY).
 * After a worker is chosen: checkpoint first, then the program. */
void schedule_pending_jobs(struct sched_state *st);

// submitted priority improved by 1 for every 10 s spent QUEUED, never below 1
int effective_priority(const struct sched_state *st, const struct Job *job);

#endif
