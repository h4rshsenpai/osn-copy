#ifndef POLICY_H
#define POLICY_H

struct sched_state;

/* Scheduling policy: picks the next QUEUED job (FIFO or PRIORITY with aging,
 * both subject to the fair-share quota) and places it on the least busy
 * worker that fits, until no more jobs can start. Once per event-loop pass */
void schedule_pending_jobs(struct sched_state *st);

#endif
