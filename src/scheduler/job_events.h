#ifndef JOB_EVENTS_H
#define JOB_EVENTS_H

#include "sched_state.h"

// a job in one of these states won't run or print again
bool job_state_is_final(enum JobState s);

// WORKER_JOB_EVENT payload: a JobEvent. Applies a worker-reported state change
void handle_worker_job_event(struct sched_state *st, const struct Message *m);

// send the JobEvent bytes of m to the job's owner as a JOB_EVENT. Every job
// state change goes through here, so it also ends logs -f follows
void forward_job_event(struct sched_state *st, const struct Job *job, const struct Message *m);
// a state change the scheduler made itself: tell the owner the job is now in
// job->state, as if a worker had reported it
void announce_job_state(struct sched_state *st, const struct Job *job, const char *reason);

#endif
