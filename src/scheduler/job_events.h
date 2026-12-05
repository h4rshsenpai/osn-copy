#ifndef JOB_EVENTS_H
#define JOB_EVENTS_H

#include "sched_state.h"

// a job in one of these states won't run or print again
bool job_state_is_final(enum JobState s);

// WORKER_JOB_EVENT payload: a JobEvent from the worker on `sock`. Applies the
// state change it reports (started, finished, stopped for preempt/migrate)
void handle_worker_job_event(struct sched_state *st, int sock, const struct Message *m);

// send the JobEvent bytes of m to the job's owner as a JOB_EVENT. Every job
// state change goes through here, so it also ends logs -f follows
void forward_job_event(struct sched_state *st, const struct Job *job, const struct Message *m);
// tell the owner the job is now in job->state; reason is shown with it
void announce_job_state(struct sched_state *st, const struct Job *job, const char *reason);
// job->state was just set to a final state: keep the reason, tell the owner,
// end log follows, and settle the jobs that depend on it (Section 8)
void job_reached_final(struct sched_state *st, struct Job *job, const char *reason);
// a text line for every connected client logged in as user
void send_text_event(struct sched_state *st, const char *user, const char *text);

#endif
