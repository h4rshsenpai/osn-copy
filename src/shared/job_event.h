#ifndef JOB_EVENT_H
#define JOB_EVENT_H

#include "common.h"
#include "messages.h"

/* JobEvent payload: u32 job_id, state, ram, page_fault_count, cpu_time,
 * str failure_reason, str logs. decode_job_event mallocs both strings.
 * JOB_EVENT (scheduler -> client) prefixes it with u32 worker_id (0 if the
 * job isn't on a worker) and u32 attempt (times sent to a worker). */
void encode_job_event(uint8_t *buf, size_t *off, const struct JobEvent *e);
void decode_job_event(const uint8_t *buf, size_t *off, struct JobEvent *e);
void free_job_event(struct JobEvent *e);

#endif
