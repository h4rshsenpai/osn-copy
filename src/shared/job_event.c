#include "job_event.h"

void encode_job_event(uint8_t *buf, size_t *off, const struct JobEvent *e) {
  put_u32(buf, off, e->job_id);
  put_u32(buf, off, e->state);
  put_u32(buf, off, e->ram);
  put_u32(buf, off, e->page_fault_count);
  put_u32(buf, off, e->cpu_time);
  put_str(buf, off, e->failure_reason ? e->failure_reason : "");
  put_str(buf, off, e->logs ? e->logs : "");
}

void decode_job_event(const uint8_t *buf, size_t *off, struct JobEvent *e) {
  e->job_id = get_u32(buf, off);
  e->state = get_u32(buf, off);
  e->ram = get_u32(buf, off);
  e->page_fault_count = get_u32(buf, off);
  e->cpu_time = get_u32(buf, off);
  e->failure_reason = get_str(buf, off);
  e->logs = get_str(buf, off);
}

void free_job_event(struct JobEvent *e) {
  free((char *)e->failure_reason);
  free((char *)e->logs);
  e->failure_reason = NULL;
  e->logs = NULL;
}
