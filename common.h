#ifndef COMMON_H
#define COMMON_H

#include <stddef.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>

[[noreturn]] void die(char *msg);

uint64_t monotonic_ms(void);
void sched_log(const char *fmt, ...);
char *copy_string(const char *value); // malloc'd copy

enum JobState {
  QUEUED,
  RUNNING,
  COMPLETED,
  FAILED,
  CANCELLED,
  WAITING,
  LOST,
  FAILED_PERMANENT
};

struct Job {
  enum JobState state;
  int job_id;
  int priority;
  int cores;
  int ram;
  int max_time;
  int gpu;
  const char *executable_path;
  uint32_t executable_size;
  const uint8_t *executable_data;
  const char *owner_username;
  uint64_t enqueue_time_ms;
  int last_logged_priority; // last priority printed by the aging log
  int attempts; // times the job has been sent to a worker
};

struct JobEvent {
  int job_id;
  enum JobState state;
  int ram;
  int page_fault_count;
  int cpu_time;
  const char *failure_reason;
  const char *logs;
};

enum WorkerStatus { WORKER_ALIVE, WORKER_SUSPECTED, WORKER_DEAD, WORKER_DRAINING };

struct WorkerInfo {
  int worker_id;
  enum WorkerStatus worker_status;
  int free_cores;
  int total_cores;
  int free_ram;
  int total_ram;
  int free_gpu;
  int total_gpu;
  uint32_t n_running_jobs;
  int *running_job_ids;
};

const char *job_state_str(uint32_t s);
const char *worker_state_str(uint32_t s);

/* ---------------- wire format ----------------
  // Every message on the socket is (u32 len | u8 type | payload) (len = 1 + payload size)
  // Payload fields, in a fixed order per message type:
 
*/

struct Message; // messages.h

// send one message: len | type | payload
bool send_message(int sock, uint8_t type, const uint8_t *payload, uint32_t len);
// --> receive exactly one message; msg->data is a malloc'd copy of the payload.
//     false on disconnect, error or timeout (SO_RCVTIMEO)

bool recv_message(int sock, struct Message *msg);
void free_message(struct Message *msg);

// encoders/decoders: read or write at buf + *off and advance *off
const uint8_t *get_bytes(const uint8_t *buf, size_t *off, uint32_t *len);
void put_bytes(uint8_t *buf, size_t *off, const void *data, uint32_t len);

char *get_str(const uint8_t *buf, size_t *off); // malloc'd, NUL-terminated
uint32_t get_u32(const uint8_t *buf, size_t *off);
uint16_t get_u16(const uint8_t *buf, size_t *off);
uint8_t get_u8(const uint8_t *buf, size_t *off);

void put_u8(uint8_t *buf, size_t *off, uint8_t v);
void put_u16(uint8_t *buf, size_t *off, uint16_t v);
void put_u32(uint8_t *buf, size_t *off, uint32_t v);
void put_str(uint8_t *buf, size_t *off, const char *s);

#endif
