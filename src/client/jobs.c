#include "client.h"
#include "common.h"
#include "job_event.h"
#include "messages.h"
#include <string.h>

/* ---------------- events ---------------- */

// JOB_EVENT payload: u32 worker_id, u32 attempt, JobEvent
void print_job_event(const uint8_t *buf, size_t *off) {
  uint32_t worker_id = get_u32(buf, off);
  uint32_t attempt = get_u32(buf, off);
  struct JobEvent e;
  decode_job_event(buf, off, &e);
  switch (e.state) {
  case RUNNING:
    if (attempt > 1) {
      printf("[Event] Job %d (attempt %u) RUNNING on Worker %u.\n", e.job_id, attempt, worker_id);
    } else {
      printf("[Event] Job %d RUNNING on Worker %u.\n", e.job_id, worker_id);
    }
    break;
  case QUEUED:
    if (e.failure_reason[0]) {
      // stopped by the scheduler (migrate): the reason says where it resumes
      printf("[Event] Job %d %s.\n", e.job_id, e.failure_reason);
    } else {
      printf("[Event] Job %d (attempt %u) moved back to QUEUED.\n", e.job_id, attempt);
    }
    break;
  case FAILED_PERMANENT:
    printf("[Event] Job %d FAILED_PERMANENT after %u attempts.\n", e.job_id, attempt);
    break;
  case COMPLETED:
    printf("[Event] Job %d COMPLETED successfully.\n", e.job_id);
    break;
  case FAILED:
    printf("[Event] Job %d FAILED. Reason: %s.\n", e.job_id, e.failure_reason);
    break;
  case CANCELLED:
    // a job that never reached a worker was cancelled while still queued
    printf("[Event] Job %d %s -> CANCELLED.\n", e.job_id, worker_id ? "RUNNING" : "QUEUED");
    break;
  default:
    printf("[Event] Job %d %s.\n", e.job_id, job_state_str(e.state));
    break;
  }
  free_job_event(&e);
}

/* ---------------- commands ---------------- */

#define SUBMIT_USAGE                                                           \
  "usage: submit <file> -cores <num> -ram <MB> -time <sec> -prio <num> "      \
  "[-gpu <num>] [-- args...]\n"

void cmd_submit(struct ClientState *st, int ntok, char **tok) {
  if (ntok < 2) {
    printf(SUBMIT_USAGE);
    return;
  }
  // -1 marks a mandatory flag that hasn't been given yet
  int priority = -1, cores = -1, ram = -1, max_time = -1, gpu = 0;
  int i = 2;
  for (; i < ntok && strcmp(tok[i], "--") != 0; i += 2) {
    int *field = NULL;
    int min = 1;
    if (strcmp(tok[i], "-prio") == 0) {
      field = &priority;
    } 
    else if (strcmp(tok[i], "-cores") == 0) {
      field = &cores;
    } 
    else if (strcmp(tok[i], "-ram") == 0) {
      field = &ram;
    } 
    else if (strcmp(tok[i], "-time") == 0) {
      field = &max_time;
    } 
    else if (strcmp(tok[i], "-gpu") == 0) {
      field = &gpu;
      min = 0;
    }
    if (!field) {
      printf("unknown option %s\n" SUBMIT_USAGE, tok[i]);
      return;
    }
    if (i + 1 >= ntok || !parse_int(tok[i + 1], min, field)) {
      printf("invalid or missing value for %s\n" SUBMIT_USAGE, tok[i]);
      return;
    }
  }
  const char *missing = cores == -1 ? "-cores" : ram == -1 ? "-ram" : max_time == -1 ? "-time" : priority == -1 ? "-prio" : NULL;
  if (missing) {
    printf("missing required option %s\n" SUBMIT_USAGE, missing);
    return;
  }
  if (i < ntok) {
    i++; // skip "--"
  }

  uint8_t buf[REQ_BUF_SIZE];
  size_t off = 0;
  put_str(buf, &off, tok[1]);
  put_u32(buf, &off, priority);
  put_u32(buf, &off, cores);
  put_u32(buf, &off, ram);
  put_u32(buf, &off, max_time);
  put_u32(buf, &off, gpu);
  put_u8(buf, &off, ntok - i); // argc
  for (; i < ntok; i++) {
    put_str(buf, &off, tok[i]);
  }

  struct Message reply;
  if (!client_request(st, SUBMIT_JOB, buf, off, SUBMIT_JOB_RESPONSE, &reply)) {
    return;
  }
  off = 0;
  uint32_t job_id = get_u32(reply.data, &off);
  if (job_id == 0) {
    printf("[Client] Submit failed: job queue full or executable not readable.\n");
  } else {
    printf("[Client] Job submitted.\n");
    printf("[Client] Job ID assigned: %u\n", job_id);
  }
  free_message(&reply);
}

void cmd_status(struct ClientState *st, int job_id) {
  struct Message reply;
  if (!client_request_job(st, STATUS_REQUEST, job_id, STATUS_RESPONSE, &reply)) {
    return;
  }
  size_t off = 0;
  uint32_t state = get_u32(reply.data, &off);
  uint32_t worker_id = get_u32(reply.data, &off);
  char *owner = get_str(reply.data, &off);
  struct JobEvent e;
  decode_job_event(reply.data, &off, &e);
  uint32_t ckpt_number = get_u32(reply.data, &off);
  uint32_t ckpt_size = get_u32(reply.data, &off);
  uint32_t ckpt_age = get_u32(reply.data, &off);
  // the scheduler reports a missing job as FAILED with this reason
  if (strcmp(e.failure_reason, "job not found") == 0) {
    printf("[Job %d] Not found.\n", job_id);
  } else {
    printf("[Job %d] Status: %s\n", job_id, job_state_str(state));
    printf("[Job %d] User: %s\n", job_id, owner[0] ? owner : "unknown");
    if (worker_id == 0) {
      printf("[Job %d] Assigned to: None\n", job_id);
    } else {
      printf("[Job %d] Assigned to: Worker %u\n", job_id, worker_id);
    }
    if (ckpt_number > 0) {
      printf("[Job %d] Checkpoint: #%u, %u bytes, %us ago\n", job_id, ckpt_number, ckpt_size, ckpt_age);
    }
  }
  free_job_event(&e);
  free(owner);
  free_message(&reply);
}

void cmd_cancel(struct ClientState *st, int job_id) {
  struct Message reply;
  if (!client_request_job(st, CANCEL_JOB, job_id, CANCEL_JOB_RESPONSE, &reply)) {
    return;
  }
  size_t off = 0;
  printf("%s job %d\n", get_u8(reply.data, &off) ? "cancelled" : "could not cancel", job_id);
  free_message(&reply);
}

void cmd_migrate(struct ClientState *st, int job_id) {
  struct Message reply;
  if (!client_request_job(st, MIGRATE_JOB, job_id, MIGRATE_JOB_RESPONSE, &reply)) {
    return;
  }
  size_t off = 0;
  bool ok = get_u8(reply.data, &off);
  uint32_t worker_id = get_u32(reply.data, &off);
  uint32_t checkpoint = get_u32(reply.data, &off);
  char *error = get_str(reply.data, &off);
  if (!ok) {
    printf("[Client] Cannot migrate: %s.\n", error);
  } else if (checkpoint > 0) {
    printf("[Client] Migrating Job %d off Worker %u. It will resume from checkpoint #%u.\n", job_id, worker_id, checkpoint);
  } else {
    printf("[Client] Migrating Job %d off Worker %u. It has no checkpoint yet, so it " "may restart from the beginning.\n", job_id, worker_id);
  }
  free(error);
  free_message(&reply);
}

void cmd_nodes(struct ClientState *st) {
  struct Message reply;
  if (!client_request(st, NODES_REQUEST, NULL, 0, NODES_RESPONSE, &reply)) {
    return;
  }
  size_t off = 0;
  const uint8_t *d = reply.data;
  uint8_t n_workers = get_u8(d, &off);
  printf("--- Cluster Status ---\n");
  printf("ID    Status     Cores (Free/Total)  RAM (Free/Total)  GPU (Free/Total)  Jobs\n");
  for (int w = 0; w < n_workers; w++) {
    
    uint32_t id = get_u32(d, &off);
    uint32_t state = get_u32(d, &off);
    uint32_t free_cores = get_u32(d, &off);
    uint32_t total_cores = get_u32(d, &off);
    uint32_t free_ram = get_u32(d, &off);
    uint32_t total_ram = get_u32(d, &off);
    uint32_t free_gpu = get_u32(d, &off);
    uint32_t total_gpu = get_u32(d, &off);
    uint8_t n_jobs = get_u8(d, &off);
    
    char cores[32], ram[32], gpu[32];
    snprintf(cores, sizeof cores, "%u / %u", free_cores, total_cores);
    snprintf(ram, sizeof ram, "%u / %u", free_ram, total_ram);
    snprintf(gpu, sizeof gpu, "%u / %u", free_gpu, total_gpu);
    printf("%-6u%-11s%-20s%-18s%-18s%u\n", id, worker_state_str(state), cores, ram, gpu, n_jobs);
    for (int j = 0; j < n_jobs; j++) {
      (void)get_u32(d, &off); // job ids aren't shown
    }
  }
  printf("----------------------\n");
  free_message(&reply);
}
