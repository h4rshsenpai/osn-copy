#define _DEFAULT_SOURCE // realpath under -std=c23
#include "client.h"
#include "common.h"
#include "job_event.h"
#include "messages.h"
#include <limits.h>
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
      // the scheduler says why: migrate, preemption, dependency satisfied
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
    printf("[Event] Job %d FAILED. Reason: %s.\n", e.job_id, e.failure_reason[0] ? e.failure_reason : "unknown");
    break;
  case CANCELLED:
    if (e.failure_reason[0]) {
      // e.g. "RUNNING -> CANCELLED (requested by mdot)"
      printf("[Event] Job %d %s.\n", e.job_id, e.failure_reason);
    } else {
      printf("[Event] Job %d %s -> CANCELLED.\n", e.job_id, worker_id ? "RUNNING" : "QUEUED");
    }
    break;
  default:
    printf("[Event] Job %d %s.\n", e.job_id, job_state_str(e.state));
    break;
  }
  free_job_event(&e);
}

/* ---------------- submit ---------------- */

#define SUBMIT_USAGE                                                           \
  "usage: submit <file> -cores <num> -ram <MB> -time <sec> -prio <1-3> "      \
  "[-gpu <num>] [-depends-on <id|gN>,...] [-group <id>] [-preemptible] "      \
  "[-every <sec>] [-- args...]\n"

#define MAX_DEPS 64

struct dep {
  bool is_group;
  int id;
};

// "1,2,g3" -> deps. False on a malformed entry
static bool parse_deps(const char *s, struct dep *deps, int *n) {
  char copy[512];
  snprintf(copy, sizeof copy, "%s", s);
  *n = 0;
  for (char *save = NULL, *t = strtok_r(copy, ",", &save); t; t = strtok_r(NULL, ",", &save)) {
    if (*n == MAX_DEPS) {
      return false;
    }
    bool group = t[0] == 'g' || t[0] == 'G';
    int id;
    if (!parse_int(group ? t + 1 : t, 1, &id)) {
      return false;
    }
    deps[*n].is_group = group;
    deps[(*n)++].id = id;
  }
  return *n > 0;
}

void cmd_submit(struct ClientState *st, int ntok, char **tok) {
  if (ntok < 2) {
    printf(SUBMIT_USAGE);
    return;
  }
  // -1 marks a mandatory flag that hasn't been given yet
  int priority = -1, cores = -1, ram = -1, max_time = -1, gpu = 0, group = 0, every = 0;
  bool preemptible = false;
  struct dep deps[MAX_DEPS];
  int n_deps = 0;
  int i = 2;
  for (; i < ntok && strcmp(tok[i], "--") != 0; i += 2) {
    if (strcmp(tok[i], "-preemptible") == 0) {
      preemptible = true;
      i--; // takes no value
      continue;
    }
    if (strcmp(tok[i], "-depends-on") == 0) {
      if (i + 1 >= ntok || !parse_deps(tok[i + 1], deps, &n_deps)) {
        printf("invalid or missing value for -depends-on (e.g. 1,2,g3)\n" SUBMIT_USAGE);
        return;
      }
      continue;
    }
    int *field = NULL;
    int min = 1;
    if (strcmp(tok[i], "-prio") == 0) {
      field = &priority;
    } else if (strcmp(tok[i], "-cores") == 0) {
      field = &cores;
    } else if (strcmp(tok[i], "-ram") == 0) {
      field = &ram;
    } else if (strcmp(tok[i], "-time") == 0) {
      field = &max_time;
    } else if (strcmp(tok[i], "-gpu") == 0) {
      field = &gpu;
      min = 0;
    } else if (strcmp(tok[i], "-group") == 0) {
      field = &group;
    } else if (strcmp(tok[i], "-every") == 0) {
      field = &every;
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
  if (priority > 3) {
    printf("-prio must be 1, 2 or 3\n");
    return;
  }
  if (every > 0 && n_deps > 0) {
    printf("-every cannot be combined with -depends-on\n");
    return;
  }
  if (i < ntok) {
    i++; // skip "--"
  }

  // the scheduler reads the file itself; give it a path that doesn't depend
  // on the directory it was started from
  char resolved[PATH_MAX];
  const char *program = tok[1];
  if (strchr(program, '/') && realpath(program, resolved)) {
    program = resolved;
  }

  uint8_t buf[REQ_BUF_SIZE + MAX_DEPS * 5];
  size_t off = 0;
  put_str(buf, &off, program);
  put_u32(buf, &off, priority);
  put_u32(buf, &off, cores);
  put_u32(buf, &off, ram);
  put_u32(buf, &off, max_time);
  put_u32(buf, &off, gpu);
  put_u8(buf, &off, ntok - i); // argc
  for (; i < ntok; i++) {
    put_str(buf, &off, tok[i]);
  }
  put_u32(buf, &off, group);
  put_u8(buf, &off, preemptible);
  put_u32(buf, &off, every);
  put_u32(buf, &off, n_deps);
  for (int d = 0; d < n_deps; d++) {
    put_u8(buf, &off, deps[d].is_group);
    put_u32(buf, &off, deps[d].id);
  }

  struct Message reply;
  if (!client_request(st, SUBMIT_JOB, buf, off, SUBMIT_JOB_RESPONSE, &reply)) {
    return;
  }
  off = 0;
  uint8_t status = get_u8(reply.data, &off);
  uint32_t job_id = get_u32(reply.data, &off);
  uint32_t template_id = get_u32(reply.data, &off);
  uint32_t state = get_u32(reply.data, &off);
  char *message = get_str(reply.data, &off);
  switch (status) {
  case SUBMIT_OK:
    if (template_id) {
      printf("[Client] Cron template registered (every %ds).\n", every);
      printf("[Client] Template ID assigned: %u\n", template_id);
    } else {
      if (state == WAITING) {
        printf("[Client] Job submitted (WAITING on %s).\n", message);
      } else if (state == CANCELLED) {
        printf("[Client] Job submitted, but CANCELLED at once: %s.\n", message);
      } else {
        printf("[Client] Job submitted.\n");
      }
      printf("[Client] Job ID assigned: %u\n", job_id);
    }
    break;
  case SUBMIT_QUEUE_FULL:
    printf("[Client] Submit failed: the job queue is full (QUEUE_FULL). Try again later.\n");
    break;
  case SUBMIT_BAD_DEPENDENCY:
    printf("[Client] Submit rejected: %s.\n", message);
    break;
  default:
    printf("[Client] Submit rejected: %s.\n", message);
    break;
  }
  free(message);
  free_message(&reply);
}

/* ---------------- status ---------------- */

void cmd_status(struct ClientState *st, int job_id) {
  struct Message reply;
  if (!client_request_job(st, STATUS_REQUEST, job_id, STATUS_RESPONSE, &reply)) {
    return;
  }
  const uint8_t *d = reply.data;
  size_t off = 0;
  if (reply.data_len < 1 || !get_u8(d, &off)) {
    printf("[Job %d] Not found.\n", job_id);
    free_message(&reply);
    return;
  }
  uint32_t state = get_u32(d, &off);
  uint32_t worker_id = get_u32(d, &off);
  char *owner = get_str(d, &off);
  struct JobEvent e;
  decode_job_event(d, &off, &e);
  uint32_t ckpt_number = get_u32(d, &off);
  uint32_t ckpt_size = get_u32(d, &off);
  uint32_t ckpt_age = get_u32(d, &off);
  uint32_t ram_limit = get_u32(d, &off);
  bool has_telemetry = get_u8(d, &off);
  uint32_t peak_ram = get_u32(d, &off);
  uint32_t attempts = get_u32(d, &off);
  char *program = get_str(d, &off);
  uint32_t priority = get_u32(d, &off);
  uint32_t effective = get_u32(d, &off);
  char *waiting = get_str(d, &off);
  bool preemptible = get_u8(d, &off);
  uint32_t group = get_u32(d, &off);

  printf("Job %d [%s]\n", job_id, job_state_str(state));
  printf("- User: %s\n", owner);
  printf("- Program: %s\n", program);
  if (effective != priority) {
    printf("- Priority: %u (effective %u after aging)%s\n", priority, effective, preemptible ? ", preemptible" : "");
  } else {
    printf("- Priority: %u%s\n", priority, preemptible ? ", preemptible" : "");
  }
  if (group) {
    printf("- Group: %u\n", group);
  }
  if (waiting[0]) {
    printf("- Waiting on: %s\n", waiting);
  }
  if (has_telemetry) {
    if (state == RUNNING) {
      printf("- Current RAM: %dMB / %uMB Limit\n", e.ram, ram_limit);
    } else {
      printf("- Peak RAM: %uMB / %uMB Limit\n", peak_ram, ram_limit);
    }
    printf("- Page Faults: %d\n", e.page_fault_count);
    printf("- CPU Time: %.1fs\n", e.cpu_time / 1000.0);
  } else {
    printf("- RAM Limit: %uMB\n", ram_limit);
  }
  if (attempts > 0) {
    printf("- Attempts: %u\n", attempts);
  }
  if (ckpt_number > 0) {
    printf("- Checkpoint: #%u, %u bytes, %us ago\n", ckpt_number, ckpt_size, ckpt_age);
  }
  if (e.failure_reason[0] && state != RUNNING && state != QUEUED) {
    printf("- Reason: %s\n", e.failure_reason);
  }
  if (worker_id == 0) {
    printf("[Job %d] Assigned to: None\n", job_id);
  } else {
    printf("[Job %d] Assigned to: Worker %u\n", job_id, worker_id);
  }
  free(waiting);
  free(program);
  free_job_event(&e);
  free(owner);
  free_message(&reply);
}

/* ---------------- cancel, migrate, nodes, crons ---------------- */

void cmd_cancel(struct ClientState *st, int job_id) {
  struct Message reply;
  if (!client_request_job(st, CANCEL_JOB, job_id, CANCEL_JOB_RESPONSE, &reply)) {
    return;
  }
  size_t off = 0;
  bool ok = get_u8(reply.data, &off);
  char *message = get_str(reply.data, &off);
  if (ok) {
    printf("[Client] %s.\n", message);
  } else {
    printf("[Client] Cannot cancel Job %d: %s.\n", job_id, message);
  }
  free(message);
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

    char cores[32], ram[32], gpu[32], jobs[256];
    snprintf(cores, sizeof cores, "%u / %u", free_cores, total_cores);
    snprintf(ram, sizeof ram, "%u / %u", free_ram, total_ram);
    snprintf(gpu, sizeof gpu, "%u / %u", free_gpu, total_gpu);
    size_t used = (size_t)snprintf(jobs, sizeof jobs, "%u", n_jobs);
    for (int j = 0; j < n_jobs; j++) {
      uint32_t job_id = get_u32(d, &off);
      if (used < sizeof jobs) {
        used += (size_t)snprintf(jobs + used, sizeof jobs - used, "%s%u%s", j == 0 ? " (" : ", ", job_id, j == n_jobs - 1 ? ")" : "");
      }
    }
    printf("%-6u%-11s%-20s%-18s%-18s%s\n", id, worker_state_str(state), cores, ram, gpu, jobs);
  }
  printf("----------------------\n");
  free_message(&reply);
}

void cmd_crons(struct ClientState *st) {
  struct Message reply;
  if (!client_request(st, CRONS_REQUEST, NULL, 0, CRONS_RESPONSE, &reply)) {
    return;
  }
  size_t off = 0;
  const uint8_t *d = reply.data;
  uint32_t n = get_u32(d, &off);
  if (n == 0) {
    printf("[Client] No cron templates.\n");
    free_message(&reply);
    return;
  }
  printf("--- Cron Templates ---\n");
  printf("ID    Every    Runs   Status     User              Command\n");
  for (uint32_t i = 0; i < n; i++) {
    uint32_t id = get_u32(d, &off);
    uint32_t every = get_u32(d, &off);
    uint32_t runs = get_u32(d, &off);
    bool active = get_u8(d, &off);
    char *user = get_str(d, &off);
    char *command = get_str(d, &off);
    char interval[16];
    snprintf(interval, sizeof interval, "%us", every);
    printf("%-6u%-9s%-7u%-11s%-18s%s\n", id, interval, runs, active ? "ACTIVE" : "CANCELLED", user, command);
    free(user);
    free(command);
  }
  printf("----------------------\n");
  free_message(&reply);
}

void cmd_cancel_cron(struct ClientState *st, int template_id) {
  struct Message reply;
  if (!client_request_job(st, CANCEL_CRON, template_id, CANCEL_CRON_RESPONSE, &reply)) {
    return;
  }
  size_t off = 0;
  bool ok = get_u8(reply.data, &off);
  char *message = get_str(reply.data, &off);
  printf(ok ? "[Client] %s.\n" : "[Client] Cannot cancel cron: %s.\n", message);
  free(message);
  free_message(&reply);
}
