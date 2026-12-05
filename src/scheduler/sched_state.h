#ifndef SCHED_STATE_H
#define SCHED_STATE_H

#include "common.h"
#include "messages.h"
#include <netinet/in.h>

constexpr int MAX_CLIENTS = 64;
constexpr int MAX_JOBS = 64;
constexpr int MAX_WORKERS = 64;

enum scheduler_algorithm { FIFO, PRIORITY };

// KILL_JOB reasons, matching kill_reason_t in Worker/common/job.h
constexpr uint32_t KILL_REASON_CANCEL = 3;
constexpr uint32_t KILL_REASON_MIGRATE = 5; // SIGTERM, SIGKILL 2 s later

// Mirgration: the latest checkpoint a job wrote, kept across workers
struct job_checkpoint {
  uint8_t *data; // NULL if the job hasn't written one
  uint32_t len;
  int number;    // counts every checkpoint of the job, across all its runs
  uint64_t received_ms;
};

// logs: the scheduler keeps the last 64 KB of each job's output
constexpr uint32_t JOB_OUTPUT_KEEP = 64 * 1024;
struct job_output {
  uint8_t *data; // JOB_OUTPUT_KEEP bytes, malloc'd on the first output
  uint32_t len;
};

struct worker_slot {
  int socket;
  struct WorkerInfo info;
  uint64_t last_heartbeat_ms;
  uint32_t cpu_load_percent;
  // drained and disconnected (Section 9): gone, but not a failure
  bool left;
};

struct sched_state {
  int discovery_socket;
  in_port_t discovery_port;
  in_port_t port;
  int sched_socket;
  enum scheduler_algorithm alg;

  int client_sockets[MAX_CLIENTS];
  char *client_usernames[MAX_CLIENTS];

  int client_following[MAX_CLIENTS];
  int client_count;
  struct Job jobs[MAX_JOBS];
  int job_worker_ids[MAX_JOBS]; 

  // client socket waiting on a CANCEL_JOB_RESPONSE for a running job whose 
  // KILL_JOB is in flight to its worker, -1 if none
  int job_cancel_clients[MAX_JOBS];
  // Section 11: id of the job each job was last logged as skipped in favour
  // of (quota), 0 if none, so a skip is logged once and not on every pass
  int job_quota_logged_rival[MAX_JOBS];
  
  struct job_checkpoint job_checkpoints[MAX_JOBS];
  bool job_migrating[MAX_JOBS];    // migrate kill sent, waiting for the worker
  int job_migrated_from[MAX_JOBS]; // worker to avoid on the next start, 0 if none
  struct job_output job_outputs[MAX_JOBS];
  int job_count;
  int next_job_id;

  // workers are never removed, only marked WORKER_DEAD
  struct worker_slot workers[MAX_WORKERS];
  int worker_count;
};

// position of a job in st->jobs, the index of every per-job array above
static inline int job_index(const struct sched_state *st, const struct Job *job) {
  return (int)(job - st->jobs);
}

#endif
