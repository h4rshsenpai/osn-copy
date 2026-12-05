#ifndef SCHED_STATE_H
#define SCHED_STATE_H

#include "common.h"
#include "messages.h"
#include <netinet/in.h>

constexpr int MAX_CLIENTS = 64;
// every job the scheduler has ever accepted stays in the table (so status
// works on finished jobs); the queue itself is bounded by QUEUE_CAPACITY
constexpr int MAX_JOBS = 8192;
constexpr int MAX_WORKERS = 64;
constexpr int MAX_CRONS = 64;
// Section 4A: at most this many jobs waiting to run (QUEUED or WAITING)
constexpr int QUEUE_CAPACITY = 1024;
// Section 4C: attempts a job gets before it is FAILED_PERMANENT
constexpr int MAX_JOB_ATTEMPTS = 3;
// worker ids start after this, so the first worker is 1001
constexpr int WORKER_ID_BASE = 1000;
constexpr int HASH_HEX_LEN = 64; // SHA-256

enum scheduler_algorithm { FIFO, PRIORITY };

// KILL_JOB reasons, matching kill_reason_t in Worker/common/job.h
constexpr uint32_t KILL_REASON_CANCEL = 3;
constexpr uint32_t KILL_REASON_PREEMPT = 4; // SIGKILL now
constexpr uint32_t KILL_REASON_MIGRATE = 5; // SIGTERM, SIGKILL 2 s later

// Section 13: one program's bytes, shared by every job (and cron template)
// that runs the same content
struct blob {
  char hash[HASH_HEX_LEN + 1];
  uint8_t *data;
  uint32_t len;
  int refs;
  struct blob *next;
};

// Migration: the latest checkpoint a job wrote, kept across workers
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

// everything about a job that isn't in struct Job
struct job_meta {
  char *args;              // space-separated arguments, "" if none
  struct blob *binary;     // NULL: a PATH command, nothing to transfer
  int group_id;            // 0: no -group (Section 8)
  bool preemptible;        // -preemptible (Section 10)
  int *deps;               // job ids this job waits on (Section 8)
  int n_deps;
  int cron_id;             // template that injected it, 0 if none
  int cron_run;

  // Section 5D: live numbers from heartbeats, final numbers from the worker
  bool has_telemetry;
  int ram_mb;
  int peak_ram_mb;
  int page_faults;
  int cpu_ms;
  char *reason;            // why it failed / was cancelled, NULL if none
  char *cancel_requester;  // who asked to cancel it while it was RUNNING

  // Section 10
  bool preempt_kill_sent;  // victim: KILL_JOB sent, waiting for the worker
  int held_for;            // victim: id of the priority 1 job it made room for
};

// Section 12: a template that drops a copy of itself into the queue
struct cron_template {
  int id;
  bool active;
  int every_sec;
  int runs;
  uint64_t next_due_ms;
  char *owner;
  char *path;
  char *args;
  struct blob *binary;
  int priority, cores, ram, max_time, gpu, group_id;
  bool preemptible;
};

struct worker_slot {
  int socket;
  struct WorkerInfo info;
  uint64_t last_heartbeat_ms;
  uint32_t cpu_load_percent;
  // drained and disconnected (Section 9): gone, but not a failure
  bool left;
  // Section 13: hashes of the programs this worker has in its cache
  char (*cached)[HASH_HEX_LEN + 1];
  int n_cached;
  int cap_cached;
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
  struct job_meta job_meta[MAX_JOBS];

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

  struct cron_template crons[MAX_CRONS];
  int cron_count;

  struct blob *blobs; // Section 13: every program held in memory
};

// position of a job in st->jobs, the index of every per-job array above
static inline int job_index(const struct sched_state *st, const struct Job *job) {
  return (int)(job - st->jobs);
}

static inline struct job_meta *job_meta_of(struct sched_state *st, const struct Job *job) {
  return &st->job_meta[job_index(st, job)];
}

#endif
