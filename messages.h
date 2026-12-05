#include <netinet/in.h>

enum MessageType {
  DISCOVERY_REQUEST,
  DISCOVERY_RESPONSE,
  // client <-> scheduler
  LOGIN_REQUEST,
  LOGIN_RESPONSE,
  NODES_REQUEST,
  NODES_RESPONSE,
  SUBMIT_JOB,
  SUBMIT_JOB_RESPONSE,
  STATUS_REQUEST,
  STATUS_RESPONSE,
  LOGS_REQUEST,
  LOGS_RESPONSE,
  LOG_SUBSCRIBE_REQUEST,
  LOG_SUBSCRIBE_RESPONSE,
  CANCEL_JOB,
  CANCEL_JOB_RESPONSE,
  JOB_EVENT, // scheduler -> client, payload is u32 worker_id, u32 attempt, then struct JobEvent
  CLIENT_HEARTBEAT,
  // worker <-> scheduler
  WORKER_REGISTER,
  WORKER_REGISTER_RESPONSE,
  WORKER_START_JOB,
  WORKER_JOB_EVENT,
  KILL_JOB,
  KILL_JOB_RESPONSE,
  WORKER_HEARTBEAT,
  WORKER_HEARTBEAT_RESPONSE,
  MARK_DRAINING,
  // worker extensions (see Worker/worker_proto.h for payloads)
  WORKER_JOB_OUTPUT,
  WORKER_CHECKPOINT,
  SCHED_JOB_CHECKPOINT,
  WORKER_CACHE_INVENTORY,
  WORKER_CACHE_MISSING,
  // scheduler -> client: u32 worker_id, u32 status (enum WorkerStatus)
  WORKER_STATUS_EVENT,
  // client -> scheduler: u32 job_id (Section 14)
  MIGRATE_JOB,
  // scheduler -> client: u8 ok, u32 worker_id, u32 checkpoint number (0 = none),
  // str error ("" when ok)
  MIGRATE_JOB_RESPONSE,
  // logs -f. scheduler -> client: u32 job_id, bytes data
  LOG_OUTPUT,
  // scheduler -> client: u32 job_id, u32 final state; the follow is over
  LOG_END,
  // client -> scheduler: u32 job_id, no reply (Ctrl+C during logs -f)
  LOG_UNSUBSCRIBE,
  // Section 12. client -> scheduler (no payload)
  CRONS_REQUEST,
  // scheduler -> client: u32 n, then per template: u32 id, every_sec, runs,
  // u8 active, str user, str command
  CRONS_RESPONSE,
  // client -> scheduler: u32 template_id
  CANCEL_CRON,
  // scheduler -> client: u8 ok, str message
  CANCEL_CRON_RESPONSE,
  // scheduler -> client: str text, printed as "[Event] <text>"
  TEXT_EVENT,
};

// SUBMIT_JOB_RESPONSE status
enum SubmitStatus {
  SUBMIT_OK,
  SUBMIT_QUEUE_FULL,
  SUBMIT_BAD_REQUEST, // unreadable program, bad flags
  SUBMIT_BAD_DEPENDENCY,
};

struct Message {
  enum MessageType type;
  uint32_t data_len;
  void *data;
};

struct DiscoveryRequest {
  uint8_t id;
};

struct DiscoveryResponse {
  uint8_t id;
  in_port_t scheduler_port;
};


/* ---------------- CLIENT <-> SCHEDULER ---------------- */

struct LoginRequest {
  const char *username;
};

struct LoginResponse {
  bool status;
};

// client -> scheduler (no payload)
struct NodesRequest {
};

// scheduler -> client
struct NodesResponse {
  uint32_t n_workers;
  struct WorkerInfo *workers;
};

// client -> scheduler
struct SubmitJob {
  const char *file_path;
  int priority;
  int cores;
  int ram;
  int max_time;
  int gpu;
  uint32_t argc;
  const char **argv;
};

// scheduler -> client
struct SubmitJobResponse {
  int job_id;
};

// client -> scheduler
struct StatusRequest {
  int job_id;
};

// scheduler -> client
struct StatusResponse {
  enum JobState job_state;
  int worker_id;
  struct JobEvent telemetry;
};

// client -> scheduler
struct LogsRequest {
  int job_id;
};

// scheduler -> client
struct LogsResponse {
  bool status;
  const char *logs;
};

// client -> scheduler
struct LogSubscribeRequest {
  int job_id;
};

// scheduler -> client
struct LogSubscribeResponse {
  bool status;
};

// client -> scheduler
struct CancelJob {
  int job_id;
};

// scheduler -> client
struct CancelJobResponse {
  bool status;
};

// client <-> scheduler (no payload)
struct ClientHeartbeat {
  
};


/* ---------------- WORKER <-> SCHEDULER ---------------- */

// worker -> scheduler
struct WorkerRegister {
  int cores;
  int ram;
  int gpu;
};

// scheduler -> worker
struct WorkerRegisterResponse {
  int worker_id;
};

// scheduler -> worker
struct WorkerStartJob {
  struct Job job;
};


// worker -> scheduler, sent on job state changes (started, exited, killed, ...)
struct WorkerJobEvent {
  struct JobEvent event;
};

// scheduler -> worker
struct KillJob {
  int job_id;
};

// worker -> scheduler: false if the job doesn't exist / isn't running / kill failed
struct KillJobResponse {
  int job_id;
  bool status;
};

// worker -> scheduler, one JobEvent per job running on this worker
struct WorkerHeartbeat {
  int worker_id;
  uint32_t n_events;
  struct JobEvent *events;
};

// scheduler -> worker (no payload)
struct WorkerHeartbeatResponse {
};

// worker -> scheduler (no payload; worker identified by its connection)
struct MarkDraining {
};
