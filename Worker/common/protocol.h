#ifndef COMMON_PROTOCOL_H
#define COMMON_PROTOCOL_H

/*
 * Wire protocol shared by the scheduler, worker and client.
 *
 * Framing: every message, TCP or UDP, is
 *
 *     msg_header_t  |  fixed payload struct  |  optional trailing data
 *
 * header.length = size of everything after the header. The fixed struct for
 * each type is listed next to msg_type_t; "+ trailing" means extra bytes
 * follow it (output text, a binary, a checkpoint, an array of entries).
 *
 * Encoding: packed structs, fixed-width integers, little-endian (every
 * machine we target, x86_64 and arm64 on Linux/macOS, is little-endian;
 * the #error below catches anything else). Strings are fixed-size char
 * arrays and always NUL-terminated (use proto_strcpy).
 *
 * Connection roles: the first message on a TCP connection decides who the
 * peer is: MSG_WORKER_REGISTER (a worker) or MSG_CLIENT_LOGIN (a client).
 *
 * Threads: proto_send() is not atomic across threads. Hold one mutex per
 * socket while sending.
 */

#include <stddef.h>
#include <stdint.h>

#include "job.h"

#if defined(__BYTE_ORDER__) && __BYTE_ORDER__ != __ORDER_LITTLE_ENDIAN__
#error "The wire format assumes a little-endian host"
#endif

#define PROTO_MAGIC 0x434E534Fu /* "OSNC" in memory */
#define PROTO_VERSION 1
#define PROTO_MAX_PAYLOAD (64u * 1024 * 1024) /* binaries can be ~30 MB */

#define DEFAULT_DISCOVERY_PORT 9999
#define DISCOVERY_TIMEOUT_MS 2000
#define DISCOVERY_RETRIES 3

#define HEARTBEAT_INTERVAL_MS 2000
#define WORKER_SUSPECT_MISSES 1
#define WORKER_DEAD_MISSES 3

#define PROTO_USERNAME_MAX 32  /* 1..31 chars + NUL (Section 3) */
#define PROTO_PROGRAM_MAX JOB_PROGRAM_MAX
#define PROTO_ARGS_MAX JOB_ARGS_MAX
#define PROTO_HASH_MAX 65      /* SHA-256 hex (or SHA-1 hex) + NUL */
#define PROTO_TEXT_MAX JOB_REASON_MAX
#define PROTO_MAX_DEPS 32
#define PROTO_MAX_CHECKPOINT (64 * 1024) /* "a few KB" (Section 14) */

#define PACKED __attribute__((packed))

/* ------------------------------------------------------------------ */
/* Message types                                                       */
/* ------------------------------------------------------------------ */

typedef enum {
    /* Discovery, UDP broadcast (2C) */
    MSG_DISCOVERY_REQUEST = 1,        /* msg_discovery_request_t */
    MSG_DISCOVERY_RESPONSE,           /* msg_discovery_response_t */

    /* Worker -> scheduler */
    MSG_WORKER_REGISTER = 10,         /* msg_worker_register_t + char hash[n_cached][PROTO_HASH_MAX] */
    MSG_WORKER_HEARTBEAT,             /* msg_worker_heartbeat_t + wire_job_telemetry_t[n_jobs] */
    MSG_WORKER_JOB_EVENT,             /* msg_worker_job_event_t + data_len bytes */
    MSG_WORKER_MARK_DRAINING,         /* (empty) */
    MSG_WORKER_CACHE_INVENTORY,       /* msg_worker_cache_inventory_t + char hash[n][PROTO_HASH_MAX] */

    /* Scheduler -> worker */
    MSG_WORKER_REGISTER_RESPONSE = 30, /* msg_worker_register_response_t */
    MSG_WORKER_HEARTBEAT_RESPONSE,     /* msg_worker_heartbeat_response_t */
    MSG_WORKER_START_JOB,              /* msg_worker_start_job_t + checkpoint bytes + binary bytes */
    MSG_KILL_JOB,                      /* msg_kill_job_t */

    /* Client -> scheduler */
    MSG_CLIENT_LOGIN = 50,            /* msg_client_login_t */
    MSG_CLIENT_HEARTBEAT,             /* (empty), both directions */
    MSG_SUBMIT_JOB,                   /* msg_submit_job_t */
    MSG_NODES_REQUEST,                /* (empty) */
    MSG_STATUS_REQUEST,               /* msg_job_ref_t */
    MSG_LOGS_REQUEST,                 /* msg_logs_request_t */
    MSG_LOGS_UNFOLLOW,                /* msg_job_ref_t */
    MSG_CANCEL_JOB,                   /* msg_job_ref_t */
    MSG_MIGRATE_JOB,                  /* msg_job_ref_t */
    MSG_CRONS_REQUEST,                /* (empty) */
    MSG_CANCEL_CRON,                  /* msg_job_ref_t (id = template id) */

    /* Scheduler -> client */
    MSG_CLIENT_LOGIN_RESPONSE = 80,   /* msg_client_login_response_t */
    MSG_SUBMIT_JOB_RESPONSE,          /* msg_submit_job_response_t */
    MSG_NODES_RESPONSE,               /* msg_nodes_response_t + wire_node_info_t[n] */
    MSG_STATUS_RESPONSE,              /* msg_status_response_t */
    MSG_LOGS_DATA,                    /* msg_logs_data_t + len bytes */
    MSG_LOGS_END,                     /* msg_logs_end_t */
    MSG_COMMAND_RESPONSE,             /* msg_command_response_t (cancel, migrate, cancel-cron) */
    MSG_CRONS_RESPONSE,               /* msg_crons_response_t + wire_cron_info_t[n] */
    MSG_EVENT                         /* msg_event_t */
} msg_type_t;

/* ------------------------------------------------------------------ */
/* Shared enums                                                        */
/* ------------------------------------------------------------------ */

typedef enum {
    WORKER_ALIVE,
    WORKER_SUSPECTED,
    WORKER_DEAD,
    WORKER_DRAINING
} worker_state_t;

/* Result code carried by every response. */
typedef enum {
    ST_OK = 0,
    ST_QUEUE_FULL,      /* submit: bounded queue (1024) is full (4A) */
    ST_NOT_FOUND,       /* unknown job / template / worker */
    ST_BAD_REQUEST,     /* malformed fields, bad username, missing flags */
    ST_BAD_DEPENDENCY,  /* depends on a job/group that doesn't exist (8) */
    ST_INVALID_STATE,   /* e.g. migrate a job that isn't RUNNING, cancel a finished job */
    ST_ERROR            /* anything else */
} proto_status_t;

/* How the scheduler delivers the program in MSG_WORKER_START_JOB (13). */
typedef enum {
    BINARY_PATH,    /* bare PATH command (e.g. "ls"): nothing transferred */
    BINARY_FULL,    /* whole file follows as trailing data */
    BINARY_CACHED   /* "you already have this one": only the hash */
} binary_mode_t;

/* What a MSG_WORKER_JOB_EVENT reports. */
typedef enum {
    JOB_EVT_STARTED,     /* fork+exec succeeded; pid set */
    JOB_EVT_OUTPUT,      /* trailing data = new bytes of output.log (5B) */
    JOB_EVT_FINISHED,    /* result fields set; sent after the last OUTPUT */
    JOB_EVT_CHECKPOINT,  /* trailing data = new $OSN_CHECKPOINT_DIR/state (14) */
    JOB_EVT_CACHE_MISS,  /* BINARY_CACHED but the file is gone: resend in full (13) */
    JOB_EVT_REJECTED     /* worker could not accept the job (table full, draining...) */
} job_event_kind_t;

/* What a MSG_EVENT to a client is about (3, Events). */
typedef enum {
    EVT_JOB_STATE,       /* job changed state (RUNNING, COMPLETED, FAILED, ...) */
    EVT_WORKER_STATE,    /* worker running your job went SUSPECTED / DEAD */
    EVT_CRON_INJECTED    /* "Cron 1 injected Job 7 (run #3)" */
} event_kind_t;

/* ------------------------------------------------------------------ */
/* Header                                                              */
/* ------------------------------------------------------------------ */

typedef struct PACKED {
    uint32_t magic;    /* PROTO_MAGIC */
    uint16_t version;  /* PROTO_VERSION */
    uint16_t type;     /* msg_type_t */
    uint32_t length;   /* bytes after the header */
} msg_header_t;

#undef PACKED

/* ------------------------------------------------------------------ */
/* Discovery (UDP)                                                     */
/* ------------------------------------------------------------------ */

typedef struct PACKED {
    uint8_t is_worker; /* 1 worker, 0 client (only for logging) */
} msg_discovery_request_t;

/* The scheduler's IP is the UDP source address of this reply. */
typedef struct PACKED {
    uint16_t tcp_port;
} msg_discovery_response_t;

/* ------------------------------------------------------------------ */
/* Worker <-> scheduler                                                */
/* ------------------------------------------------------------------ */

/* WorkerRegister(cores, ram, gpu). Values are already clamped (2B).
 * Trailing: the hashes the worker's cache/ folder still holds (13). */
typedef struct PACKED {
    int32_t cores;
    int32_t ram_mb;
    int32_t gpus;
    uint32_t n_cached;
} msg_worker_register_t;

/* WorkerRegisterResponse(worker_id) */
typedef struct PACKED {
    int32_t worker_id;
    uint32_t heartbeat_interval_ms;
} msg_worker_register_response_t;

/* Per-job live numbers inside a heartbeat (5D). */
typedef struct PACKED {
    int32_t job_id;
    int32_t pid;
    uint64_t rss_kb;
    uint64_t peak_rss_kb;
    uint64_t page_faults;
    uint64_t cpu_ms;
    int32_t ram_limit_mb;
} wire_job_telemetry_t;

/* WorkerHeartbeat(worker_id, EventData). Trailing: wire_job_telemetry_t[n_jobs]. */
typedef struct PACKED {
    int32_t worker_id;
    uint32_t cpu_load_pct; /* getloadavg / cores * 100, capped at 100 (4D) */
    uint32_t n_jobs;       /* running jobs = number of telemetry entries */
} msg_worker_heartbeat_t;

/* WorkerHeartbeatResponse(): the state the scheduler has for this worker. */
typedef struct PACKED {
    uint8_t worker_state; /* worker_state_t */
} msg_worker_heartbeat_response_t;

/* WorkerStartJob(job).
 * Trailing data, in this order (Section "Order of Scheduling Decisions"):
 *   checkpoint_size bytes of saved checkpoint (14), then
 *   binary_size bytes of the program if binary_mode == BINARY_FULL (13). */
typedef struct PACKED {
    int32_t job_id;
    int32_t attempt;                  /* 1-based, for logs */
    int32_t cores;
    int32_t gpus;
    int32_t ram_mb;
    int32_t time_sec;
    int32_t prio;
    char program[PROTO_PROGRAM_MAX];  /* PATH command, or the original file name */
    char args[PROTO_ARGS_MAX];
    uint8_t binary_mode;              /* binary_mode_t */
    char binary_hash[PROTO_HASH_MAX]; /* empty for BINARY_PATH */
    uint32_t binary_size;             /* trailing bytes, BINARY_FULL only */
    uint32_t checkpoint_seq;          /* 0 = no checkpoint */
    uint32_t checkpoint_size;
} msg_worker_start_job_t;

/* WorkerJobEvent(...). Fields used depend on `kind`. Trailing: data_len bytes. */
typedef struct PACKED {
    int32_t job_id;
    uint8_t kind;                  /* job_event_kind_t */
    int32_t pid;                   /* STARTED */

    /* FINISHED (mirrors job_result_t) */
    uint8_t final_state;           /* job_state_t */
    uint8_t exited;
    int32_t exit_code;
    int32_t term_signal;
    uint8_t kill_reason;           /* kill_reason_t */
    uint64_t peak_rss_kb;
    uint64_t page_faults;
    uint64_t cpu_ms;
    uint64_t wall_ms;
    char diagnosis[PROTO_TEXT_MAX];

    uint32_t checkpoint_seq;       /* CHECKPOINT */
    char binary_hash[PROTO_HASH_MAX]; /* CACHE_MISS */
    uint32_t data_len;             /* OUTPUT / CHECKPOINT trailing bytes */
} msg_worker_job_event_t;

/* KillJob(job). No response: the worker answers with JOB_EVT_FINISHED
 * once the job is reaped (its diagnosis carries the reason). */
typedef struct PACKED {
    int32_t job_id;
    uint8_t reason;     /* kill_reason_t: CANCEL, PREEMPT, MIGRATE, ... */
    uint32_t grace_ms;  /* 0: SIGKILL now. >0: SIGTERM, SIGKILL after grace (migrate: 2000) */
} msg_kill_job_t;

/* After a cache eviction: everything the worker still has (13). */
typedef struct PACKED {
    uint32_t n_hashes;
} msg_worker_cache_inventory_t;


/* ------------------------------------------------------------------ */
/* Client <-> scheduler                                                */
/* ------------------------------------------------------------------ */

typedef struct PACKED {
    char username[PROTO_USERNAME_MAX];
} msg_client_login_t;

typedef struct PACKED {
    uint8_t status;     /* proto_status_t */
    char message[PROTO_TEXT_MAX];
} msg_client_login_response_t;

/* One -depends-on entry: "4" or "g3". Groups are resolved at submit time (8). */
typedef struct PACKED {
    int32_t id;
    uint8_t is_group;
} wire_dependency_t;

typedef struct PACKED {
    char program[PROTO_PROGRAM_MAX]; /* path the scheduler reads, or a PATH command */
    char args[PROTO_ARGS_MAX];
    int32_t cores;
    int32_t ram_mb;
    int32_t time_sec;
    int32_t prio;                    /* 1..3 */
    int32_t gpus;                    /* default 0 */
    int32_t group_id;                /* 0 = no -group */
    uint8_t preemptible;             /* -preemptible (10) */
    int32_t every_sec;               /* 0 = not a cron template (12) */
    uint32_t n_deps;
    wire_dependency_t deps[PROTO_MAX_DEPS];
} msg_submit_job_t;

typedef struct PACKED {
    uint8_t status;          /* ST_OK, ST_QUEUE_FULL, ST_BAD_DEPENDENCY, ST_BAD_REQUEST */
    int32_t job_id;          /* 0 for a cron template */
    int32_t template_id;     /* -every only */
    uint8_t initial_state;   /* QUEUED or WAITING */
    char message[PROTO_TEXT_MAX];
} msg_submit_job_response_t;

/* status, logs-unfollow, cancel, migrate, cancel-cron */
typedef struct PACKED {
    int32_t id;
} msg_job_ref_t;

typedef struct PACKED {
    int32_t worker_id;
    uint8_t state;           /* worker_state_t */
    int32_t cores_free, cores_total;
    int32_t ram_free_mb, ram_total_mb;
    int32_t gpus_free, gpus_total;
    int32_t running_jobs;
    uint32_t cpu_load_pct;
} wire_node_info_t;

typedef struct PACKED {
    uint32_t n_nodes;
} msg_nodes_response_t;

typedef struct PACKED {
    uint8_t status;              /* ST_OK or ST_NOT_FOUND */
    int32_t job_id;
    uint8_t state;               /* job_state_t */
    char user[PROTO_USERNAME_MAX];
    char program[PROTO_PROGRAM_MAX];
    int32_t worker_id;           /* -1 = not assigned */
    int32_t attempt;
    int32_t cores, ram_mb, gpus, time_sec;
    int32_t prio, effective_prio; /* effective = after aging (4B) */
    uint8_t has_telemetry;       /* live numbers (RUNNING) or final (finished) */
    uint64_t rss_kb;             /* current RAM while running */
    uint64_t peak_rss_kb;        /* shown for finished jobs (5D) */
    uint64_t page_faults;
    uint64_t cpu_ms;
    uint32_t checkpoint_seq;     /* 0 = none (14) */
    uint32_t checkpoint_size;
    uint32_t checkpoint_age_ms;
    char diagnosis[PROTO_TEXT_MAX]; /* why it failed, if it did */
} msg_status_response_t;

typedef struct PACKED {
    int32_t job_id;
    uint8_t follow;  /* logs <id> -f */
} msg_logs_request_t;

/* Trailing: len bytes of job output. */
typedef struct PACKED {
    int32_t job_id;
    uint32_t len;
} msg_logs_data_t;

/* Ends a plain `logs`, or a follow when the job finishes ("-- Job 5 finished --"). */
typedef struct PACKED {
    int32_t job_id;
    uint8_t status;       /* ST_OK or ST_NOT_FOUND */
    uint8_t job_finished;
    uint8_t final_state;  /* job_state_t, if finished */
} msg_logs_end_t;

/* Reply to cancel, migrate and cancel-cron. */
typedef struct PACKED {
    uint8_t status;          /* proto_status_t */
    int32_t id;              /* job or template id */
    int32_t worker_id;       /* migrate: worker it is leaving */
    uint32_t checkpoint_seq; /* migrate: checkpoint it will resume from */
    char message[PROTO_TEXT_MAX];
} msg_command_response_t;

typedef struct PACKED {
    int32_t template_id;
    int32_t every_sec;
    uint32_t runs;
    uint8_t active;          /* 0 after cancel-cron */
    char user[PROTO_USERNAME_MAX];
    char program[PROTO_PROGRAM_MAX];
} wire_cron_info_t;

typedef struct PACKED {
    uint32_t n_crons;
} msg_crons_response_t;

/* Pushed to the job's owner at any time; the client prints "[Event] <text>". */
typedef struct PACKED {
    uint8_t kind;        /* event_kind_t */
    int32_t job_id;      /* 0 if not about a job */
    int32_t worker_id;   /* 0 if not about a worker */
    uint8_t job_state;   /* job_state_t, EVT_JOB_STATE */
    char text[PROTO_TEXT_MAX];
} msg_event_t;

/* ------------------------------------------------------------------ */
/* Helpers (protocol.c)                                                */
/* ------------------------------------------------------------------ */

const char *msg_type_name(uint16_t type);
const char *worker_state_name(worker_state_t state);
const char *proto_status_name(proto_status_t status);

#endif /* COMMON_PROTOCOL_H */
