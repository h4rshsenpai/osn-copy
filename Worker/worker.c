/*
 * worker: registers with the scheduler, runs the jobs it is given and reports
 * back. Job execution itself lives in job_runner.c; this file is the
 * networking and control around it.
 *
 *   ./worker [<scheduler_ip> <scheduler_port>] -cores <num> -ram <MB>
 *            [-gpu <num>] [-discovery-port <port>]
 *
 * Message payloads are documented in worker_proto.h.
 */
#define _GNU_SOURCE
#include "common.h"
#include "worker_proto.h"

#include <arpa/inet.h>
#include <errno.h>
#include <ifaddrs.h>
#include <net/if.h>
#include <netinet/in.h>
#include <poll.h>
#include <pthread.h>
#include <signal.h>
#include <stdbool.h>
#include <stdlib.h>
#include <string.h>
#include <sys/socket.h>
#include <time.h>
#include <unistd.h>
#ifdef __APPLE__
#include <sys/sysctl.h>
#endif

#include "cache.h"
#include "job_runner.h"
#include "log.h"

#define DEFAULT_DISCOVERY_PORT 9999
#define DISCOVERY_ID 42
#define DISCOVERY_ATTEMPTS 3
#define DISCOVERY_TIMEOUT_MS 2000
#define RECONNECT_DELAY_MS 2000
#define HEARTBEAT_INTERVAL_MS 2000
#define LOOP_TICK_MS 200
#define JOB_EVENT_BUF 1024
#define MAX_PENDING_CHECKPOINTS 64
#define STDIN_LINE_MAX 256

struct WorkerState {
  int worker_id;
  int sock; // -1 while not connected; guarded by send_lock

  // where to find the scheduler
  in_port_t discovery_port;   // host order
  bool have_fallback;
  struct in_addr fallback_addr;
  in_port_t fallback_port;    // host order
  struct in_addr sched_addr;  // the one we are using
  in_port_t sched_port;       // host order

  // resources advertised in WorkerRegister (after clamping)
  int cores;
  int ram; // MB
  int gpu;
  int machine_cores; // for the CPU load percentage

  bool draining;
  bool stdin_open;
};

enum SessionEnd { SESSION_LOST, SESSION_EXIT };

static volatile sig_atomic_t g_sigint = 0;

// job_runner callbacks run on its monitor thread, so sends to the scheduler
// can happen from two threads at once
static pthread_mutex_t send_lock = PTHREAD_MUTEX_INITIALIZER;

/* ---------------- small helpers ---------------- */

static uint64_t now_ms(void) {
  struct timespec ts;
  clock_gettime(CLOCK_MONOTONIC, &ts);
  return (uint64_t)ts.tv_sec * 1000 + (uint64_t)ts.tv_nsec / 1000000;
}

static void sleep_ms(int ms) {
  struct timespec ts = {.tv_sec = ms / 1000, .tv_nsec = (long)(ms % 1000) * 1000000L};
  while (nanosleep(&ts, &ts) < 0 && errno == EINTR && !g_sigint)
    ;
}

static void on_sigint(int sig) {
  (void)sig;
  g_sigint = 1;
}

// job_runner's job_state_t -> the shared enum JobState
static enum JobState to_job_state(job_state_t s) {
  switch (s) {
  case JOB_WAITING:          return WAITING;
  case JOB_QUEUED:           return QUEUED;
  case JOB_RUNNING:          return RUNNING;
  case JOB_COMPLETED:        return COMPLETED;
  case JOB_FAILED:           return FAILED;
  case JOB_CANCELLED:        return CANCELLED;
  case JOB_LOST:             return LOST;
  case JOB_FAILED_PERMANENT: return FAILED_PERMANENT;
  }
  return FAILED;
}

// bounds-checked reader over a received payload
struct Reader {
  const uint8_t *p;
  size_t len;
  size_t off;
  bool ok;
};

static struct Reader reader(const struct Message *m) {
  return (struct Reader){.p = m->data, .len = m->data_len, .off = 0, .ok = true};
}

static uint32_t rd_u32(struct Reader *r) {
  if (!r->ok || r->len - r->off < 4) {
    r->ok = false;
    return 0;
  }
  return get_u32(r->p, &r->off);
}

// u32 length + bytes; returns a pointer into the payload
static const uint8_t *rd_blob(struct Reader *r, uint32_t *n) {
  uint32_t l = rd_u32(r);
  if (!r->ok || r->len - r->off < l) {
    r->ok = false;
    *n = 0;
    return NULL;
  }
  const uint8_t *q = r->p + r->off;
  r->off += l;
  *n = l;
  return q;
}

static void rd_str(struct Reader *r, char *out, size_t cap) {
  uint32_t n;
  const uint8_t *q = rd_blob(r, &n);
  if (q == NULL || n >= cap) {
    r->ok = r->ok && q != NULL && n < cap;
    out[0] = '\0';
    return;
  }
  memcpy(out, q, n);
  out[n] = '\0';
}

static bool rd_more(const struct Reader *r) { return r->ok && r->off < r->len; }

/* ---------------- sending ---------------- */

// type is a MessageType or a WorkerExtMessageType (worker_proto.h)
static bool send_to_scheduler(struct WorkerState *w, uint8_t type,
                              const uint8_t *payload, size_t len) {
  pthread_mutex_lock(&send_lock);
  bool ok = w->sock >= 0 && send_message(w->sock, type, payload, len);
  pthread_mutex_unlock(&send_lock);
  return ok;
}

// payload: job_id, state, ram, page_fault_count, cpu_time, failure_reason, logs
static void send_job_event(struct WorkerState *w, int job_id, enum JobState state,
                           int ram_mb, int page_faults, int cpu_ms,
                           const char *failure_reason) {
  uint8_t buf[JOB_EVENT_BUF];
  size_t off = 0;
  char reason[JOB_REASON_MAX];
  snprintf(reason, sizeof reason, "%s", failure_reason ? failure_reason : "");
  put_u32(buf, &off, job_id);
  put_u32(buf, &off, state);
  put_u32(buf, &off, ram_mb);
  put_u32(buf, &off, page_faults);
  put_u32(buf, &off, cpu_ms);
  put_str(buf, &off, reason);
  put_str(buf, &off, "");
  send_to_scheduler(w, WORKER_JOB_EVENT, buf, off);
}

// Section 13: tell the scheduler every program we still have cached
static void send_cache_inventory(struct WorkerState *w) {
  static cache_hash_t hashes[CACHE_MAX_ENTRIES];
  int n = cache_list(hashes, CACHE_MAX_ENTRIES);
  size_t cap = 4 + (size_t)n * (4 + SHA256_HEX_LEN);
  uint8_t *buf = malloc(cap);
  if (buf == NULL) {
    return;
  }
  size_t off = 0;
  put_u32(buf, &off, n);
  for (int i = 0; i < n; i++) {
    put_str(buf, &off, hashes[i]);
  }
  send_to_scheduler(w, WORKER_CACHE_INVENTORY, buf, off);
  free(buf);
  log_line(NULL, "Reported %d cached program(s) to the scheduler", n);
}

// 0-100, from the 1-minute load average (Section 4D)
static int cpu_load_percent(const struct WorkerState *w) {
  double load;
  if (getloadavg(&load, 1) != 1 || w->machine_cores <= 0) {
    return 0;
  }
  double pct = load / w->machine_cores * 100.0;
  if (pct > 100.0) {
    pct = 100.0;
  }
  return pct < 0 ? 0 : (int)(pct + 0.5);
}

// Sections 4C, 4D, 5D: load, job count and live telemetry every 2 s
static void send_heartbeat(struct WorkerState *w) {
  static job_telemetry_t tel[MAX_RUNNING_JOBS];
  int n = job_runner_snapshot(tel, MAX_RUNNING_JOBS);

  uint8_t buf[12 + MAX_RUNNING_JOBS * (5 * 4 + 2 * 4)];
  size_t off = 0;
  put_u32(buf, &off, w->worker_id);
  put_u32(buf, &off, cpu_load_percent(w));
  put_u32(buf, &off, n);
  for (int i = 0; i < n; i++) {
    put_u32(buf, &off, tel[i].job_id);
    put_u32(buf, &off, RUNNING);
    put_u32(buf, &off, (uint32_t)(tel[i].rss_kb / 1024));
    put_u32(buf, &off, (uint32_t)tel[i].page_faults);
    put_u32(buf, &off, (uint32_t)tel[i].cpu_ms);
    put_str(buf, &off, "");
    put_str(buf, &off, "");
  }
  send_to_scheduler(w, WORKER_HEARTBEAT, buf, off);
}

/* ---------------- job -> cached program (for LRU pinning) ---------------- */

static struct {
  int job_id;
  cache_hash_t hash;
} g_job_hash[MAX_RUNNING_JOBS];
static int g_job_hash_n = 0;
static pthread_mutex_t g_job_hash_lock = PTHREAD_MUTEX_INITIALIZER;

static void job_hash_add(int job_id, const char *hash) {
  pthread_mutex_lock(&g_job_hash_lock);
  if (g_job_hash_n < MAX_RUNNING_JOBS) {
    g_job_hash[g_job_hash_n].job_id = job_id;
    snprintf(g_job_hash[g_job_hash_n].hash, sizeof(cache_hash_t), "%s", hash);
    g_job_hash_n++;
  }
  pthread_mutex_unlock(&g_job_hash_lock);
}

// releases the job's hold on its cached program, if it had one
static void job_hash_release(int job_id) {
  pthread_mutex_lock(&g_job_hash_lock);
  for (int i = 0; i < g_job_hash_n; i++) {
    if (g_job_hash[i].job_id == job_id) {
      cache_release(g_job_hash[i].hash);
      g_job_hash[i] = g_job_hash[--g_job_hash_n];
      break;
    }
  }
  pthread_mutex_unlock(&g_job_hash_lock);
}

/* ---------------- checkpoints received before a job starts ---------------- */

static struct {
  int job_id;
  uint8_t *data;
  size_t len;
} g_pending_ckpt[MAX_PENDING_CHECKPOINTS];
static int g_pending_ckpt_n = 0; // main thread only

static void pending_ckpt_put(int job_id, const uint8_t *data, size_t len) {
  for (int i = 0; i < g_pending_ckpt_n; i++) {
    if (g_pending_ckpt[i].job_id == job_id) {
      free(g_pending_ckpt[i].data);
      g_pending_ckpt[i] = g_pending_ckpt[--g_pending_ckpt_n];
      break;
    }
  }
  if (g_pending_ckpt_n == MAX_PENDING_CHECKPOINTS) { // drop the oldest
    free(g_pending_ckpt[0].data);
    g_pending_ckpt[0] = g_pending_ckpt[--g_pending_ckpt_n];
  }
  uint8_t *copy = malloc(len > 0 ? len : 1);
  if (copy == NULL) {
    return;
  }
  memcpy(copy, data, len);
  g_pending_ckpt[g_pending_ckpt_n].job_id = job_id;
  g_pending_ckpt[g_pending_ckpt_n].data = copy;
  g_pending_ckpt[g_pending_ckpt_n].len = len;
  g_pending_ckpt_n++;
}

// removes and returns the checkpoint for job_id (caller frees), or NULL
static uint8_t *pending_ckpt_take(int job_id, size_t *len) {
  for (int i = 0; i < g_pending_ckpt_n; i++) {
    if (g_pending_ckpt[i].job_id == job_id) {
      uint8_t *data = g_pending_ckpt[i].data;
      *len = g_pending_ckpt[i].len;
      g_pending_ckpt[i] = g_pending_ckpt[--g_pending_ckpt_n];
      return data;
    }
  }
  *len = 0;
  return NULL;
}

static void pending_ckpt_clear(void) {
  for (int i = 0; i < g_pending_ckpt_n; i++) {
    free(g_pending_ckpt[i].data);
  }
  g_pending_ckpt_n = 0;
}

/* ---------------- job_runner callbacks (monitor thread) ---------------- */

// Section 5B / 6: new bytes of output.log, forwarded as they appear
static void on_job_output(int job_id, const char *data, size_t len, void *ctx) {
  struct WorkerState *w = ctx;
  uint8_t *buf = malloc(8 + len);
  if (buf == NULL) {
    return;
  }
  size_t off = 0;
  put_u32(buf, &off, job_id);
  put_bytes(buf, &off, (const uint8_t *)data, (uint32_t)len);
  send_to_scheduler(w, WORKER_JOB_OUTPUT, buf, off);
  free(buf);
}

// Section 14: a new checkpoint file appeared
static void on_job_checkpoint(int job_id, int seq, const void *data, size_t len,
                              void *ctx) {
  struct WorkerState *w = ctx;
  uint8_t *buf = malloc(12 + len);
  if (buf == NULL) {
    return;
  }
  size_t off = 0;
  put_u32(buf, &off, job_id);
  put_u32(buf, &off, seq);
  put_bytes(buf, &off, data, (uint32_t)len);
  send_to_scheduler(w, WORKER_CHECKPOINT, buf, off);
  free(buf);
}

// the job has been reaped and all its output sent
static void on_job_finished(const job_result_t *res, void *ctx) {
  struct WorkerState *w = ctx;
  enum JobState state = to_job_state(res->state);
  job_hash_release(res->job_id);
  send_job_event(w, res->job_id, state, (int)(res->peak_rss_kb / 1024),
                 (int)res->page_faults, (int)res->cpu_ms,
                 state == COMPLETED ? "" : res->diagnosis);
}

/* ---------------- setup ---------------- */

static void usage(void) {
  fprintf(stderr,
          "usage: ./worker [<scheduler_ip> <scheduler_port>] -cores <num> -ram <MB> "
          "[-gpu <num>] [-discovery-port <port>]\n");
  exit(1);
}

static bool parse_int(const char *s, int min, int max, int *out) {
  char *end;
  errno = 0;
  long v = strtol(s, &end, 10);
  if (errno != 0 || end == s || *end != '\0' || v < min || v > max) {
    return false;
  }
  *out = (int)v;
  return true;
}

static long long physical_ram_mb(void) {
#ifdef __APPLE__
  int64_t mem = 0;
  size_t len = sizeof mem;
  int mib[2] = {CTL_HW, HW_MEMSIZE};
  if (sysctl(mib, 2, &mem, &len, NULL, 0) == 0 && mem > 0) {
    return mem / (1024 * 1024);
  }
#endif
  long pages = sysconf(_SC_PHYS_PAGES);
  long page_size = sysconf(_SC_PAGESIZE);
  if (pages <= 0 || page_size <= 0) {
    return -1;
  }
  return (long long)pages * page_size / (1024 * 1024);
}

static void parse_cli_args(int argc, char **argv, struct WorkerState *w) {
  int i = 1;
  w->discovery_port = DEFAULT_DISCOVERY_PORT;

  // optional fallback address comes first
  if (argc > 2 && argv[1][0] != '-') {
    int port;
    if (inet_pton(AF_INET, argv[1], &w->fallback_addr) != 1) {
      fprintf(stderr, "bad scheduler address '%s'\n", argv[1]);
      usage();
    }
    if (!parse_int(argv[2], 1, 65535, &port)) {
      fprintf(stderr, "bad scheduler port '%s'\n", argv[2]);
      usage();
    }
    w->have_fallback = true;
    w->fallback_port = (in_port_t)port;
    i = 3;
  }

  bool have_cores = false, have_ram = false;
  for (; i < argc; i++) {
    const char *flag = argv[i];
    if (i + 1 >= argc) {
      fprintf(stderr, "missing value for %s\n", flag);
      usage();
    }
    const char *val = argv[++i];
    int v;
    if (strcmp(flag, "-cores") == 0 && parse_int(val, 1, 1 << 20, &v)) {
      w->cores = v;
      have_cores = true;
    } else if (strcmp(flag, "-ram") == 0 && parse_int(val, 1, 1 << 30, &v)) {
      w->ram = v;
      have_ram = true;
    } else if (strcmp(flag, "-gpu") == 0 && parse_int(val, 0, 1 << 20, &v)) {
      w->gpu = v;
    } else if (strcmp(flag, "-discovery-port") == 0 && parse_int(val, 1, 65535, &v)) {
      w->discovery_port = (in_port_t)v;
    } else {
      fprintf(stderr, "bad argument: %s %s\n", flag, val);
      usage();
    }
  }
  if (!have_cores || !have_ram) {
    fprintf(stderr, "-cores and -ram are required\n");
    usage();
  }
}

// don't advertise more than the machine has (gpu is just a counter)
static void clamp_capacity(struct WorkerState *w) {
  long cores = sysconf(_SC_NPROCESSORS_ONLN);
  w->machine_cores = cores > 0 ? (int)cores : 1;
  if (cores > 0 && w->cores > cores) {
    log_line(NULL, "WARNING: -cores %d is more than this machine has; clamping to %ld",
             w->cores, cores);
    w->cores = (int)cores;
  }

  long long ram = physical_ram_mb();
  if (ram > 0 && w->ram > ram) {
    log_line(NULL, "WARNING: -ram %dMB is more than this machine has; clamping to %lldMB",
             w->ram, ram);
    w->ram = (int)ram;
  }
}

/* ---------------- finding and joining the scheduler ---------------- */

// sends the request to 255.255.255.255 and to every interface's own
// broadcast address (macOS often refuses the former without a default
// route). True if at least one send went out.
static bool send_discovery_request(const struct WorkerState *w, int sock) {
  uint8_t req[2] = {DISCOVERY_REQUEST, DISCOVERY_ID};
  struct sockaddr_in dst = {};
  dst.sin_family = AF_INET;
  dst.sin_port = htons(w->discovery_port);
  dst.sin_addr.s_addr = htonl(INADDR_BROADCAST);

  bool sent = sendto(sock, req, sizeof req, 0, (struct sockaddr *)&dst, sizeof dst) != -1;
  int last_err = sent ? 0 : errno;

  struct ifaddrs *ifs;
  if (getifaddrs(&ifs) == 0) {
    for (struct ifaddrs *ifa = ifs; ifa != NULL; ifa = ifa->ifa_next) {
      if (ifa->ifa_addr == NULL || ifa->ifa_addr->sa_family != AF_INET ||
          !(ifa->ifa_flags & IFF_BROADCAST) || !(ifa->ifa_flags & IFF_UP) ||
          ifa->ifa_broadaddr == NULL) {
        continue;
      }
      dst.sin_addr = ((struct sockaddr_in *)ifa->ifa_broadaddr)->sin_addr;
      if (sendto(sock, req, sizeof req, 0, (struct sockaddr *)&dst, sizeof dst) != -1) {
        sent = true;
      } else {
        last_err = errno;
      }
    }
    freeifaddrs(ifs);
  }
  if (!sent) {
    log_line(NULL, "Discovery broadcast failed: %s", strerror(last_err));
  }
  return sent;
}

// one broadcast, then wait up to DISCOVERY_TIMEOUT_MS for a valid reply
static bool discovery_attempt(struct WorkerState *w, int sock) {
  if (!send_discovery_request(w, sock)) {
    return false;
  }

  uint64_t deadline = now_ms() + DISCOVERY_TIMEOUT_MS;
  for (;;) {
    uint64_t now = now_ms();
    if (now >= deadline || g_sigint) {
      return false;
    }
    struct pollfd pfd = {.fd = sock, .events = POLLIN};
    if (poll(&pfd, 1, (int)(deadline - now)) <= 0) {
      continue;
    }

    uint8_t buf[1024];
    struct sockaddr_in from = {};
    socklen_t from_len = sizeof from;
    ssize_t n = recvfrom(sock, buf, sizeof buf, 0, (struct sockaddr *)&from, &from_len);
    if (n < 2 + (ssize_t)sizeof(in_port_t) || buf[0] != DISCOVERY_RESPONSE ||
        buf[1] != DISCOVERY_ID) {
      continue; // not for us
    }
    in_port_t port;
    memcpy(&port, buf + 2, sizeof port); // network byte order
    w->sched_addr = from.sin_addr;
    w->sched_port = ntohs(port);
    return true;
  }
}

// Section 2C: 3 broadcasts of 2 s each, then the command-line fallback
static bool find_scheduler(struct WorkerState *w) {
  log_line(NULL, "Looking for scheduler via UDP discovery (port %d)...", w->discovery_port);

  int sock = socket(AF_INET, SOCK_DGRAM, 0);
  if (sock != -1) {
    int on = 1;
    setsockopt(sock, SOL_SOCKET, SO_BROADCAST, &on, sizeof on);
    for (int attempt = 1; attempt <= DISCOVERY_ATTEMPTS && !g_sigint; attempt++) {
      if (discovery_attempt(w, sock)) {
        close(sock);
        log_line(NULL, "Scheduler found at %s:%d.", inet_ntoa(w->sched_addr), w->sched_port);
        return true;
      }
      log_line(NULL, "No discovery reply (attempt %d/%d)", attempt, DISCOVERY_ATTEMPTS);
    }
    close(sock);
  } else {
    log_line(NULL, "Cannot open discovery socket: %s", strerror(errno));
  }

  if (g_sigint) {
    return false;
  }
  if (!w->have_fallback) {
    log_line("ERROR", "No discovery reply and no fallback address given");
    return false;
  }
  w->sched_addr = w->fallback_addr;
  w->sched_port = w->fallback_port;
  log_line(NULL, "No discovery reply, using fallback %s:%d.", inet_ntoa(w->sched_addr),
           w->sched_port);
  return true;
}

static int connect_to_scheduler(const struct WorkerState *w) {
  log_line(NULL, "Connecting to scheduler at %s:%d...", inet_ntoa(w->sched_addr),
           w->sched_port);
  int sock = socket(AF_INET, SOCK_STREAM, 0);
  if (sock == -1) {
    log_line("ERROR", "socket: %s", strerror(errno));
    return -1;
  }
  struct sockaddr_in addr = {};
  addr.sin_family = AF_INET;
  addr.sin_addr = w->sched_addr;
  addr.sin_port = htons(w->sched_port);
  if (connect(sock, (struct sockaddr *)&addr, sizeof addr) == -1) {
    log_line("ERROR", "Could not connect to scheduler: %s", strerror(errno));
    close(sock);
    return -1;
  }
  return sock;
}

// send WorkerRegister and wait for the scheduler to assign us an id
static bool register_with_scheduler(struct WorkerState *w) {
  uint8_t buf[12];
  size_t off = 0;
  put_u32(buf, &off, w->cores);
  put_u32(buf, &off, w->ram);
  put_u32(buf, &off, w->gpu);
  if (!send_to_scheduler(w, WORKER_REGISTER, buf, off)) {
    log_line("ERROR", "Could not send registration");
    return false;
  }

  struct Message reply;
  if (!recv_message(w->sock, &reply)) {
    log_line("ERROR", "Scheduler closed the connection during registration");
    return false;
  }
  struct Reader r = reader(&reply);
  int id = reply.type == WORKER_REGISTER_RESPONSE ? (int)rd_u32(&r) : 0;
  free_message(&reply);
  if (!r.ok || id <= 0) {
    log_line("ERROR", "Scheduler rejected the registration");
    return false;
  }

  w->worker_id = id;
  char tag[32];
  snprintf(tag, sizeof tag, "WORKER %d", id);
  log_set_component(tag);
  log_line(NULL, "Registered successfully. ID: %d. Capacity: %d Cores, %dMB RAM, %d GPU.", id,
           w->cores, w->ram, w->gpu);
  return true;
}

// discovery + connect + register; false if the worker should give up
static bool join_cluster(struct WorkerState *w) {
  if (!find_scheduler(w)) {
    return false;
  }
  int sock = connect_to_scheduler(w);
  if (sock < 0) {
    return false;
  }
  pthread_mutex_lock(&send_lock);
  w->sock = sock;
  pthread_mutex_unlock(&send_lock);

  if (!register_with_scheduler(w)) {
    pthread_mutex_lock(&send_lock);
    w->sock = -1;
    pthread_mutex_unlock(&send_lock);
    close(sock);
    return false;
  }
  return true;
}

/* ---------------- messages from the scheduler ---------------- */

// payload: see WORKER_START_JOB in worker_proto.h
static void handle_start_job(struct WorkerState *w, const struct Message *m) {
  struct Reader r = reader(m);
  job_spec_t spec;
  memset(&spec, 0, sizeof spec);
  char path[JOB_PROGRAM_MAX];
  uint32_t exe_len = 0;

  (void)rd_u32(&r); // state
  spec.job_id = (int)rd_u32(&r);
  spec.prio = (int)rd_u32(&r);
  spec.cores = (int)rd_u32(&r);
  spec.ram_mb = (int)rd_u32(&r);
  spec.time_sec = (int)rd_u32(&r);
  spec.gpus = (int)rd_u32(&r);
  rd_str(&r, path, sizeof path);
  const uint8_t *exe = rd_blob(&r, &exe_len);
  cache_hash_t hash = "";
  if (rd_more(&r)) {
    rd_str(&r, hash, sizeof hash);
  }
  if (rd_more(&r)) {
    rd_str(&r, spec.args, sizeof spec.args);
  }
  if (!r.ok) {
    log_line("ERROR", "Malformed start-job message from scheduler (job %d)", spec.job_id);
    if (spec.job_id > 0) {
      send_job_event(w, spec.job_id, FAILED, 0, 0, 0, "Worker got a malformed job message");
    }
    return;
  }

  if (w->draining) {
    // shouldn't happen: the scheduler knows we are draining
    log_line(NULL, "Job %d refused: worker is draining", spec.job_id);
    send_job_event(w, spec.job_id, FAILED, 0, 0, 0, "Worker is draining");
    return;
  }

  char cached_path[PATH_MAX];
  char cached_name[CACHE_NAME_MAX];
  if (exe_len > 0) {
    // Section 13: a full transfer; keep it for next time
    int evicted = cache_store(path, exe, exe_len, hash, cached_path, cached_name);
    if (evicted < 0) {
      send_job_event(w, spec.job_id, FAILED, 0, 0, 0, "Worker could not store the program");
      return;
    }
    log_line(NULL, "Job %d: received %s (%u bytes, sha256 %.8s...)", spec.job_id, path,
             exe_len, hash);
    if (evicted > 0) {
      send_cache_inventory(w);
    }
  } else if (hash[0] != '\0') {
    // "you already have this one"
    if (cache_lookup(hash, cached_path, cached_name) < 0) {
      log_line(NULL, "Job %d: %s (sha256 %.8s...) is not in the cache; asking for the file",
               spec.job_id, path, hash);
      uint8_t buf[8 + SHA256_HEX_LEN];
      size_t off = 0;
      put_u32(buf, &off, spec.job_id);
      put_str(buf, &off, hash);
      send_to_scheduler(w, WORKER_CACHE_MISSING, buf, off);
      return;
    }
    log_line(NULL, "Job %d: using cached %s (sha256 %.8s...)", spec.job_id, cached_name, hash);
  }

  if (hash[0] != '\0') {
    int n = snprintf(spec.program, sizeof spec.program, "%s", cached_path);
    if (n < 0 || (size_t)n >= sizeof spec.program) {
      log_line(NULL, "Job %d refused: cache path too long", spec.job_id);
      send_job_event(w, spec.job_id, FAILED, 0, 0, 0, "Cache path too long");
      return;
    }
    snprintf(spec.binary_name, sizeof spec.binary_name, "%s", cached_name);
    spec.copy_binary = 1;
    cache_acquire(hash); // used now, and pinned while the job runs
    job_hash_add(spec.job_id, hash);
  } else {
    // nothing transferred: a PATH command (ls), or a file on this machine
    snprintf(spec.program, sizeof spec.program, "%s", path);
    spec.copy_binary = strchr(spec.program, '/') != NULL;
  }

  size_t ckpt_len = 0;
  uint8_t *ckpt = pending_ckpt_take(spec.job_id, &ckpt_len);
  if (ckpt != NULL) {
    spec.checkpoint_data = ckpt;
    spec.checkpoint_len = ckpt_len;
    log_line(NULL, "Job %d: restoring checkpoint (%zu bytes)", spec.job_id, ckpt_len);
  }

  // report RUNNING before forking, so it can't arrive after the final result
  send_job_event(w, spec.job_id, RUNNING, 0, 0, 0, "");
  int rc = job_runner_start(&spec);
  free(ckpt);
  if (rc != 0) {
    job_hash_release(spec.job_id);
    send_job_event(w, spec.job_id, FAILED, 0, 0, 0, "Worker could not start the job");
  }
}

// payload: job_id, [reason]. Cancel by default (5C); preempt (10); migrate (14)
static void handle_kill_job(struct WorkerState *w, const struct Message *m) {
  struct Reader r = reader(m);
  int job_id = (int)rd_u32(&r);
  kill_reason_t reason = KILL_CANCEL;
  if (rd_more(&r)) {
    uint32_t v = rd_u32(&r);
    if (v == KILL_PREEMPT || v == KILL_MIGRATE) {
      reason = (kill_reason_t)v;
    }
  }
  if (!r.ok) {
    log_line("ERROR", "Malformed kill message from scheduler");
    return;
  }

  log_line(NULL, "Job %d: scheduler asked to stop it (%s)", job_id, kill_reason_name(reason));
  int rc = reason == KILL_MIGRATE ? job_runner_stop(job_id, reason, JOB_MIGRATE_GRACE_MS)
                                  : job_runner_kill(job_id, reason);
  if (rc != 0) {
    log_line(NULL, "Job %d is not running on this worker", job_id);
  }

  uint8_t buf[5];
  size_t off = 0;
  put_u32(buf, &off, job_id);
  put_u8(buf, &off, rc == 0);
  send_to_scheduler(w, KILL_JOB_RESPONSE, buf, off);
}

// payload: job_id, bytes state. Kept until that job's WORKER_START_JOB.
static void handle_job_checkpoint(const struct Message *m) {
  struct Reader r = reader(m);
  int job_id = (int)rd_u32(&r);
  uint32_t len;
  const uint8_t *data = rd_blob(&r, &len);
  if (!r.ok) {
    log_line("ERROR", "Malformed checkpoint message from scheduler");
    return;
  }
  pending_ckpt_put(job_id, data, len);
  log_line(NULL, "Job %d: received checkpoint (%u bytes) to resume from", job_id, len);
}

static void handle_message(struct WorkerState *w, struct Message *m) {
  switch ((int)m->type) {
  case WORKER_START_JOB:
    handle_start_job(w, m);
    break;
  case KILL_JOB:
    handle_kill_job(w, m);
    break;
  case SCHED_JOB_CHECKPOINT:
    handle_job_checkpoint(m);
    break;
  case WORKER_HEARTBEAT_RESPONSE:
    break;
  default:
    log_line(NULL, "Ignoring unexpected message type %d from scheduler", m->type);
    break;
  }
  free_message(m);
}

/* ---------------- local admin commands (Section 9) ---------------- */

static void start_drain(struct WorkerState *w, const char *how) {
  if (w->draining) {
    log_line(NULL, "Already draining (%d active job(s))", job_runner_active_count());
    return;
  }
  w->draining = true;
  log_line(NULL, "Draining initiated %s.", how);
  send_to_scheduler(w, MARK_DRAINING, NULL, 0);
  log_line(NULL, "Worker %d ALIVE -> DRAINING (%d active job(s); no new jobs accepted)",
           w->worker_id, job_runner_active_count());
}

static void handle_command(struct WorkerState *w, char *line) {
  char *cmd = strtok(line, " \t\r\n");
  if (cmd == NULL) {
    return;
  }
  if (strcmp(cmd, "drain") == 0) {
    start_drain(w, "locally");
  } else if (strcmp(cmd, "help") == 0) {
    printf("commands:\n  drain   finish running jobs, then leave the cluster (also Ctrl+C)\n");
    fflush(stdout);
  } else {
    log_line(NULL, "Unknown command '%s' (try: drain)", cmd);
  }
}

// reads whatever is available on stdin and runs complete lines
static void read_stdin(struct WorkerState *w) {
  static char buf[STDIN_LINE_MAX];
  static size_t used = 0;

  ssize_t n = read(STDIN_FILENO, buf + used, sizeof buf - 1 - used);
  if (n <= 0) {
    if (n == 0 || (errno != EINTR && errno != EAGAIN)) {
      w->stdin_open = false; // EOF: keep running, just stop reading
    }
    return;
  }
  used += (size_t)n;
  buf[used] = '\0';

  char *start = buf;
  char *nl;
  while ((nl = strchr(start, '\n')) != NULL) {
    *nl = '\0';
    handle_command(w, start);
    start = nl + 1;
  }
  used = strlen(start);
  memmove(buf, start, used + 1);
  if (used == sizeof buf - 1) { // over-long line: drop it
    used = 0;
  }
}

/* ---------------- main loop ---------------- */

static enum SessionEnd run_session(struct WorkerState *w) {
  log_line(NULL, "Heartbeat active. Waiting for jobs...");
  send_cache_inventory(w);
  uint64_t next_heartbeat = 0;

  for (;;) {
    if (g_sigint) {
      g_sigint = 0;
      start_drain(w, "by Ctrl+C");
    }
    if (w->draining && job_runner_active_count() == 0) {
      log_line(NULL, "Drain complete (0 active jobs). Exiting gracefully.");
      return SESSION_EXIT;
    }

    uint64_t now = now_ms();
    if (now >= next_heartbeat) {
      send_heartbeat(w);
      next_heartbeat = now + HEARTBEAT_INTERVAL_MS;
    }

    struct pollfd fds[2] = {{.fd = w->sock, .events = POLLIN},
                            {.fd = w->stdin_open ? STDIN_FILENO : -1, .events = POLLIN}};
    uint64_t wait = next_heartbeat - now;
    int timeout = wait < LOOP_TICK_MS ? (int)wait : LOOP_TICK_MS;
    int ready = poll(fds, 2, timeout);
    if (ready < 0) {
      if (errno == EINTR) {
        continue;
      }
      log_line("ERROR", "poll: %s", strerror(errno));
      return SESSION_LOST;
    }

    if (fds[0].revents & (POLLIN | POLLHUP | POLLERR)) {
      struct Message m;
      if (!recv_message(w->sock, &m)) {
        return SESSION_LOST;
      }
      handle_message(w, &m);
    }
    if (fds[1].revents & (POLLIN | POLLHUP)) {
      read_stdin(w);
    }
  }
}

// connection gone: kill every job, wait until they're reaped, forget state
static void drop_connection(struct WorkerState *w) {
  pthread_mutex_lock(&send_lock);
  int sock = w->sock;
  w->sock = -1;
  pthread_mutex_unlock(&send_lock);
  if (sock >= 0) {
    close(sock);
  }

  int active = job_runner_active_count();
  if (active > 0) {
    log_line(NULL, "Killing %d running job(s)", active);
    job_runner_kill_all(KILL_SHUTDOWN);
    for (int waited = 0; job_runner_active_count() > 0 && waited < 10000; waited += 50) {
      sleep_ms(50);
    }
  }
  pending_ckpt_clear();
  w->worker_id = -1;
  log_set_component("WORKER");
}

int main(int argc, char **argv) {
  struct WorkerState w = {.worker_id = -1, .sock = -1, .stdin_open = true};

  log_set_component("WORKER");
  parse_cli_args(argc, argv, &w);
  clamp_capacity(&w);

  signal(SIGPIPE, SIG_IGN);
  struct sigaction sa;
  memset(&sa, 0, sizeof sa);
  sa.sa_handler = on_sigint;
  sigemptyset(&sa.sa_mask);
  sa.sa_flags = SA_RESTART;
  sigaction(SIGINT, &sa, NULL);

  if (cache_init() < 0) {
    die("[WORKER] cannot set up the program cache");
  }
  job_callbacks_t cb = {.on_output = on_job_output,
                        .on_checkpoint = on_job_checkpoint,
                        .on_finished = on_job_finished,
                        .ctx = &w};
  if (job_runner_init(&cb) < 0) {
    die("[WORKER] failed to start job runner");
  }

  if (!join_cluster(&w)) {
    log_line("ERROR", g_sigint ? "Interrupted before joining the cluster; exiting."
                               : "Could not join the cluster; exiting.");
    job_runner_shutdown();
    return 1;
  }

  for (;;) {
    enum SessionEnd end = run_session(&w);
    if (end == SESSION_EXIT) {
      break;
    }

    log_line(NULL, "Lost connection to the scheduler. Killing jobs and registering again.");
    drop_connection(&w);
    if (w.draining) {
      log_line(NULL, "Was draining; exiting instead of rejoining.");
      break;
    }

    // Section 2C: rediscover; keep trying until the scheduler is back
    while (!join_cluster(&w)) {
      if (g_sigint) {
        log_line(NULL, "Interrupted while reconnecting; exiting.");
        job_runner_shutdown();
        return 0;
      }
      log_line(NULL, "Retrying in %d s...", RECONNECT_DELAY_MS / 1000);
      sleep_ms(RECONNECT_DELAY_MS);
    }
  }

  pthread_mutex_lock(&send_lock);
  int sock = w.sock;
  w.sock = -1;
  pthread_mutex_unlock(&send_lock);
  if (sock >= 0) {
    close(sock);
  }
  job_runner_shutdown();
  pending_ckpt_clear();
  return 0;
}
