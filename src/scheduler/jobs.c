#include "jobs.h"
#include "binaries.h"
#include "common.h"
#include "cron.h"
#include "deps.h"
#include "job_event.h"
#include "job_events.h"
#include "messages.h"
#include "policy.h"
#include "session.h"
#include <string.h>

struct Job *find_job(struct sched_state *st, int job_id) {
  for (int i = 0; i < st->job_count; i++) {
    if (st->jobs[i].job_id == job_id) {
      return &st->jobs[i];
    }
  }
  return NULL;
}

int queued_job_count(const struct sched_state *st) {
  int n = 0;
  for (int i = 0; i < st->job_count; i++) {
    n += st->jobs[i].state == QUEUED || st->jobs[i].state == WAITING;
  }
  return n;
}

struct Job *create_job(struct sched_state *st, const struct job_params *p) {
  int idx = st->job_count++;
  int job_id = st->next_job_id++;
  st->jobs[idx] = (struct Job){
      .state = QUEUED,
      .job_id = job_id,
      .priority = p->priority,
      .cores = p->cores,
      .ram = p->ram,
      .max_time = p->max_time,
      .gpu = p->gpu,
      .executable_path = copy_string(p->path),
      .owner_username = copy_string(p->owner),
      .enqueue_time_ms = monotonic_ms(),
      .last_logged_priority = p->priority,
  };
  st->job_meta[idx] = (struct job_meta){
      .args = copy_string(p->args ? p->args : ""),
      .binary = p->binary,
      .group_id = p->group_id,
      .preemptible = p->preemptible,
      .cron_id = p->cron_id,
      .cron_run = p->cron_run,
  };
  blob_ref(p->binary);
  st->job_worker_ids[idx] = 0;
  st->job_cancel_clients[idx] = -1;
  st->job_quota_logged_rival[idx] = 0;
  st->job_checkpoints[idx] = (struct job_checkpoint){};
  st->job_migrating[idx] = false;
  st->job_migrated_from[idx] = 0;
  st->job_outputs[idx] = (struct job_output){};
  return &st->jobs[idx];
}

/* ---------------- submit ---------------- */

static void send_submit_response(int client_socket, enum SubmitStatus status, int job_id, int template_id, enum JobState state, const char *message) {
  uint8_t buf[64 + 512];
  size_t off = 0;
  put_u8(buf, &off, status);
  put_u32(buf, &off, job_id);
  put_u32(buf, &off, template_id);
  put_u32(buf, &off, state);
  char text[512];
  snprintf(text, sizeof text, "%s", message);
  put_str(buf, &off, text);
  send_message(client_socket, SUBMIT_JOB_RESPONSE, buf, off);
}

// argv joined with spaces; the worker splits it again
static char *join_args(char **argv, int argc) {
  size_t len = 1;
  for (int i = 0; i < argc; i++) {
    len += strlen(argv[i]) + 1;
  }
  char *s = malloc(len);
  s[0] = '\0';
  for (int i = 0; i < argc; i++) {
    if (i > 0) {
      strcat(s, " ");
    }
    strcat(s, argv[i]);
  }
  return s;
}

struct submit_request {
  char *path;
  char *args;
  int priority, cores, ram, max_time, gpu, group_id, every_sec;
  bool preemptible;
  struct dep_ref *deps;
  int n_deps;
};

// false if the payload is malformed
static bool parse_submit(const struct Message *m, struct submit_request *r) {
  const uint8_t *data = m->data;
  size_t len = m->data_len;
  size_t off = 0;
  *r = (struct submit_request){};
  if (len < 4 + 5 * 4 + 1) {
    return false;
  }
  r->path = get_str(data, &off);
  r->priority = get_u32(data, &off);
  r->cores = get_u32(data, &off);
  r->ram = get_u32(data, &off);
  r->max_time = get_u32(data, &off);
  r->gpu = get_u32(data, &off);
  uint8_t argc = get_u8(data, &off);
  char *argv[256];
  for (int i = 0; i < argc; i++) {
    argv[i] = get_str(data, &off);
  }
  r->args = join_args(argv, argc);
  for (int i = 0; i < argc; i++) {
    free(argv[i]);
  }
  if (off + 4 + 1 + 4 + 4 <= len) {
    r->group_id = get_u32(data, &off);
    r->preemptible = get_u8(data, &off);
    r->every_sec = get_u32(data, &off);
    uint32_t n = get_u32(data, &off);
    if (n > 256 || off + (size_t)n * 5 > len) {
      return false;
    }
    r->deps = calloc(n ? n : 1, sizeof *r->deps);
    for (uint32_t i = 0; i < n; i++) {
      r->deps[i].is_group = get_u8(data, &off);
      r->deps[i].id = get_u32(data, &off);
    }
    r->n_deps = (int)n;
  }
  return off <= len;
}

static void free_submit(struct submit_request *r) {
  free(r->path);
  free(r->args);
  free(r->deps);
}

void handle_submit_job(struct sched_state *st, int client_socket, const struct Message *m) {
  struct submit_request r;
  bool parsed = parse_submit(m, &r);
  const char *owner = client_display_name(st, client_socket);
  char msg[256] = "";

  if (!parsed || r.priority < 1 || r.priority > 3 || r.cores < 1 || r.ram < 1 || r.max_time < 1 || r.gpu < 0 || r.group_id < 0 || r.every_sec < 0) {
    sched_log("[SCHEDULER] Job submission by %s rejected: bad request", owner);
    send_submit_response(client_socket, SUBMIT_BAD_REQUEST, 0, 0, FAILED, "malformed submit request or flag out of range");
    free_submit(&r);
    return;
  }
  if (r.every_sec > 0 && r.n_deps > 0) {
    send_submit_response(client_socket, SUBMIT_BAD_REQUEST, 0, 0, FAILED, "-every cannot be combined with -depends-on");
    free_submit(&r);
    return;
  }
  // a cron template only needs room for its own copies, checked when they're due
  if (r.every_sec == 0 && (queued_job_count(st) >= QUEUE_CAPACITY || st->job_count >= MAX_JOBS)) {
    sched_log("[SCHEDULER] Job submission by %s rejected: QUEUE_FULL (%d jobs waiting)", owner, queued_job_count(st));
    send_submit_response(client_socket, SUBMIT_QUEUE_FULL, 0, 0, FAILED, "QUEUE_FULL");
    free_submit(&r);
    return;
  }

  // a path is read and shipped to the worker; a bare name runs from PATH
  struct blob *binary = NULL;
  if (strchr(r.path, '/')) {
    binary = blob_load(st, r.path);
    if (!binary) {
      snprintf(msg, sizeof msg, "the scheduler cannot read %s", r.path);
    }
  } else if (!path_command_exists(r.path)) {
    snprintf(msg, sizeof msg, "%s is not a file path and was not found in PATH", r.path);
  }
  if (msg[0]) {
    sched_log("[SCHEDULER] Job submission by %s rejected: %s", owner, msg);
    send_submit_response(client_socket, SUBMIT_BAD_REQUEST, 0, 0, FAILED, msg);
    free_submit(&r);
    return;
  }

  int *deps = NULL;
  int n_deps = 0;
  if (!resolve_dependencies(st, r.deps, r.n_deps, &deps, &n_deps, msg, sizeof msg)) {
    sched_log("[SCHEDULER] Job submission by %s rejected: %s", owner, msg);
    send_submit_response(client_socket, SUBMIT_BAD_DEPENDENCY, 0, 0, FAILED, msg);
    blob_release(st, binary);
    free_submit(&r);
    return;
  }

  struct job_params p = {
      .path = r.path,
      .args = r.args,
      .binary = binary,
      .owner = owner,
      .priority = r.priority,
      .cores = r.cores,
      .ram = r.ram,
      .max_time = r.max_time,
      .gpu = r.gpu,
      .group_id = r.group_id,
      .preemptible = r.preemptible,
  };

  if (r.every_sec > 0) {
    int template_id = register_cron(st, &p, r.every_sec);
    if (template_id == 0) {
      send_submit_response(client_socket, SUBMIT_QUEUE_FULL, 0, 0, FAILED, "too many cron templates");
    } else {
      send_submit_response(client_socket, SUBMIT_OK, 0, template_id, QUEUED, "");
    }
    blob_release(st, binary);
    free_submit(&r);
    return;
  }

  struct Job *job = create_job(st, &p);
  blob_release(st, binary); // create_job took its own reference
  struct job_meta *meta = job_meta_of(st, job);
  meta->deps = deps;
  meta->n_deps = n_deps;
  char why[160] = "";
  if (n_deps > 0) {
    apply_initial_dependency_state(st, job, why, sizeof why);
  }

  char extra[64] = "";
  if (r.group_id) {
    snprintf(extra, sizeof extra, ", group %d", r.group_id);
  }
  sched_log("[SCHEDULER] Job %d SUBMITTED by %s (%s, prio %d, %d cores, %dMB, %ds%s%s)", job->job_id, owner, job->executable_path, job->priority, job->cores, job->ram, job->max_time, extra, r.preemptible ? ", preemptible" : "");

  if (job->state == WAITING) {
    describe_pending_dependencies(st, job, msg, sizeof msg);
    sched_log("[SCHEDULER] Job %d WAITING on %s", job->job_id, msg);
  } else if (job->state == CANCELLED) {
    snprintf(msg, sizeof msg, "%s", why);
  }
  send_submit_response(client_socket, SUBMIT_OK, job->job_id, 0, job->state, msg);

  if (job->state == CANCELLED) {
    char reason[200];
    snprintf(reason, sizeof reason, "WAITING -> CANCELLED (%s)", why);
    sched_log("[SCHEDULER] Job %d %s", job->job_id, reason);
    job_reached_final(st, job, reason);
  }
  free_submit(&r);
}

/* ---------------- status ---------------- */

// payload: u32 job_id -> u8 found, u32 state, u32 worker_id, str owner,
// JobEvent (ram = current MB while running, peak once finished; page faults;
// cpu ms; failure reason), u32 checkpoint number (0 = none), u32 size,
// u32 age in seconds, u32 ram limit, u8 has_telemetry, u32 peak ram,
// u32 attempts, str program, u32 priority, u32 effective priority,
// str waiting-on ("" if none), u8 preemptible, u32 group
void handle_status_request(struct sched_state *st, int client_socket, const struct Message *m) {
  size_t off = 0;
  int job_id = get_u32(m->data, &off);
  struct Job *job = find_job(st, job_id);
  if (!job) {
    uint8_t found = 0;
    send_message(client_socket, STATUS_RESPONSE, &found, 1);
    return;
  }
  int idx = job_index(st, job);
  const struct job_meta *meta = &st->job_meta[idx];
  bool running = job->state == RUNNING;
  struct JobEvent event = {
      .job_id = job_id,
      .state = job->state,
      .ram = running ? meta->ram_mb : meta->peak_ram_mb,
      .page_fault_count = meta->page_faults,
      .cpu_time = meta->cpu_ms,
      .failure_reason = meta->reason ? meta->reason : "",
      .logs = "",
  };
  char waiting[256] = "";
  if (job->state == WAITING) {
    describe_pending_dependencies(st, job, waiting, sizeof waiting);
  }
  int effective = job->state == QUEUED ? effective_priority(st, job) : job->priority;

  const struct job_checkpoint *ck = &st->job_checkpoints[idx];
  bool has_ckpt = ck->data != NULL;
  size_t cap = 256 + strlen(job->owner_username) + strlen(event.failure_reason) + strlen(job->executable_path) + strlen(waiting);
  uint8_t *response = malloc(cap);
  off = 0;
  put_u8(response, &off, 1);
  put_u32(response, &off, job->state);
  put_u32(response, &off, st->job_worker_ids[idx]);
  put_str(response, &off, job->owner_username);
  encode_job_event(response, &off, &event);
  put_u32(response, &off, has_ckpt ? ck->number : 0);
  put_u32(response, &off, has_ckpt ? ck->len : 0);
  put_u32(response, &off, has_ckpt ? (monotonic_ms() - ck->received_ms) / 1000 : 0);
  put_u32(response, &off, job->ram);
  put_u8(response, &off, meta->has_telemetry);
  put_u32(response, &off, meta->peak_ram_mb);
  put_u32(response, &off, job->attempts);
  put_str(response, &off, job->executable_path);
  put_u32(response, &off, job->priority);
  put_u32(response, &off, effective);
  put_str(response, &off, waiting);
  put_u8(response, &off, meta->preemptible);
  put_u32(response, &off, meta->group_id);
  send_message(client_socket, STATUS_RESPONSE, response, off);
  free(response);
}
