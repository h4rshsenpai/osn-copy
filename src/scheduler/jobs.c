#include "jobs.h"
#include "common.h"
#include "job_event.h"
#include "messages.h"
#include "session.h"
#include <errno.h>
#include <fcntl.h>
#include <string.h>
#include <sys/stat.h>
#include <unistd.h>

struct Job *find_job(struct sched_state *st, int job_id) {
  for (int i = 0; i < st->job_count; i++) {
    if (st->jobs[i].job_id == job_id) {
      return &st->jobs[i];
    }
  }
  return NULL;
}

static bool load_executable(const char *path, uint8_t **data, uint32_t *len) {
  *data = NULL;
  *len = 0;

  int fd = open(path, O_RDONLY);
  if (fd == -1) {
    return false;
  }

  struct stat info;
  if (fstat(fd, &info) == -1 || !S_ISREG(info.st_mode) || info.st_size < 0 || (uint64_t)info.st_size > UINT32_MAX) {
    close(fd);
    return false;
  }

  size_t size = (size_t)info.st_size;
  uint8_t *contents = malloc(size == 0 ? 1 : size);
  size_t off = 0;
  while (off < size) {
    size_t chunk = size - off;
    if (chunk > 1024 * 1024) {
      chunk = 1024 * 1024;
    }
    ssize_t n = read(fd, contents + off, chunk);
    if (n > 0) {
      off += (size_t)n;
      continue;
    }
    if (n == -1 && errno == EINTR) {
      continue;
    }
    free(contents);
    close(fd);
    return false;
  }
  close(fd);

  *data = contents;
  *len = (uint32_t)size;
  return true;
}

// payload: str file_path, u32 priority, cores, ram, max_time, gpu, u8 argc, str argv * argc  ->  u32 job_id (0 on failure)
void handle_submit_job(struct sched_state *st, int client_socket, const struct Message *m) {
  
  const uint8_t *data = m->data;
  size_t off = 0;
  char *file_path = get_str(data, &off);
  int priority = get_u32(data, &off);
  if (priority < 1) {
    priority = 1;
  }
  int cores = get_u32(data, &off);
  int ram = get_u32(data, &off);
  int max_time = get_u32(data, &off);
  int gpu = get_u32(data, &off);
  uint8_t argc = get_u8(data, &off);
  for (int i = 0; i < argc; i++) {
    char *arg = get_str(data, &off);
    free(arg);
  }

  int owner_index = find_client_index(st, client_socket);
  const char *owner_username = owner_index == -1 ? NULL : st->client_usernames[owner_index];
  const char *submitter = owner_username ? owner_username : "unnamed chad";
  int job_id = 0;
  uint8_t *executable_data = NULL;
  uint32_t executable_size = 0;
  bool queue_full = st->job_count >= MAX_JOBS;
  bool loaded = !queue_full && load_executable(file_path, &executable_data, &executable_size);

  uint64_t start_payload_size = 9 * sizeof(uint32_t) + strlen(file_path) + executable_size;
  
  
  if (loaded && start_payload_size < UINT32_MAX) {
    job_id = st->next_job_id++;
    st->job_cancel_clients[st->job_count] = -1;
    st->jobs[st->job_count++] = (struct Job){
        .state = QUEUED,
        .job_id = job_id,
        .priority = priority,
        .cores = cores,
        .ram = ram,
        .max_time = max_time,
        .gpu = gpu,
        .executable_path = file_path,
        .executable_size = executable_size,
        .executable_data = executable_data,
        .owner_username = owner_username ? copy_string(owner_username) : NULL,
        .enqueue_time_ms = monotonic_ms(),
        .last_logged_priority = priority,
    };
    
    sched_log("[SCHEDULER] Job %d SUBMITTED by %s", job_id, submitter);
  } 
  else {
    sched_log("[SCHEDULER] Job submission by %s failed: %s", submitter, queue_full ? "job queue full" : !loaded  ? "executable not readable" : "executable too large");
    
             free(file_path);
    free(executable_data);
  }

  uint8_t response[4];
  off = 0;
  put_u32(response, &off, job_id);
  send_message(client_socket, SUBMIT_JOB_RESPONSE, response, off);
}

// payload: u32 job_id -> u32 state, u32 worker_id, str owner_username
// ("" if unknown or no such job), JobEvent, then the latest checkpoint:
// u32 number (0 = none), u32 size, u32 age in seconds
void handle_status_request(struct sched_state *st, int client_socket, const struct Message *m) {
  size_t off = 0;
  int job_id = get_u32(m->data, &off);
  struct Job *job = find_job(st, job_id);
  enum JobState state = job ? job->state : FAILED;
  struct JobEvent event = {
      .job_id = job_id,
      .state = state,
      .failure_reason = job ? "" : "job not found",
      .logs = "",
  };

  const char *owner = job && job->owner_username ? job->owner_username : "";
  uint8_t *response = malloc(128 + strlen(owner));
  off = 0;
  put_u32(response, &off, state);
  put_u32(response, &off, job ? st->job_worker_ids[job_index(st, job)] : 0);
  put_str(response, &off, owner);
  encode_job_event(response, &off, &event);
  const struct job_checkpoint *ck = job ? &st->job_checkpoints[job_index(st, job)] : NULL;
  bool has_ckpt = ck && ck->data;
  put_u32(response, &off, has_ckpt ? ck->number : 0);
  put_u32(response, &off, has_ckpt ? ck->len : 0);
  put_u32(response, &off, has_ckpt ? (monotonic_ms() - ck->received_ms) / 1000 : 0);
  send_message(client_socket, STATUS_RESPONSE, response, off);
  free(response);
}
