#define _DEFAULT_SOURCE // strtok_r and PATH_MAX under -std=c23
#include "binaries.h"
#include "common.h"
#include "job_events.h"
#include "jobs.h"
#include "messages.h"
#include "sha256.h"
#include "workers.h"
#include <errno.h>
#include <fcntl.h>
#include <limits.h>
#include <string.h>
#include <sys/stat.h>
#include <unistd.h>

/* ---------------- PATH commands ---------------- */

bool path_command_exists(const char *name) {
  const char *path = getenv("PATH");
  if (name[0] == '\0' || path == NULL) {
    return false;
  }
  char *dirs = copy_string(path);
  bool found = false;
  for (char *save = NULL, *dir = strtok_r(dirs, ":", &save); dir && !found; dir = strtok_r(NULL, ":", &save)) {
    char full[PATH_MAX];
    snprintf(full, sizeof full, "%s/%s", *dir ? dir : ".", name);
    struct stat info;
    found = stat(full, &info) == 0 && S_ISREG(info.st_mode) && access(full, X_OK) == 0;
  }
  free(dirs);
  return found;
}

/* ---------------- shared program bytes ---------------- */

static bool read_file(const char *path, uint8_t **data, uint32_t *len) {
  int fd = open(path, O_RDONLY);
  if (fd == -1) {
    return false;
  }
  struct stat info;
  if (fstat(fd, &info) == -1 || !S_ISREG(info.st_mode) || info.st_size < 0 || (uint64_t)info.st_size > UINT32_MAX / 2) {
    close(fd);
    return false;
  }
  size_t size = (size_t)info.st_size;
  uint8_t *contents = malloc(size == 0 ? 1 : size);
  size_t off = 0;
  while (off < size) {
    ssize_t n = read(fd, contents + off, size - off);
    if (n > 0) {
      off += (size_t)n;
      continue;
    }
    if (n == -1 && errno == EINTR) {
      continue;
    }
    break; // error, or the file shrank under us
  }
  close(fd);
  if (off != size) {
    free(contents);
    return false;
  }
  *data = contents;
  *len = (uint32_t)size;
  return true;
}

struct blob *blob_load(struct sched_state *st, const char *path) {
  uint8_t *data;
  uint32_t len;
  if (!read_file(path, &data, &len)) {
    return NULL;
  }
  char hash[SHA256_HEX_LEN + 1];
  sha256_hex(data, len, hash);
  for (struct blob *b = st->blobs; b; b = b->next) {
    if (strcmp(b->hash, hash) == 0) {
      free(data); // same content already in memory
      b->refs++;
      return b;
    }
  }
  struct blob *b = calloc(1, sizeof *b);
  memcpy(b->hash, hash, sizeof b->hash);
  b->data = data;
  b->len = len;
  b->refs = 1;
  b->next = st->blobs;
  st->blobs = b;
  return b;
}

void blob_ref(struct blob *b) {
  if (b) {
    b->refs++;
  }
}

void blob_release(struct sched_state *st, struct blob *b) {
  if (b == NULL || --b->refs > 0) {
    return;
  }
  for (struct blob **p = &st->blobs; *p; p = &(*p)->next) {
    if (*p == b) {
      *p = b->next;
      break;
    }
  }
  free(b->data);
  free(b);
}

void release_finished_binaries(struct sched_state *st) {
  for (int i = 0; i < st->job_count; i++) {
    struct job_meta *meta = &st->job_meta[i];
    if (meta->binary && job_state_is_final(st->jobs[i].state)) {
      blob_release(st, meta->binary);
      meta->binary = NULL;
    }
  }
}

/* ---------------- what each worker has cached ---------------- */

static int find_program(const struct worker_slot *w, const char *hash) {
  for (int i = 0; i < w->n_cached; i++) {
    if (strcmp(w->cached[i], hash) == 0) {
      return i;
    }
  }
  return -1;
}

bool worker_has_program(const struct worker_slot *w, const char *hash) {
  return find_program(w, hash) != -1;
}

void worker_add_program(struct worker_slot *w, const char *hash) {
  if (strlen(hash) != HASH_HEX_LEN || worker_has_program(w, hash)) {
    return;
  }
  if (w->n_cached == w->cap_cached) {
    w->cap_cached = w->cap_cached ? 2 * w->cap_cached : 16;
    w->cached = realloc(w->cached, (size_t)w->cap_cached * sizeof *w->cached);
  }
  memcpy(w->cached[w->n_cached++], hash, HASH_HEX_LEN + 1);
}

void worker_drop_program(struct worker_slot *w, const char *hash) {
  int i = find_program(w, hash);
  if (i != -1) {
    memcpy(w->cached[i], w->cached[--w->n_cached], HASH_HEX_LEN + 1);
  }
}

void worker_forget_programs(struct worker_slot *w) {
  free(w->cached);
  w->cached = NULL;
  w->n_cached = 0;
  w->cap_cached = 0;
}

/* ---------------- start a job on a worker ---------------- */

// payload: u32 state, job_id, priority, cores, ram, max_time, gpu,
// str path, bytes executable (empty unless sent in full), str sha256 ("" for
// a PATH command), str args
bool send_start_job(struct sched_state *st, struct worker_slot *w, const struct Job *job, bool force_full) {
  const struct job_meta *meta = job_meta_of(st, job);
  const struct blob *bin = meta->binary;
  bool full = bin && (force_full || !worker_has_program(w, bin->hash));
  uint32_t exe_len = full ? bin->len : 0;
  const char *args = meta->args ? meta->args : "";

  size_t size = 7 * 4 + 4 + strlen(job->executable_path) + 4 + exe_len + 4 + HASH_HEX_LEN + 4 + strlen(args);
  uint8_t *buf = malloc(size);
  size_t off = 0;
  put_u32(buf, &off, job->state);
  put_u32(buf, &off, job->job_id);
  put_u32(buf, &off, job->priority);
  put_u32(buf, &off, job->cores);
  put_u32(buf, &off, job->ram);
  put_u32(buf, &off, job->max_time);
  put_u32(buf, &off, job->gpu);
  put_str(buf, &off, job->executable_path);
  put_bytes(buf, &off, full ? bin->data : NULL, exe_len);
  put_str(buf, &off, bin ? bin->hash : "");
  put_str(buf, &off, args);
  bool sent = send_message(w->socket, WORKER_START_JOB, buf, off);
  free(buf);
  if (!sent || !bin) {
    return sent;
  }

  if (full) {
    sched_log("[SCHEDULER] Job %d: sent %s (%u bytes, sha256 %.8s...) -> Worker %d", job->job_id, job->executable_path, bin->len, bin->hash, w->info.worker_id);
    // the worker stores what it receives; an eviction is reported back
    worker_add_program(w, bin->hash);
  } else {
    sched_log("[SCHEDULER] Job %d: %s already cached (sha256 %.8s...) on Worker %d, not sending", job->job_id, job->executable_path, bin->hash, w->info.worker_id);
  }
  return true;
}

/* ---------------- worker reports ---------------- */

void handle_worker_cache_inventory(struct sched_state *st, int sock, const struct Message *m) {
  struct worker_slot *w = find_worker_by_socket(st, sock);
  if (!w || m->data_len < 4) {
    return;
  }
  size_t off = 0;
  uint32_t n = get_u32(m->data, &off);
  w->n_cached = 0;
  for (uint32_t i = 0; i < n && off + 4 <= m->data_len; i++) {
    char *hash = get_str(m->data, &off);
    worker_add_program(w, hash);
    free(hash);
  }
  sched_log("[SCHEDULER] Worker %d has %d cached program(s)", w->info.worker_id, w->n_cached);
}

void handle_worker_cache_missing(struct sched_state *st, int sock, const struct Message *m) {
  struct worker_slot *w = find_worker_by_socket(st, sock);
  if (!w) {
    return;
  }
  size_t off = 0;
  int job_id = get_u32(m->data, &off);
  char *hash = get_str(m->data, &off);
  worker_drop_program(w, hash);

  struct Job *job = find_job(st, job_id);
  const struct job_meta *meta = job ? job_meta_of(st, job) : NULL;
  if (job && job->state == RUNNING && st->job_worker_ids[job_index(st, job)] == w->info.worker_id && meta->binary) {
    sched_log("[SCHEDULER] Job %d: Worker %d no longer has %s (sha256 %.8s...), sending the whole file", job_id, w->info.worker_id, job->executable_path, hash);
    send_start_job(st, w, job, true);
  }
  free(hash);
}
