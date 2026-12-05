#include "workers.h"
#include "common.h"
#include "messages.h"

struct worker_slot *find_worker(struct sched_state *st, int worker_id) {
  for (int i = 0; i < st->worker_count; i++) {
    if (st->workers[i].info.worker_id == worker_id) {
      return &st->workers[i];
    }
  }
  return NULL;
}

struct worker_slot *find_worker_by_socket(struct sched_state *st, int sock) {
  for (int i = 0; i < st->worker_count; i++) {
    if (st->workers[i].socket == sock && st->workers[i].info.worker_status != WORKER_DEAD) {
      return &st->workers[i];
    }
  }
  return NULL;
}

bool worker_fits(const struct WorkerInfo *w, const struct Job *job) {
  return w->worker_status == WORKER_ALIVE && w->free_cores >= job->cores && w->free_ram >= job->ram && w->free_gpu >= job->gpu;
}

int running_job_count(const struct sched_state *st, int worker_id) {
  int n = 0;
  for (int j = 0; j < st->job_count; j++) {
    if (st->jobs[j].state == RUNNING && st->job_worker_ids[j] == worker_id) {
      n++;
    }
  }
  return n;
}

void release_job(struct sched_state *st, struct Job *job) {
  struct worker_slot *w = find_worker(st, st->job_worker_ids[job_index(st, job)]);
  if (w) {
    w->info.free_cores += job->cores;
    w->info.free_ram += job->ram;
    w->info.free_gpu += job->gpu;
  }
}

void handle_worker_register(struct sched_state *st, int sock, const struct Message *m) {
  size_t off = 0;
  int cores = get_u32(m->data, &off);
  int ram = get_u32(m->data, &off);
  int gpu = get_u32(m->data, &off);

  int worker_id = 0;
  if (st->worker_count < MAX_WORKERS) {
    worker_id = WORKER_ID_BASE + st->worker_count + 1;
    st->workers[st->worker_count++] = (struct worker_slot){
        .socket = sock,
        .last_heartbeat_ms = monotonic_ms(),
        .info = {.worker_id = worker_id,
                 .worker_status = WORKER_ALIVE,
                 .free_cores = cores,
                 .total_cores = cores,
                 .free_ram = ram,
                 .total_ram = ram,
                 .free_gpu = gpu,
                 .total_gpu = gpu},
    };
    sched_log("[SCHEDULER] Worker %d connected. Cores: %d, RAM: %dMB, GPU: %d", worker_id, cores, ram, gpu);
  }

  uint8_t response[4];
  off = 0;
  put_u32(response, &off, worker_id);
  send_message(sock, WORKER_REGISTER_RESPONSE, response, off);
}

bool send_kill_job(int worker_socket, int job_id, uint32_t reason) {
  uint8_t buf[2 * sizeof(uint32_t)];
  size_t off = 0;
  put_u32(buf, &off, job_id);
  put_u32(buf, &off, reason);
  return send_message(worker_socket, KILL_JOB, buf, off);
}
