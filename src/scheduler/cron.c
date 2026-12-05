#include "cron.h"
#include "binaries.h"
#include "common.h"
#include "job_events.h"
#include "session.h"
#include <string.h>

int register_cron(struct sched_state *st, const struct job_params *p, int every_sec) {
  if (st->cron_count >= MAX_CRONS) {
    return 0;
  }
  struct cron_template *t = &st->crons[st->cron_count++];
  *t = (struct cron_template){
      .id = st->cron_count, // template ids have their own numbering
      .active = true,
      .every_sec = every_sec,
      .next_due_ms = monotonic_ms(), // the first copy goes in immediately
      .owner = copy_string(p->owner),
      .path = copy_string(p->path),
      .args = copy_string(p->args ? p->args : ""),
      .binary = p->binary,
      .priority = p->priority,
      .cores = p->cores,
      .ram = p->ram,
      .max_time = p->max_time,
      .gpu = p->gpu,
      .group_id = p->group_id,
      .preemptible = p->preemptible,
  };
  blob_ref(p->binary);
  sched_log("[SCHEDULER] Cron %d registered by %s: %s every %ds", t->id, t->owner, t->path, every_sec);
  return t->id;
}

static void inject(struct sched_state *st, struct cron_template *t) {
  if (queued_job_count(st) >= QUEUE_CAPACITY || st->job_count >= MAX_JOBS) {
    sched_log("[SCHEDULER] Cron %d: queue full, skipping this run", t->id);
    return;
  }
  struct job_params p = {
      .path = t->path,
      .args = t->args,
      .binary = t->binary,
      .owner = t->owner,
      .priority = t->priority,
      .cores = t->cores,
      .ram = t->ram,
      .max_time = t->max_time,
      .gpu = t->gpu,
      .group_id = t->group_id,
      .preemptible = t->preemptible,
      .cron_id = t->id,
      .cron_run = t->runs + 1,
  };
  struct Job *job = create_job(st, &p);
  t->runs++;
  sched_log("[SCHEDULER] Cron %d injected Job %d (run #%d) for %s", t->id, job->job_id, t->runs, t->owner);
  char text[128];
  snprintf(text, sizeof text, "Cron %d injected Job %d (run #%d).", t->id, job->job_id, t->runs);
  send_text_event(st, t->owner, text);
}

void cron_tick(struct sched_state *st) {
  uint64_t now = monotonic_ms();
  for (int i = 0; i < st->cron_count; i++) {
    struct cron_template *t = &st->crons[i];
    if (!t->active || now < t->next_due_ms) {
      continue;
    }
    inject(st, t);
    // keep to the schedule; if we fell far behind, don't burst
    t->next_due_ms += (uint64_t)t->every_sec * 1000;
    if (t->next_due_ms <= now) {
      t->next_due_ms = now + (uint64_t)t->every_sec * 1000;
    }
  }
}

void handle_crons_request(struct sched_state *st, int client_socket) {
  size_t cap = 4;
  for (int i = 0; i < st->cron_count; i++) {
    const struct cron_template *t = &st->crons[i];
    cap += 4 * 3 + 1 + 4 + strlen(t->owner) + 4 + strlen(t->path) + 1 + strlen(t->args);
  }
  uint8_t *buf = malloc(cap);
  size_t off = 0;
  put_u32(buf, &off, st->cron_count);
  for (int i = 0; i < st->cron_count; i++) {
    const struct cron_template *t = &st->crons[i];
    put_u32(buf, &off, t->id);
    put_u32(buf, &off, t->every_sec);
    put_u32(buf, &off, t->runs);
    put_u8(buf, &off, t->active);
    put_str(buf, &off, t->owner);
    char *command = malloc(strlen(t->path) + strlen(t->args) + 2);
    sprintf(command, "%s%s%s", t->path, t->args[0] ? " " : "", t->args);
    put_str(buf, &off, command);
    free(command);
  }
  send_message(client_socket, CRONS_RESPONSE, buf, off);
  free(buf);
}

static void send_cancel_cron_response(int client_socket, bool ok, const char *message) {
  uint8_t buf[256];
  size_t off = 0;
  put_u8(buf, &off, ok);
  put_str(buf, &off, message);
  send_message(client_socket, CANCEL_CRON_RESPONSE, buf, off);
}

void handle_cancel_cron(struct sched_state *st, int client_socket, const struct Message *m) {
  size_t off = 0;
  int id = get_u32(m->data, &off);
  char msg[160];
  if (id < 1 || id > st->cron_count) {
    snprintf(msg, sizeof msg, "Cron %d does not exist", id);
    send_cancel_cron_response(client_socket, false, msg);
    return;
  }
  struct cron_template *t = &st->crons[id - 1];
  if (!t->active) {
    snprintf(msg, sizeof msg, "Cron %d is already cancelled", id);
    send_cancel_cron_response(client_socket, false, msg);
    return;
  }
  t->active = false;
  blob_release(st, t->binary); // jobs already injected keep their own copy
  t->binary = NULL;
  sched_log("[SCHEDULER] Cron %d cancelled by %s after %d run(s)", id, client_display_name(st, client_socket), t->runs);
  snprintf(msg, sizeof msg, "Cron %d cancelled after %d run(s); jobs already queued or running are left alone", id, t->runs);
  send_cancel_cron_response(client_socket, true, msg);
}
