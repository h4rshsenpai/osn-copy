#include "client.h"
#include "common.h"
#include "messages.h"
#include <errno.h>
#include <sys/select.h>

void cmd_logs(struct ClientState *st, int job_id) {
  struct Message reply;
  if (!client_request_job(st, LOGS_REQUEST, job_id, LOGS_RESPONSE, &reply)) {
    return;
  }
  size_t off = 0;
  bool ok = get_u8(reply.data, &off);
  uint32_t len;
  const uint8_t *logs = get_bytes(reply.data, &off, &len);
  if (!ok) {
    printf("[Client] Job %d does not exist.\n", job_id);
  } else if (len == 0) {
    printf("[Client] Job %d has no output yet.\n", job_id);
  } else {
    fwrite(logs, 1, len, stdout);
    if (logs[len - 1] != '\n') {
      printf("\n");
    }
  }
  free_message(&reply);
}

// one message during logs -f; frees it. Returns true when the follow is over
static bool follow_message(struct ClientState *st, int job_id, struct Message *m) {
  size_t off = 0;
  if ((m->type == LOG_OUTPUT || m->type == LOG_END) && (int)get_u32(m->data, &off) == job_id) {
    bool done = m->type == LOG_END;
    if (done) {
      uint32_t state = get_u32(m->data, &off);
      printf("-- Job %d finished (%s) --\n", job_id, job_state_str(state));
    } else {
      uint32_t len;
      const uint8_t *data = get_bytes(m->data, &off, &len);
      fwrite(data, 1, len, stdout);
    }
    fflush(stdout);
    free_message(m);
    return done;
  }
  handle_message(st, m); // [Event]s, heartbeats
  fflush(stdout);
  return false;
}

// logs <job_id> -f: print the output so far, then new output as the worker
// produces it, until the job finishes (LOG_END) or Ctrl+C
void cmd_follow_logs(struct ClientState *st, int job_id) {
  struct Message reply;
  if (!client_request_job(st, LOG_SUBSCRIBE_REQUEST, job_id, LOG_SUBSCRIBE_RESPONSE, &reply)) {
    return;
  }
  size_t off = 0;
  bool ok = get_u8(reply.data, &off);
  free_message(&reply);
  if (!ok) {
    printf("[Client] Cannot follow Job %d: no such job.\n", job_id);
    return;
  }
  printf("[Client] Following Job %d (Ctrl+C to stop).\n", job_id);
  fflush(stdout);
  g_interrupted = 0;

  // anything queued while we waited for the reply comes first, in order
  bool done = false;
  int i = 0;
  for (; i < st->queue_len && !done; i++) {
    done = follow_message(st, job_id, &st->queue[i]);
  }
  for (int j = i; j < st->queue_len; j++) {
    st->queue[j - i] = st->queue[j];
  }
  st->queue_len -= i;

  while (!done) {
    fd_set fds;
    FD_ZERO(&fds);
    FD_SET(st->scheduler_socket, &fds);
    if (select(st->scheduler_socket + 1, &fds, NULL, NULL, NULL) == -1) {
      if (errno != EINTR) {
        perror("select");
        return;
      }
      if (g_interrupted) {
        g_interrupted = 0;
        uint8_t buf[4];
        size_t buf_len = 0;
        put_u32(buf, &buf_len, job_id);
        send_message(st->scheduler_socket, LOG_UNSUBSCRIBE, buf, buf_len);
        printf("\n[Client] Stopped following Job %d.\n", job_id);
        return;
      }
      continue;
    }
    struct Message m;
    if (!recv_message(st->scheduler_socket, &m)) {
      printf("\nscheduler disconnected\n");
      st->running = false;
      return;
    }
    done = follow_message(st, job_id, &m);
  }
}
