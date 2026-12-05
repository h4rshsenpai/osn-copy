#include "client.h"
#include "common.h"
#include "messages.h"
#include <errno.h>
#include <limits.h>
#include <stdlib.h>
#include <string.h>

/* ---------------- talking to the scheduler ---------------- */

static void queue_push(struct ClientState *st, struct Message m) {
  if (st->queue_len == MSG_QUEUE_CAP) {
    printf("warning: message queue full, dropping message type %d\n", m.type);
    free_message(&m);
    return;
  }
  st->queue[st->queue_len++] = m;
}

// poll recv_message until a message of `type` arrives; queue everything else
static bool wait_for(struct ClientState *st, enum MessageType type, struct Message *out) {
  struct Message m;
  while (recv_message(st->scheduler_socket, &m)) {
    if (m.type == type) {
      *out = m;
      return true;
    }
    queue_push(st, m);
  }
  return false; // timeout or disconnect
}

// send a request and wait for its reply
bool client_request(struct ClientState *st, enum MessageType type, const uint8_t *payload, size_t len, enum MessageType reply_type, struct Message *reply) {
  if (!send_message(st->scheduler_socket, type, payload, len)) {
    st->disconnected = true;
    return false;
  }
  if (!wait_for(st, reply_type, reply)) {
    printf("[Client] No response from the scheduler.\n");
    return false;
  }
  return true;
}

bool parse_int(const char *s, int min, int *out) {
  char *end;
  errno = 0;
  long v = strtol(s, &end, 10);
  if (errno != 0 || *s == '\0' || *end != '\0' || v < min || v > INT_MAX) {
    return false;
  }
  *out = (int)v;
  return true;
}


bool client_request_job(struct ClientState *st, enum MessageType type, int job_id, enum MessageType reply_type, struct Message *reply) {
  uint8_t buf[4];
  size_t off = 0;
  put_u32(buf, &off, job_id);
  return client_request(st, type, buf, off, reply_type, reply);
}


static void print_help(void) {
  printf("commands:\n"
         "  submit <file> -cores <num> -ram <MB> -time <sec> -prio <1-3>\n"
         "         [-gpu <num>] [-depends-on <id|gN>,...] [-group <id>]\n"
         "         [-preemptible] [-every <sec>] [-- args...]\n"
         "  status <job_id>\n"
         "  logs <job_id> [-f]\n"
         "  cancel <job_id>\n"
         "  migrate <job_id>\n"
         "  nodes\n"
         "  crons\n"
         "  cancel-cron <template_id>\n"
         "  help\n"
         "  quit\n");
}

void handle_command(struct ClientState *st, char *line) {
  char *tok[MAX_TOKENS];
  int ntok = 0;
  for (char *t = strtok(line, " \t\n"); t && ntok < MAX_TOKENS; t = strtok(NULL, " \t\n")) {
    tok[ntok++] = t;
  }
  if (ntok == 0) {
    return;
  }
  const char *cmd = tok[0];

  if (strcmp(cmd, "submit") == 0) {
    cmd_submit(st, ntok, tok);
    return;
  }
  if (strcmp(cmd, "nodes") == 0) {
    cmd_nodes(st);
    return;
  }
  if (strcmp(cmd, "crons") == 0) {
    cmd_crons(st);
    return;
  }
  if (strcmp(cmd, "help") == 0) {
    print_help();
    return;
  }
  if (strcmp(cmd, "quit") == 0) {
    st->running = false;
    return;
  }

  int job_id;
  if (strcmp(cmd, "logs") == 0) {
    bool follow = ntok == 3 && strcmp(tok[2], "-f") == 0;
    if (!(ntok == 2 || follow) || !parse_int(tok[1], 0, &job_id)) {
      printf("usage: logs <job_id> [-f]\n");
      return;
    }
    if (follow) {
      cmd_follow_logs(st, job_id);
    } else {
      cmd_logs(st, job_id);
    }
    return;
  }

  bool takes_id = strcmp(cmd, "status") == 0 || strcmp(cmd, "cancel") == 0 || strcmp(cmd, "migrate") == 0 || strcmp(cmd, "cancel-cron") == 0;
  if (!takes_id) {
    printf("unknown command '%s' (try 'help')\n", cmd);
    return;
  }
  if (ntok != 2 || !parse_int(tok[1], 0, &job_id)) {
    printf("usage: %s <job_id>\n", cmd);
    return;
  }
  if (strcmp(cmd, "status") == 0) {
    cmd_status(st, job_id);
  } else if (strcmp(cmd, "migrate") == 0) {
    cmd_migrate(st, job_id);
  } else if (strcmp(cmd, "cancel-cron") == 0) {
    cmd_cancel_cron(st, job_id);
  } else {
    cmd_cancel(st, job_id);
  }
}

/* ---------------- messages not tied to a command ---------------- */

void handle_message(struct ClientState *st, struct Message *m) {
  size_t off = 0;
  switch (m->type) {
  case JOB_EVENT:
    print_job_event(m->data, &off);
    break;
  case CLIENT_HEARTBEAT:
    send_message(st->scheduler_socket, CLIENT_HEARTBEAT, NULL, 0);
    break;
  case WORKER_STATUS_EVENT: {
    uint32_t worker_id = get_u32(m->data, &off);
    uint32_t status = get_u32(m->data, &off);
    if (status == WORKER_SUSPECTED) {
      printf("[Event] WARNING: Worker %u SUSPECTED (missed heartbeat).\n", worker_id);
    } else if (status == WORKER_DEAD) {
      printf("[Event] WARNING: Worker %u DEAD.\n", worker_id);
    } else if (status == WORKER_DRAINING) {
      printf("[Event] Worker %u is DRAINING (finishing its jobs, then leaving).\n", worker_id);
    } else if (status == WORKER_ALIVE) {
      printf("[Event] Worker %u is ALIVE again.\n", worker_id);
    }
    break;
  }
  case TEXT_EVENT: {
    char *text = get_str(m->data, &off);
    printf("[Event] %s\n", text);
    free(text);
    break;
  }
  case LOG_OUTPUT:
  case LOG_END:
    // left over from a logs -f that was stopped with Ctrl+C
    break;
  default:
    printf("unexpected message type %d from scheduler\n", m->type);
    break;
  }
  free_message(m);
}

/* ---------------- setup ---------------- */
