#include "binaries.h"
#include "common.h"
#include "control.h"
#include "cron.h"
#include "discovery.h"
#include "heartbeat.h"
#include "job_events.h"
#include "jobs.h"
#include "logs.h"
#include "messages.h"
#include "policy.h"
#include "sched_state.h"
#include "session.h"
#include "workers.h"
#include <arpa/inet.h>
#include <errno.h>
#include <netinet/in.h>
#include <string.h>
#include <sys/select.h>
#include <sys/socket.h>
#include <time.h>
#include <unistd.h>

/* ---------------- startup ---------------- */

struct scheduler_args {
  in_port_t port;
  enum scheduler_algorithm alg;
  in_port_t discovery_port;
};

// parse a port number; rejects empty strings, trailing garbage and values
// outside 1..65535. returns -1 on error
static int parse_port(const char *s) {
  char *end;
  errno = 0;
  long v = strtol(s, &end, 10);
  if (errno != 0 || end == s || *end != '\0' || v < 1 || v > 65535) {
    return -1;
  }
  return (int)v;
}

static struct scheduler_args parse_cli(int argc, char **argv) {
  if (!(argc == 3 || argc == 5)) {
    die("[SCHEDULER] bad cli syntax expected `./scheduler <port> " "<scheduling_algorithm> [-discovery-port <port>]`");
  }

  int port = parse_port(argv[1]);
  if (port == -1) {
    die("[SCHEDULER] bad cli argument for port (expected 1-65535)");
  }

  enum scheduler_algorithm alg;

  char *cli_alg = argv[2];
  if (strcmp(cli_alg, "PRIORITY") == 0) {
    alg = PRIORITY;
  } else if (strcmp(cli_alg, "FIFO") == 0) {
    alg = FIFO;
  } else {
    die("[SCHEDULER] bad cli argument for scheduling_algorithm");
  }

  int dport = DISCOVERY_PORT_DEFAULT;

  if (argc == 5) {
    if (strcmp(argv[3], "-discovery-port") != 0) {
      die("[SCHEDULER] bad cli syntax. expected `-discovery-port <port>`");
    }
    dport = parse_port(argv[4]);
    if (dport == -1) {
      die("[SCHEDULER] bad cli argument for discovery-port (expected 1-65535)");
    }
  }

  struct scheduler_args retval = {htons(port), alg, htons(dport)};

  return retval;
}

static void print_startup_header(struct scheduler_args args) {
  char *alg_name = args.alg == FIFO ? "FIFO" : "PRIORITY";

  // ports are stored in network byte order for the socket calls
  sched_log("[SCHEDULER] Started on port %d. Algorithm: %s", ntohs(args.port), alg_name);
  sched_log("[SCHEDULER] Discovery responder listening on UDP port %d.", ntohs(args.discovery_port));
  sched_log("[SCHEDULER] Listening for incoming connections...");
}

static bool init_scheduler_socket(struct sched_state *st) {
  int sock = socket(AF_INET, SOCK_STREAM, 0);
  if (sock == -1) {
    perror(NULL);
    return false;
  }
  struct sockaddr_in addr = {};
  addr.sin_family = AF_INET;
  addr.sin_addr.s_addr = INADDR_ANY;
  addr.sin_port = st->port;
  // allow rebinding the port right after a restart (TIME_WAIT)
  int on = 1;
  if (setsockopt(sock, SOL_SOCKET, SO_REUSEADDR, &on, sizeof on) == -1) {
    perror("setsockopt(SO_REUSEADDR)");
    close(sock);
    return false;
  }
  // int ret = connect(sock, (struct sockaddr *)&addr, sizeof addr);
  int ret = bind(sock, (struct sockaddr *)&addr, sizeof addr);
  if (ret == -1) {
    perror("bind");
    close(sock);
    return false;
  }
  ret = listen(sock, 1024);
  if (ret == -1) {
    perror("listen");
    close(sock);
    return false;
  }
  st->sched_socket = sock;
  return true;
}

// ---------------- nodes ---------------- 

/* 
  NODES_REQUEST (no payload) -> NODES_RESPONSE:
 *   u8 n_workers, then per worker:
 *   u32 id, status, free_cores, total_cores, free_ram, total_ram, free_gpu,
 *   total_gpu,
 *   u8 n_jobs, u32 job_id * n_jobs
 */
static void handle_nodes_request(struct sched_state *st, int client_socket) {
  int running = 0;
  for (int j = 0; j < st->job_count; j++) {
    running += st->jobs[j].state == RUNNING;
  }
  size_t response_cap = 1 + st->worker_count * (8 * sizeof(uint32_t) + sizeof(uint8_t)) + (size_t)running * sizeof(uint32_t);
  uint8_t *response = malloc(response_cap);
  size_t off = 0;
  // workers that drained and left aren't part of the cluster any more
  int listed = 0;
  for (int i = 0; i < st->worker_count; i++) {
    listed += !st->workers[i].left;
  }
  put_u8(response, &off, listed);

  for (int i = 0; i < st->worker_count; i++) {
    if (st->workers[i].left) {
      continue;
    }
    const struct WorkerInfo *w = &st->workers[i].info;
    put_u32(response, &off, w->worker_id);
    put_u32(response, &off, w->worker_status);
    put_u32(response, &off, w->free_cores);
    put_u32(response, &off, w->total_cores);
    put_u32(response, &off, w->free_ram);
    put_u32(response, &off, w->total_ram);
    put_u32(response, &off, w->free_gpu);
    put_u32(response, &off, w->total_gpu);

    put_u8(response, &off, running_job_count(st, w->worker_id));
    for (int j = 0; j < st->job_count; j++) {
      if (st->jobs[j].state == RUNNING && st->job_worker_ids[j] == w->worker_id) {
        put_u32(response, &off, st->jobs[j].job_id);
      }
    }
  }

  send_message(client_socket, NODES_RESPONSE, response, off);
  free(response);
}

// ------------------ event loop --------------------

static void handle_client_message(struct sched_state *st, int client_socket, struct Message *m) {
  
  switch (m->type) {
    case LOGIN_REQUEST:
      handle_login_request(st, client_socket, m);
      break;
    case NODES_REQUEST:
      handle_nodes_request(st, client_socket);
      break;
    case SUBMIT_JOB:
      handle_submit_job(st, client_socket, m);
      break;
    case STATUS_REQUEST:
      handle_status_request(st, client_socket, m);
      break;
    case LOGS_REQUEST:
      handle_logs_request(st, client_socket, m);
      break;
    case LOG_SUBSCRIBE_REQUEST:
      handle_log_subscribe_request(st, client_socket, m);
      break;
    case LOG_UNSUBSCRIBE:
      handle_log_unsubscribe(st, client_socket, m);
      break;
    case CANCEL_JOB:
      handle_cancel_job(st, client_socket, m);
      break;
    case CLIENT_HEARTBEAT:
      send_message(client_socket, CLIENT_HEARTBEAT, NULL, 0);
      break;
    case WORKER_REGISTER:
      handle_worker_register(st, client_socket, m);
      break;
    case WORKER_JOB_EVENT:
      handle_worker_job_event(st, client_socket, m);
      break;
    case KILL_JOB_RESPONSE:
      handle_kill_job_response(st, m);
      break;
    case WORKER_HEARTBEAT:
      handle_worker_heartbeat(st, client_socket, m);
      break;
    case WORKER_CACHE_INVENTORY:
      handle_worker_cache_inventory(st, client_socket, m);
      break;
    case WORKER_CACHE_MISSING:
      handle_worker_cache_missing(st, client_socket, m);
      break;
    case WORKER_JOB_OUTPUT:
      handle_worker_job_output(st, client_socket, m);
      break;
    case WORKER_CHECKPOINT:
      handle_worker_checkpoint(st, client_socket, m);
      break;
    case CRONS_REQUEST:
      handle_crons_request(st, client_socket);
      break;
    case CANCEL_CRON:
      handle_cancel_cron(st, client_socket, m);
      break;
    case MIGRATE_JOB:
      handle_migrate_job(st, client_socket, m);
      break;
    case MARK_DRAINING:
      handle_worker_mark_draining(st, client_socket);
      break;
    default:
      sched_log("[SCHEDULER] unexpected message type %d on socket %d", m->type, client_socket);
    break;
  }
  free_message(m);
}

// recv failed on connection
static void drop_connection(struct sched_state *st, int i) {
  int client_socket = st->client_sockets[i];
  struct worker_slot *w = find_worker_by_socket(st, client_socket);
  if (w) {
    handle_worker_disconnect(st, w);
  } else {
    const char *username = st->client_usernames[i];
    if (username) {
      sched_log("[SCHEDULER] Client '%s' disconnected", username);
    } else {
      sched_log("[SCHEDULER] unnamed client disconnected");
    }
  }
  handle_client_disconnect(st, i);
}

int main(int argc, char **argv) {
  struct scheduler_args args = parse_cli(argc, argv);

  // large (every job ever submitted), so not on the stack
  static struct sched_state state;
  state.discovery_port = args.discovery_port;
  state.port = args.port;
  state.alg = args.alg;
  state.next_job_id = 1;
  // bind both sockets before announcing anything; discovery_listen dies on
  // its own failures
  state.discovery_socket = discovery_listen(state.discovery_port);
  if (!init_scheduler_socket(&state)) {
    close(state.discovery_socket);
    die("[SCHEDULER] failed to bind/listen on TCP port");
  }
  struct sched_state *st = &state;

  print_startup_header(args);

  // event loop
  while(true) {
    fd_set fds;
    FD_ZERO(&fds);
    FD_SET(st->discovery_socket, &fds);
    int max_fd = st->discovery_socket;

    if (st->client_count < MAX_CLIENTS) {
      FD_SET(st->sched_socket, &fds);
    }
    if (st->sched_socket > max_fd) {
      max_fd = st->sched_socket;
    }

    for (int i = 0; i < st->client_count; i++) {
      int client_socket = st->client_sockets[i];
      FD_SET(client_socket, &fds);
      if (client_socket > max_fd) {
        max_fd = client_socket;
      }
    }

    // try to schedule at least once per second
    struct timeval timeout = {.tv_sec = 1};
    if (select(max_fd + 1, &fds, NULL, NULL, &timeout) == -1) {
      if (errno == EINTR) {
        continue;
      }
      perror("select");
      break;
    }

    if (FD_ISSET(st->discovery_socket, &fds)) {
      discovery_respond(st->discovery_socket, st->port);
    }

    if (st->client_count < MAX_CLIENTS && FD_ISSET(st->sched_socket, &fds)) {
      accept_client(st);
    }

    for (int i = 0; i < st->client_count;) {
      int client_socket = st->client_sockets[i];
      if (!FD_ISSET(client_socket, &fds)) {
        i++;
        continue;
      }

      struct Message m;
      if (!recv_message(client_socket, &m)) {
        drop_connection(st, i);
        continue;
      }
      handle_client_message(st, client_socket, &m);
      i++;
    }

    check_worker_heartbeats(st);
    cron_tick(st);

    schedule_pending_jobs(st);
    release_finished_binaries(st);
  }

  for (int i = 0; i < st->client_count; i++) {
    close(st->client_sockets[i]);
    free(st->client_usernames[i]);
  }
  close(st->discovery_socket);
  close(st->sched_socket);
}
