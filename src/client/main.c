#define _DEFAULT_SOURCE // getline under -std=c23

#include "client.h"
#include "common.h"
#include "discovery.h"
#include "messages.h"
#include <arpa/inet.h>
#include <ctype.h>
#include <errno.h>
#include <stdlib.h>
#include <string.h>
#include <sys/select.h>
#include <sys/socket.h>
#include <sys/time.h>
#include <unistd.h>

volatile sig_atomic_t g_interrupted = 0;

// Ctrl+C stops logs -f and returns to the prompt instead of killing the
// client. No SA_RESTART, so a blocked select() returns EINTR
static void on_sigint(int sig) {
  (void)sig;
  g_interrupted = 1;
}

// ---------------- username and login ---------------- 

// login payload: str username -> u8 status */
static bool valid_username(const char *s) {
  size_t len = strlen(s);
  if (len < 1 || len > USERNAME_MAX) {
    return false;
  }
  for (size_t i = 0; i < len; i++) {
    if (!isalnum((unsigned char)s[i]) && s[i] != '_' && s[i] != '-' && s[i] != '.') {
      return false;
    }
  }
  return true;
}

// ask for a username until a valid one is entered
static void prompt_username(struct ClientState *st) {
  char *line = NULL;
  size_t cap = 0;
  for (;;) {
    printf("Username: ");
    fflush(stdout);
    if (getline(&line, &cap, stdin) == -1) {
      die("no username given");
    }
    line[strcspn(line, "\r\n")] = '\0';
    if (valid_username(line)) {
      strcpy(st->username, line);
      free(line);
      return;
    }
    printf("Invalid username: use 1-%d letters, digits, '_', '-' or '.'\n", USERNAME_MAX);
  }
}

// after a reconnect the username is sent again, without asking
static void cmd_login(struct ClientState *st, bool quiet) {
  uint8_t buf[REQ_BUF_SIZE];
  size_t off = 0;
  put_str(buf, &off, st->username);

  struct Message reply;
  if (!client_request(st, LOGIN_REQUEST, buf, off, LOGIN_RESPONSE, &reply)) {
    return;
  }
  off = 0;
  if (get_u8(reply.data, &off)) {
    printf(quiet ? "[Client] Logged in again as %s.\n" : "Logged in as %s.\n", st->username);
  } else {
    printf("login failed\n");
    st->running = false;
  }
  free_message(&reply);
}

/* ---------------- setup ---------------- */

static void usage_exit(const char *prog) {
  fprintf(stderr, "usage: %s [<scheduler_ip> <scheduler_port>] [-user <username>] " "[-discovery-port <port>]\n", prog);
  exit(1);
}

// ./client [<scheduler_ip> <scheduler_port>] [-user <username>]
//          [-discovery-port <port>]
// the optional ip/port is only a fallback for when discovery fails
static void parse_cli_args(int argc, char **argv, struct ClientState *st) {
  st->discovery_port = htons(DISCOVERY_PORT_DEFAULT);

  int i = 1;
  if (i < argc && argv[i][0] != '-') {
    int port = 0;
    struct in_addr ip;
    if (i + 1 >= argc || inet_pton(AF_INET, argv[i], &ip) != 1 || !parse_int(argv[i + 1], 1, &port) || port > 65535) {
      usage_exit(argv[0]);
    }
    st->scheduler_addr = ip.s_addr;
    st->scheduler_port = htons(port);
    st->has_fallback = true;
    i += 2;
  }

  for (; i < argc; i++) {
    if (strcmp(argv[i], "-user") == 0 && i + 1 < argc) {
      i++;
      if (valid_username(argv[i])) {
        strcpy(st->username, argv[i]);
      } else {
        printf("Invalid username '%s', you will be asked for one\n", argv[i]);
      }
    } else if (strcmp(argv[i], "-discovery-port") == 0 && i + 1 < argc) {
      int port;
      if (!parse_int(argv[++i], 1, &port) || port > 65535) {
        usage_exit(argv[0]);
      }
      st->discovery_port = htons(port);
    } else {
      usage_exit(argv[0]);
    }
  }
}

static bool init_sched_sock(struct ClientState *st) {
  st->scheduler_socket = -1;
  int sock = socket(AF_INET, SOCK_STREAM, 0);
  if (sock == -1) {
    perror(NULL);
    return false;
  }

  struct sockaddr_in addr = {};
  addr.sin_family = AF_INET;
  addr.sin_addr.s_addr = st->scheduler_addr;
  addr.sin_port = st->scheduler_port;

  int ret = connect(sock, (struct sockaddr *)&addr, sizeof addr);
  if (ret == -1) {
    perror("[Client] connect");
    close(sock);
    return false;
  }

  // the scheduler should reply almost instantly; if it doesn't, recv fails
  struct timeval timeout = {.tv_sec = REPLY_TIMEOUT_SEC};
  setsockopt(sock, SOL_SOCKET, SO_RCVTIMEO, &timeout, sizeof timeout);

  st->scheduler_socket = sock;
  return true;
}

// Section 2C: discovery first, the command-line address only as a fallback.
// Run at startup and again whenever the connection drops
static bool find_and_connect(struct ClientState *st, in_addr_t fallback_addr, in_port_t fallback_port) {
  if (!discovery_find(st->discovery_port, &st->scheduler_addr, &st->scheduler_port)) {
    if (!st->has_fallback) {
      printf("[Client] No discovery reply and no fallback address given.\n");
      return false;
    }
    st->scheduler_addr = fallback_addr;
    st->scheduler_port = fallback_port;
    char ip[INET_ADDRSTRLEN];
    inet_ntop(AF_INET, &st->scheduler_addr, ip, sizeof ip);
    printf("[Client] No discovery reply, using fallback %s:%d.\n", ip, ntohs(st->scheduler_port));
  }
  return init_sched_sock(st);
}

// the connection dropped: find the scheduler again and log in as before
static void reconnect(struct ClientState *st, in_addr_t fallback_addr, in_port_t fallback_port) {
  if (st->scheduler_socket != -1) {
    close(st->scheduler_socket);
    st->scheduler_socket = -1;
  }
  for (int i = 0; i < st->queue_len; i++) {
    free_message(&st->queue[i]);
  }
  st->queue_len = 0;
  printf("\n[Client] Lost connection to the scheduler. Reconnecting (Ctrl+C to quit)...\n");
  g_interrupted = 0;
  while (!find_and_connect(st, fallback_addr, fallback_port)) {
    if (g_interrupted) {
      st->running = false;
      return;
    }
    printf("[Client] Scheduler not reachable, retrying in 2 s...\n");
    sleep(2);
    if (g_interrupted) {
      st->running = false;
      return;
    }
  }
  printf("[Client] Connected to Scheduler.\n");
  st->disconnected = false;
  cmd_login(st, true);
}

/* ---------------- main loop ---------------- */

int main(int argc, char **argv) {
  struct ClientState state = {};

  parse_cli_args(argc, argv, &state);
  // remembered, since a fresh discovery overwrites scheduler_addr/port
  in_addr_t fallback_addr = state.scheduler_addr;
  in_port_t fallback_port = state.scheduler_port;

  if (!find_and_connect(&state, fallback_addr, fallback_port)) {
    die("[Client] failed to connect to the scheduler");
  }
  printf("[Client] Connected to Scheduler.\n");

  // with -user we have a name; otherwise ask
  if (state.username[0] == '\0') {
    prompt_username(&state);
  }

  // no SA_RESTART: Ctrl+C interrupts select()
  struct sigaction sa = {.sa_handler = on_sigint};
  sigemptyset(&sa.sa_mask);
  sigaction(SIGINT, &sa, NULL);
  signal(SIGPIPE, SIG_IGN);

  struct ClientState *st = &state;
  st->running = true;
  cmd_login(st, false);

  char *line = NULL;
  size_t cap = 0;
  while (st->running) {
    if (st->disconnected) {
      reconnect(st, fallback_addr, fallback_port);
      continue;
    }
    // messages that arrived while a command was waiting for its reply
    for (int i = 0; i < st->queue_len; i++) {
      handle_message(st, &st->queue[i]);
    }
    st->queue_len = 0;

    printf("client> ");
    fflush(stdout);

    fd_set fds;
    FD_ZERO(&fds);
    FD_SET(STDIN_FILENO, &fds);
    FD_SET(st->scheduler_socket, &fds);
    if (select(st->scheduler_socket + 1, &fds, NULL, NULL, NULL) == -1) {
      if (errno == EINTR) {
        if (g_interrupted) {
          // Ctrl+C at the prompt: fresh prompt, don't exit
          g_interrupted = 0;
          printf("\n");
        }
        continue;
      }
      perror("select");
      break;
    }

    if (FD_ISSET(STDIN_FILENO, &fds)) {
      if (getline(&line, &cap, stdin) == -1) {
        break; // EOF
      }
      handle_command(st, line);
    } else if (FD_ISSET(st->scheduler_socket, &fds)) {
      struct Message m;
      if (!recv_message(st->scheduler_socket, &m)) {
        st->disconnected = true;
        continue;
      }
      printf("\n");
      handle_message(st, &m);
    }
  }

  free(line);
  if (st->scheduler_socket != -1) {
    close(st->scheduler_socket);
  }
}
