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

/* ---------------- username and login ---------------- */

/* login payload: str username -> u8 status */

// 1 to USERNAME_MAX characters from letters, digits, '_', '-' and '.'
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

static void cmd_login(struct ClientState *st) {
  uint8_t buf[REQ_BUF_SIZE];
  size_t off = 0;
  put_str(buf, &off, st->username);

  struct Message reply;
  if (!client_request(st, LOGIN_REQUEST, buf, off, LOGIN_RESPONSE, &reply)) {
    return;
  }
  off = 0;
  if (get_u8(reply.data, &off)) {
    printf("Logged in as %s.\n", st->username);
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
    int port;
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
    perror(NULL);
    return false;
  }

  // the scheduler should reply almost instantly; if it doesn't, recv fails
  struct timeval timeout = {.tv_sec = REPLY_TIMEOUT_SEC};
  setsockopt(sock, SOL_SOCKET, SO_RCVTIMEO, &timeout, sizeof timeout);

  st->scheduler_socket = sock;
  return true;
}

/* ---------------- main loop ---------------- */

int main(int argc, char **argv) {
  struct ClientState state = {};

  parse_cli_args(argc, argv, &state);

  if (!discovery_find(state.discovery_port, &state.scheduler_addr, &state.scheduler_port)) {
    if (!state.has_fallback) {
      die("No discovery reply and no fallback address given");
    }
    char ip[INET_ADDRSTRLEN];
    inet_ntop(AF_INET, &state.scheduler_addr, ip, sizeof ip);
    printf("No discovery reply, using fallback %s:%d.\n", ip, ntohs(state.scheduler_port));
  }

  if (!init_sched_sock(&state)) {
    die("failed to connect to scheduler\n");
  }
  printf("[Client] Connected to Scheduler.\n");

  // with -user we have a name; otherwise ask. cmd_login
  if (state.username[0] == '\0') {
    prompt_username(&state);
  }

  struct sigaction sa = {.sa_handler = on_sigint};
  sigemptyset(&sa.sa_mask);
  sigaction(SIGINT, &sa, NULL);

  // event loop
  struct ClientState *st = &state;
  st->running = true;
  cmd_login(st);

  char *line = NULL;
  size_t cap = 0;
  while (st->running) {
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
        printf("\nscheduler disconnected\n");
        break;
      }
      printf("\n");
      handle_message(st, &m);
    }
  }

  free(line);
  close(st->scheduler_socket);
}
