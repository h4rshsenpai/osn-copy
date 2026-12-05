#include "session.h"
#include "common.h"
#include "messages.h"
#include <sys/socket.h>
#include <unistd.h>

int find_client_index(struct sched_state *st, int client_socket) {
  for (int i = 0; i < st->client_count; i++) {
    if (st->client_sockets[i] == client_socket) {
      return i;
    }
  }
  return -1;
}

const char *client_display_name(struct sched_state *st, int client_socket) {
  int i = find_client_index(st, client_socket);
  return i == -1 || !st->client_usernames[i] ? "unnamed client"
                                             : st->client_usernames[i];
}

void accept_client(struct sched_state *st) {
  int client_socket = accept(st->sched_socket, NULL, NULL);
  if (client_socket == -1) {
    perror("accept");
    return;
  }
  int client_index = st->client_count++;
  st->client_sockets[client_index] = client_socket;
  st->client_usernames[client_index] = NULL;
  st->client_following[client_index] = 0;
}

void handle_client_disconnect(struct sched_state *st, int i) {
  int client_socket = st->client_sockets[i];
  for (int j = 0; j < st->job_count; j++) {
    if (st->job_cancel_clients[j] == client_socket) {
      st->job_cancel_clients[j] = -1;
    }
  }
  close(client_socket);
  int last_client = --st->client_count;
  free(st->client_usernames[i]);
  st->client_sockets[i] = st->client_sockets[last_client];
  st->client_usernames[i] = st->client_usernames[last_client];
  st->client_usernames[last_client] = NULL;
  st->client_following[i] = st->client_following[last_client];
  st->client_following[last_client] = 0;
}

void handle_login_request(struct sched_state *st, int client_socket, const struct Message *m) {
  size_t off = 0;
  char *username = get_str(m->data, &off);
  int client_index = find_client_index(st, client_socket);
  uint8_t response = client_index != -1;
  if (client_index != -1) {
    free(st->client_usernames[client_index]);
    st->client_usernames[client_index] = username;
  } else {
    free(username);
  }

  send_message(client_socket, LOGIN_RESPONSE, &response, sizeof response);
}
