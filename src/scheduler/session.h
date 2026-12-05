#ifndef SESSION_H
#define SESSION_H

#include "sched_state.h"

/* Client connections (workers connect the same way) and login.
 * LOGIN_REQUEST payload: str username -> u8 status */
int find_client_index(struct sched_state *st, int client_socket);
// the username logged in on this connection, or "unnamed client"
const char *client_display_name(struct sched_state *st, int client_socket);
void accept_client(struct sched_state *st);
// drop client slot i: forget pending cancels, close its socket, compact slots
void handle_client_disconnect(struct sched_state *st, int i);
void handle_login_request(struct sched_state *st, int client_socket, const struct Message *m);

#endif
