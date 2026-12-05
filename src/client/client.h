#ifndef CLIENT_H
#define CLIENT_H

#include "common.h"
#include "messages.h"
#include <netinet/in.h>
#include <signal.h>

#define REPLY_TIMEOUT_SEC 2
#define MSG_QUEUE_CAP 64
#define MAX_TOKENS 64
#define REQ_BUF_SIZE 4096
#define USERNAME_MAX 31

struct ClientState {
  char username[USERNAME_MAX + 1]; // empty until set by -user or the prompt
  in_addr_t scheduler_addr;
  in_port_t scheduler_port;
  in_port_t discovery_port;
  bool has_fallback; // scheduler_addr/port came from the command line
  int scheduler_socket;

  bool running;
  // the connection dropped; the main loop rediscovers, reconnects and logs
  // in again with the same username
  bool disconnected;
  // messages received by a handler while it waited for its own reply;
  // processed by the main loop after the handler returns
  struct Message queue[MSG_QUEUE_CAP];
  int queue_len;
};

/* ---- main.c ---- */
// set by the SIGINT handler (Ctrl+C); the client doesn't exit on it
extern volatile sig_atomic_t g_interrupted;

/* ---- repl.c: talking to the scheduler, command dispatch ---- */
// send a request and wait for its reply; other messages that arrive in the
// meantime are queued for the main loop
bool client_request(struct ClientState *st, enum MessageType type, const uint8_t *payload, size_t len, enum MessageType reply_type, struct Message *reply);
// client_request for the requests whose payload is just a u32 job id
bool client_request_job(struct ClientState *st, enum MessageType type, int job_id, enum MessageType reply_type, struct Message *reply);
// strict base-10 int >= min; rejects empty strings, trailing junk, overflow
bool parse_int(const char *s, int min, int *out);
// run one line typed at the prompt
void handle_command(struct ClientState *st, char *line);
// handle a message not tied to a command ([Event]s, heartbeats) and free it
void handle_message(struct ClientState *st, struct Message *m);

/* ---- jobs.c: job and cluster commands ---- */
// JOB_EVENT payload: u32 worker_id, u32 attempt, JobEvent
void print_job_event(const uint8_t *buf, size_t *off);
void cmd_submit(struct ClientState *st, int ntok, char **tok);
void cmd_status(struct ClientState *st, int job_id);
void cmd_cancel(struct ClientState *st, int job_id);
void cmd_migrate(struct ClientState *st, int job_id);
void cmd_nodes(struct ClientState *st);
void cmd_crons(struct ClientState *st);
void cmd_cancel_cron(struct ClientState *st, int template_id);

/* ---- logs.c ---- */
void cmd_logs(struct ClientState *st, int job_id);
void cmd_follow_logs(struct ClientState *st, int job_id);

#endif
