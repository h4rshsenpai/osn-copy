#ifndef CRON_H
#define CRON_H

#include "jobs.h"
#include "sched_state.h"

/* Section 12: recurring jobs. A template is kept in its own list; about once
 * a second, every template that is due drops a fresh copy into the job queue.
 * The first copy goes in right away, then one every `every` seconds, even if
 * the previous copy is still running. */

// returns the new template id (numbered from 1), or 0 if the list is full
int register_cron(struct sched_state *st, const struct job_params *p, int every_sec);
// inject the copies that are due
void cron_tick(struct sched_state *st);

// CRONS_REQUEST (no payload) -> CRONS_RESPONSE
void handle_crons_request(struct sched_state *st, int client_socket);
// CANCEL_CRON: u32 template_id -> CANCEL_CRON_RESPONSE: u8 ok, str message
void handle_cancel_cron(struct sched_state *st, int client_socket, const struct Message *m);

#endif
