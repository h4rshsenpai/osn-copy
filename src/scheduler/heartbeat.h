#ifndef HEARTBEAT_H
#define HEARTBEAT_H

struct Message;
struct sched_state;
struct worker_slot;

/* Worker heartbeats and failure detection (Section 4C), scheduler only.
 * WORKER_HEARTBEAT payload: u32 worker_id, cpu_load_percent, n_jobs, then
 * per-job records. WORKER_STATUS_EVENT (to clients): u32 worker_id, status */
void handle_worker_heartbeat(struct sched_state *st, int sock, const struct Message *m);
// MARK_DRAINING from a worker (Section 9): it gets no new jobs from now on
void handle_worker_mark_draining(struct sched_state *st, int sock);
// connection dropped: a drained worker leaves the cluster, any other worker
// becomes SUSPECTED; the caller closes the socket
void handle_worker_disconnect(struct sched_state *st, struct worker_slot *w);
// once per event-loop pass: SUSPECTED/DEAD transitions and job rescue
void check_worker_heartbeats(struct sched_state *st);

#endif
