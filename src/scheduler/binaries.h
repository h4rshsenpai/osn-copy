#ifndef BINARIES_H
#define BINARIES_H

#include "sched_state.h"

/* Section 13: programs the scheduler ships to workers, and which worker
 * already has which program.
 *
 * A program is identified by the SHA-256 of its bytes. Jobs that run the same
 * content share one in-memory copy (a refcounted blob), released when the last
 * job using it is finished. */

// true if `name` (no '/') is an executable found in the scheduler's PATH
bool path_command_exists(const char *name);
// read and hash a program file. Returns the shared blob with one more
// reference, or NULL if the file can't be read
struct blob *blob_load(struct sched_state *st, const char *path);
void blob_ref(struct blob *b);
void blob_release(struct sched_state *st, struct blob *b);
// drop the program reference of every job that has reached a final state
void release_finished_binaries(struct sched_state *st);

bool worker_has_program(const struct worker_slot *w, const char *hash);
void worker_add_program(struct worker_slot *w, const char *hash);
void worker_drop_program(struct worker_slot *w, const char *hash);
void worker_forget_programs(struct worker_slot *w);

// WORKER_START_JOB: the job, plus either the whole program or, if the worker
// already has it and !force_full, just its hash. See Worker/worker_proto.h
bool send_start_job(struct sched_state *st, struct worker_slot *w, const struct Job *job, bool force_full);

// WORKER_CACHE_INVENTORY payload: u32 n, str hash * n. Replaces what we
// believe the worker has (sent after it registers and after evictions)
void handle_worker_cache_inventory(struct sched_state *st, int sock, const struct Message *m);
// WORKER_CACHE_MISSING payload: u32 job_id, str hash. The cached copy is
// gone: forget it and send the whole file (not a failed attempt)
void handle_worker_cache_missing(struct sched_state *st, int sock, const struct Message *m);

#endif
