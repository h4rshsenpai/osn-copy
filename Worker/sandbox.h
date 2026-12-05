#ifndef WORKER_SANDBOX_H
#define WORKER_SANDBOX_H

#include <stddef.h>

/*
 * Section 5A: isolating and limiting a job.
 *
 * The child process calls these, in this order, between fork() and execvp():
 *   1. sandbox_create_dir / chdir / sandbox_copy_binary / sandbox_chown_dir
 *   2. sandbox_drop_privileges   (setgid, then setuid, to "nobody")
 *   3. sandbox_limit_cpu         (RLIMIT_CPU)
 *   4. sandbox_limit_memory      (RLIMIT_AS)
 *   5. sandbox_limit_nproc       (RLIMIT_NPROC)
 *   then sandbox_redirect_output (5B)
 *
 * The functions that run in the child use only plain system calls (no malloc,
 * no stdio), because the worker is multi-threaded when it forks.
 */

#define JOB_DIR_FMT "/tmp/osn_job_%d"
#define JOB_OUTPUT_FILE "output.log"
#define SANDBOX_USER "nobody"
#define JOB_NPROC_LIMIT 64

/* Which step a child was on when setup failed. Sent to the parent over a pipe. */
typedef enum {
    STAGE_NONE = 0,
    STAGE_WORKDIR,
    STAGE_COPY,
    STAGE_CHOWN,
    STAGE_CHECKPOINT,
    STAGE_PRIVS,
    STAGE_RLIMIT_CPU,
    STAGE_RLIMIT_AS,
    STAGE_RLIMIT_NPROC,
    STAGE_REDIRECT,
    STAGE_EXEC
} setup_stage_t;

const char *setup_stage_name(setup_stage_t stage);

/*
 * Look up the dummy user in the parent, before any fork.
 * Returns 1 if jobs will drop privileges, 0 if the worker is not root
 * (privilege dropping skipped), -1 if root but the user does not exist.
 */
int sandbox_init(void);
int sandbox_privileged(void);

void sandbox_job_dir(int job_id, char *buf, size_t len);

/* --- child side --- */
void sandbox_close_fds(int keep_fd);
int sandbox_create_dir(const char *dir);
int sandbox_copy_binary(const char *src_path, const char *dest_name);
int sandbox_chown_dir(const char *binary_name);
/* Section 14: mkdir <subdir> in the job dir, restore `state` from data if
 * len > 0, and chown both to the dummy user when privileged. */
int sandbox_prepare_checkpoint(const char *subdir, const char *state_name,
                               const void *data, size_t len);
int sandbox_drop_privileges(void);
int sandbox_limit_cpu(int seconds);
int sandbox_limit_memory(int megabytes);
int sandbox_limit_nproc(int max_procs);
int sandbox_redirect_output(void);

/* --- parent side --- */
int sandbox_remove_dir(const char *dir);

#endif /* WORKER_SANDBOX_H */
