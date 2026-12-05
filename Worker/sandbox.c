#define _GNU_SOURCE
#include "sandbox.h"

#include <errno.h>
#include <fcntl.h>
#include <ftw.h>
#include <grp.h>
#include <pwd.h>
#include <stdio.h>
#include <sys/resource.h>
#include <sys/stat.h>
#include <unistd.h>

static int g_privileged = 0;
static uid_t g_job_uid;
static gid_t g_job_gid;

const char *setup_stage_name(setup_stage_t stage)
{
    switch (stage) {
    case STAGE_NONE:         return "none";
    case STAGE_WORKDIR:      return "creating job directory";
    case STAGE_COPY:         return "copying binary";
    case STAGE_CHOWN:        return "chown to " SANDBOX_USER;
    case STAGE_CHECKPOINT:   return "preparing checkpoint directory";
    case STAGE_PRIVS:        return "dropping privileges to " SANDBOX_USER;
    case STAGE_RLIMIT_CPU:   return "setrlimit(RLIMIT_CPU)";
    case STAGE_RLIMIT_AS:    return "setrlimit(RLIMIT_AS)";
    case STAGE_RLIMIT_NPROC: return "setrlimit(RLIMIT_NPROC)";
    case STAGE_REDIRECT:     return "redirecting output";
    case STAGE_EXEC:         return "execvp";
    }
    return "unknown";
}

int sandbox_init(void)
{
    if (geteuid() != 0) {
        g_privileged = 0;
        return 0;
    }

    struct passwd *pw = getpwnam(SANDBOX_USER);
    if (pw == NULL)
        return -1;

    g_job_uid = pw->pw_uid;
    g_job_gid = pw->pw_gid;
    g_privileged = 1;
    return 1;
}

int sandbox_privileged(void)
{
    return g_privileged;
}

void sandbox_job_dir(int job_id, char *buf, size_t len)
{
    snprintf(buf, len, JOB_DIR_FMT, job_id);
}

/* Don't let the job inherit the worker's sockets or other open files. */
void sandbox_close_fds(int keep_fd)
{
    struct rlimit rl;
    int max_fd = 1024;

    if (getrlimit(RLIMIT_NOFILE, &rl) == 0 && rl.rlim_cur != RLIM_INFINITY)
        max_fd = (int)rl.rlim_cur;
    if (max_fd > 8192)
        max_fd = 8192;

    for (int fd = 3; fd < max_fd; fd++) {
        if (fd != keep_fd)
            close(fd);
    }
}

/* Step 1a: the job's own working directory. */
int sandbox_create_dir(const char *dir)
{
    if (mkdir(dir, 0755) < 0)
        return -1;
    return 0;
}

/* Step 1b: copy a transferred binary into the current (job) directory. */
int sandbox_copy_binary(const char *src_path, const char *dest_name)
{
    char buf[16384];
    int in = open(src_path, O_RDONLY);
    if (in < 0)
        return -1;

    int out = open(dest_name, O_WRONLY | O_CREAT | O_TRUNC, 0755);
    if (out < 0) {
        int saved = errno;
        close(in);
        errno = saved;
        return -1;
    }

    ssize_t n;
    while ((n = read(in, buf, sizeof buf)) > 0) {
        ssize_t off = 0;
        while (off < n) {
            ssize_t w = write(out, buf + off, (size_t)(n - off));
            if (w < 0) {
                if (errno == EINTR)
                    continue;
                goto fail;
            }
            off += w;
        }
    }
    if (n < 0)
        goto fail;

    if (fchmod(out, 0755) < 0)
        goto fail;
    close(in);
    close(out);
    return 0;

fail: {
        int saved = errno;
        close(in);
        close(out);
        errno = saved;
        return -1;
    }
}

/*
 * Step 1c: give the whole job directory to the dummy user. At this point it
 * holds at most the copied binary, so we chown exactly that.
 */
int sandbox_chown_dir(const char *binary_name)
{
    if (chown(".", g_job_uid, g_job_gid) < 0)
        return -1;
    if (binary_name != NULL && chown(binary_name, g_job_uid, g_job_gid) < 0)
        return -1;
    return 0;
}

/*
 * Section 14: the job's checkpoint directory, inside the job directory. A
 * checkpoint saved by an earlier run is written back as <subdir>/<state_name>
 * so the job can resume from it. Plain system calls only (runs in the child).
 */
int sandbox_prepare_checkpoint(const char *subdir, const char *state_name,
                               const void *data, size_t len)
{
    if (mkdir(subdir, 0755) < 0)
        return -1;
    if (g_privileged && chown(subdir, g_job_uid, g_job_gid) < 0)
        return -1;
    if (data == NULL || len == 0)
        return 0;

    int dfd = open(subdir, O_RDONLY | O_DIRECTORY);
    if (dfd < 0)
        return -1;
    int fd = openat(dfd, state_name, O_WRONLY | O_CREAT | O_TRUNC, 0644);
    close(dfd);
    if (fd < 0)
        return -1;

    const char *p = data;
    size_t off = 0;
    while (off < len) {
        ssize_t w = write(fd, p + off, len - off);
        if (w < 0) {
            if (errno == EINTR)
                continue;
            int saved = errno;
            close(fd);
            errno = saved;
            return -1;
        }
        off += (size_t)w;
    }
    if (g_privileged && fchown(fd, g_job_uid, g_job_gid) < 0) {
        int saved = errno;
        close(fd);
        errno = saved;
        return -1;
    }
    close(fd);
    return 0;
}

/* Step 2: setgid first (we lose the right to change groups after setuid). */
int sandbox_drop_privileges(void)
{
    if (setgroups(0, NULL) < 0)
        return -1;
    if (setgid(g_job_gid) < 0)
        return -1;
    if (setuid(g_job_uid) < 0)
        return -1;

    /* Paranoia: if we can get root back, the drop did not work. */
    if (setuid(0) == 0 || getuid() != g_job_uid || getgid() != g_job_gid) {
        errno = EPERM;
        return -1;
    }
    return 0;
}

static int set_limit(int resource, rlim_t soft, rlim_t hard)
{
    struct rlimit rl = { .rlim_cur = soft, .rlim_max = hard };
    return setrlimit(resource, &rl);
}

/*
 * Step 3: CPU time. The kernel sends SIGXCPU at the soft limit; the hard
 * limit, one second later, is a SIGKILL backstop.
 */
int sandbox_limit_cpu(int seconds)
{
    if (seconds <= 0)
        return 0;
    return set_limit(RLIMIT_CPU, (rlim_t)seconds, (rlim_t)seconds + 1);
}

/*
 * Step 4: virtual address space. macOS accepts or rejects RLIMIT_AS
 * depending on version but never enforces it, so a failure there is not
 * fatal; the worker's RSS watchdog enforces -ram instead.
 */
int sandbox_limit_memory(int megabytes)
{
    if (megabytes <= 0)
        return 0;
    rlim_t bytes = (rlim_t)megabytes * 1024 * 1024;
    int rc = set_limit(RLIMIT_AS, bytes, bytes);
#ifdef __APPLE__
    rc = 0;
#endif
    return rc;
}

/*
 * Step 5: fork-bomb guard. RLIMIT_NPROC counts processes per *user*, so all
 * jobs running as nobody share this budget.
 */
int sandbox_limit_nproc(int max_procs)
{
    return set_limit(RLIMIT_NPROC, (rlim_t)max_procs, (rlim_t)max_procs);
}

/* 5B: stdout + stderr -> output.log, stdin <- /dev/null. */
int sandbox_redirect_output(void)
{
    int fd = open(JOB_OUTPUT_FILE, O_WRONLY | O_CREAT | O_TRUNC | O_APPEND, 0644);
    if (fd < 0)
        return -1;
    if (dup2(fd, STDOUT_FILENO) < 0 || dup2(fd, STDERR_FILENO) < 0)
        return -1;
    close(fd);

    int null_fd = open("/dev/null", O_RDONLY);
    if (null_fd < 0)
        return -1;
    if (dup2(null_fd, STDIN_FILENO) < 0)
        return -1;
    close(null_fd);
    return 0;
}

static int remove_entry(const char *path, const struct stat *sb, int type,
                        struct FTW *ftw)
{
    (void)sb;
    (void)ftw;
    if (type == FTW_DP)
        return rmdir(path);
    return unlink(path);
}

/* rm -rf <dir>. Missing directory is not an error. */
int sandbox_remove_dir(const char *dir)
{
    struct stat st;
    if (lstat(dir, &st) < 0)
        return errno == ENOENT ? 0 : -1;
    return nftw(dir, remove_entry, 16, FTW_DEPTH | FTW_PHYS);
}
