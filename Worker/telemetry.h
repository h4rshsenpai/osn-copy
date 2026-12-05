#ifndef WORKER_TELEMETRY_H
#define WORKER_TELEMETRY_H

#include <stdint.h>
#include <sys/resource.h>
#include <sys/types.h>

/*
 * Section 5D: live resource usage of a *running* process.
 * getrusage(RUSAGE_CHILDREN) only covers exited children, so we ask the OS:
 *   macOS: proc_pidinfo(PROC_PIDTASKINFO)
 *   Linux: /proc/<pid>/stat and /proc/<pid>/statm
 */

typedef struct {
    uint64_t rss_kb;
    uint64_t page_faults;
    uint64_t cpu_ms;
} proc_usage_t;

/* Returns 0 on success, -1 if the process is gone or unreadable. */
int telemetry_sample(pid_t pid, proc_usage_t *out);

/* Final numbers for a reaped child, from wait4()'s rusage. */
void telemetry_from_rusage(const struct rusage *ru, proc_usage_t *out);

#endif /* WORKER_TELEMETRY_H */
