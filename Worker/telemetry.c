#include "telemetry.h"

#include <stdio.h>
#include <string.h>
#include <unistd.h>

#ifdef __APPLE__
#include <libproc.h>
#include <mach/mach_time.h>

int telemetry_sample(pid_t pid, proc_usage_t *out)
{
    struct proc_taskinfo ti;
    int n = proc_pidinfo(pid, PROC_PIDTASKINFO, 0, &ti, sizeof ti);
    if (n != (int)sizeof ti)
        return -1;

    /* pti_total_* are Mach absolute time units (not ns on Apple Silicon). */
    static mach_timebase_info_data_t tb;
    if (tb.denom == 0)
        mach_timebase_info(&tb);
    uint64_t ns = (ti.pti_total_user + ti.pti_total_system) * tb.numer / tb.denom;

    out->rss_kb = ti.pti_resident_size / 1024;
    out->page_faults = (uint64_t)ti.pti_faults;
    out->cpu_ms = ns / 1000000;
    return 0;
}

#else /* Linux */

int telemetry_sample(pid_t pid, proc_usage_t *out)
{
    char path[64];
    char buf[1024];

    /* /proc/<pid>/stat: fields after "(comm)" start at field 3 (state). */
    snprintf(path, sizeof path, "/proc/%d/stat", (int)pid);
    FILE *f = fopen(path, "r");
    if (f == NULL)
        return -1;
    size_t len = fread(buf, 1, sizeof buf - 1, f);
    fclose(f);
    buf[len] = '\0';

    char *p = strrchr(buf, ')'); /* comm may contain spaces or ')' */
    if (p == NULL)
        return -1;

    unsigned long long minflt, majflt, utime, stime;
    /*            state ppid pgrp sess tty tpgid flags minflt cminflt majflt cmajflt utime stime */
    if (sscanf(p + 2, "%*c %*d %*d %*d %*d %*d %*u %llu %*u %llu %*u %llu %llu",
               &minflt, &majflt, &utime, &stime) != 4)
        return -1;

    /* /proc/<pid>/statm: size resident shared ... (in pages) */
    snprintf(path, sizeof path, "/proc/%d/statm", (int)pid);
    f = fopen(path, "r");
    if (f == NULL)
        return -1;
    unsigned long long size_pages, rss_pages;
    int ok = fscanf(f, "%llu %llu", &size_pages, &rss_pages) == 2;
    fclose(f);
    if (!ok)
        return -1;

    long ticks = sysconf(_SC_CLK_TCK);
    long page = sysconf(_SC_PAGESIZE);

    out->rss_kb = rss_pages * (unsigned long long)page / 1024;
    out->page_faults = minflt + majflt;
    out->cpu_ms = (utime + stime) * 1000ULL / (unsigned long long)ticks;
    return 0;
}

#endif

void telemetry_from_rusage(const struct rusage *ru, proc_usage_t *out)
{
#ifdef __APPLE__
    out->rss_kb = (uint64_t)ru->ru_maxrss / 1024; /* bytes on macOS */
#else
    out->rss_kb = (uint64_t)ru->ru_maxrss;        /* kilobytes on Linux */
#endif
    out->page_faults = (uint64_t)(ru->ru_minflt + ru->ru_majflt);
    out->cpu_ms = (uint64_t)(ru->ru_utime.tv_sec + ru->ru_stime.tv_sec) * 1000 +
                  (uint64_t)(ru->ru_utime.tv_usec + ru->ru_stime.tv_usec) / 1000;
}
