#include "diagnosis.h"

#include <signal.h>
#include <stdio.h>
#include <string.h>
#include <sys/wait.h>

#include "sandbox.h"

const char *signal_description(int sig)
{
    switch (sig) {
    case SIGSEGV: return "SIGSEGV - Segmentation Fault";
    case SIGFPE:  return "SIGFPE - Floating Point Exception";
    case SIGABRT: return "SIGABRT - Aborted";
    case SIGBUS:  return "SIGBUS - Bus Error";
    case SIGILL:  return "SIGILL - Illegal Instruction";
    case SIGKILL: return "SIGKILL - Killed";
    case SIGTERM: return "SIGTERM - Terminated";
    case SIGINT:  return "SIGINT - Interrupted";
    case SIGHUP:  return "SIGHUP - Hangup";
    case SIGPIPE: return "SIGPIPE - Broken Pipe";
    case SIGXCPU: return "SIGXCPU - CPU Time Limit Exceeded";
    case SIGXFSZ: return "SIGXFSZ - File Size Limit Exceeded";
    case SIGTRAP: return "SIGTRAP - Trace/Breakpoint Trap";
    case SIGSYS:  return "SIGSYS - Bad System Call";
    }
    return "Unknown Signal";
}

static const char *exit_code_description(int code)
{
    switch (code) {
    case 1:   return " (general error)";
    case 2:   return " (misuse of command / bad arguments)";
    case 126: return " (permission denied / not executable)";
    case 127: return " (command not found)";
    }
    return "";
}

static job_state_t diagnose_kill(const exit_info_t *in, char *buf, size_t len)
{
    switch (in->kill_reason) {
    case KILL_TIMEOUT:
        snprintf(buf, len, "Wall-clock timeout exceeded (%ds limit)", in->time_limit_sec);
        return JOB_FAILED;
    case KILL_MEMORY:
        snprintf(buf, len, "Memory limit exceeded (%lluMB resident, %dMB limit)",
                 (unsigned long long)(in->rss_at_kill_kb / 1024), in->ram_limit_mb);
        return JOB_FAILED;
    case KILL_CANCEL:
        snprintf(buf, len, "SIGKILL sent on cancel request");
        return JOB_CANCELLED;
    case KILL_PREEMPT:
        snprintf(buf, len, "Preempted to make room for a priority 1 job");
        return JOB_QUEUED;
    case KILL_MIGRATE:
        snprintf(buf, len, "Stopped for migration");
        return JOB_QUEUED;
    case KILL_SHUTDOWN:
        snprintf(buf, len, "Killed because the worker is shutting down / lost the scheduler");
        return JOB_FAILED;
    case KILL_NONE:
        break;
    }
    return JOB_FAILED;
}

job_state_t diagnose_exit(const exit_info_t *in, char *buf, size_t len)
{
    int st = in->wait_status;

    /* 1. The worker killed it: it already knows why. */
    if (in->kill_reason != KILL_NONE)
        return diagnose_kill(in, buf, len);

    /* 2. The child never got as far as execvp(). */
    if (in->setup_stage != STAGE_NONE && in->setup_stage != STAGE_EXEC) {
        snprintf(buf, len, "Job setup failed while %s: %s",
                 setup_stage_name((setup_stage_t)in->setup_stage),
                 strerror(in->setup_errno));
        return JOB_FAILED;
    }

    /* 3. Normal exit. */
    if (WIFEXITED(st)) {
        int code = WEXITSTATUS(st);
        if (code == 0) {
            snprintf(buf, len, "Completed successfully (exit code 0)");
            return JOB_COMPLETED;
        }
        snprintf(buf, len, "Exited with code %d%s", code, exit_code_description(code));
        return JOB_FAILED;
    }

    /* 4. Killed by a signal it did not get from us. */
    if (WIFSIGNALED(st)) {
        int sig = WTERMSIG(st);
        int over_cpu = in->time_limit_sec > 0 &&
                       in->cpu_ms + 50 >= (uint64_t)in->time_limit_sec * 1000;

        /* RLIMIT_CPU: SIGXCPU at the soft limit, SIGKILL at the hard one. */
        if (sig == SIGXCPU || (sig == SIGKILL && over_cpu)) {
            snprintf(buf, len, "Wall-clock timeout exceeded (%ds limit)", in->time_limit_sec);
            return JOB_FAILED;
        }
        snprintf(buf, len, "Terminated by signal %d (%s)", sig, signal_description(sig));
        return JOB_FAILED;
    }

    snprintf(buf, len, "Unknown termination (status 0x%x)", st);
    return JOB_FAILED;
}
