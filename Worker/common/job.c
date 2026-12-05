#include "job.h"

const char *job_state_name(job_state_t state)
{
    switch (state) {
    case JOB_WAITING:          return "WAITING";
    case JOB_QUEUED:           return "QUEUED";
    case JOB_RUNNING:          return "RUNNING";
    case JOB_COMPLETED:        return "COMPLETED";
    case JOB_FAILED:           return "FAILED";
    case JOB_CANCELLED:        return "CANCELLED";
    case JOB_LOST:             return "LOST";
    case JOB_FAILED_PERMANENT: return "FAILED_PERMANENT";
    }
    return "UNKNOWN";
}

const char *kill_reason_name(kill_reason_t reason)
{
    switch (reason) {
    case KILL_NONE:     return "none";
    case KILL_TIMEOUT:  return "wall-clock timeout";
    case KILL_MEMORY:   return "memory limit";
    case KILL_CANCEL:   return "cancelled";
    case KILL_PREEMPT:  return "preempted";
    case KILL_MIGRATE:  return "migrated";
    case KILL_SHUTDOWN: return "worker shutdown";
    }
    return "unknown";
}
