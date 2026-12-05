#ifndef COMMON_LOG_H
#define COMMON_LOG_H

/*
 * Central logging (Section 7). Every state change goes through log_line(),
 * which prefixes a [HH:MM:SS] timestamp and a component tag.
 *
 *   log_line(NULL, "Job %d ASSIGNED, forking...", id);
 *       -> [14:03:22] [WORKER 1002] Job 2 ASSIGNED, forking...
 *   log_line("ERROR", "Job %d Failed. Diagnosis: %s.", id, why);
 *       -> [14:03:25] [ERROR] Job 2 Failed. Diagnosis: ...
 */

/* Set the default tag, e.g. "SCHEDULER", "WORKER" or "WORKER 1001". */
void log_set_component(const char *name);

/* tag == NULL uses the component set above. Thread-safe. */
void log_line(const char *tag, const char *fmt, ...)
    __attribute__((format(printf, 2, 3)));

#endif /* COMMON_LOG_H */
