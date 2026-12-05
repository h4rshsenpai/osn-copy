/*
 * jobctl: a local test harness for the worker's job runner (Section 5).
 *
 * It plays the scheduler's role on one machine, with no networking, so the
 * job-running code can be tested before the scheduler exists. The real
 * worker will call exactly the same job_runner_*() functions.
 *
 *   run <id> -ram <MB> -time <sec> [-cores n] [-gpu n] [-prio p] [-nocopy] <program> [args...]
 *   cancel <id>
 *   status <id>
 *   jobs
 *   wait            (until no jobs are running)
 *   sleep <sec>
 *   help | quit
 */
#define _GNU_SOURCE
#include <pthread.h>
#include <signal.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>

#include "job.h"
#include "job_runner.h"
#include "log.h"

#define MAX_RESULTS 256

/* Finished jobs, kept so `status` can show peak RAM afterwards. */
static job_result_t g_results[MAX_RESULTS];
static int g_result_ram[MAX_RESULTS];
static int g_n_results = 0;
static pthread_mutex_t g_results_lock = PTHREAD_MUTEX_INITIALIZER;

/* Limits of jobs we started, by id, for status output. */
static int g_ram_limit[100000];

/* Per-job "are we at the start of a line" for prefixing output. */
static unsigned char g_mid_line[100000];

static int valid_id(int id) { return id > 0 && id < 100000; }

static void on_output(int job_id, const char *data, size_t len, void *ctx)
{
    (void)ctx;
    flockfile(stdout);
    for (size_t i = 0; i < len; i++) {
        if (!g_mid_line[job_id])
            printf("  [Job %d output] ", job_id);
        putchar(data[i]);
        g_mid_line[job_id] = data[i] != '\n';
    }
    fflush(stdout);
    funlockfile(stdout);
}

static void on_finished(const job_result_t *res, void *ctx)
{
    (void)ctx;
    if (valid_id(res->job_id) && g_mid_line[res->job_id]) {
        putchar('\n');
        g_mid_line[res->job_id] = 0;
    }

    pthread_mutex_lock(&g_results_lock);
    int slot = g_n_results < MAX_RESULTS ? g_n_results++ : MAX_RESULTS - 1;
    g_results[slot] = *res;
    g_result_ram[slot] = valid_id(res->job_id) ? g_ram_limit[res->job_id] : 0;
    pthread_mutex_unlock(&g_results_lock);

    /* What the scheduler would push to the client as an [Event]. */
    if (res->state == JOB_COMPLETED)
        printf("[Event] Job %d COMPLETED successfully.\n", res->job_id);
    else if (res->state == JOB_CANCELLED)
        printf("[Event] Job %d RUNNING -> CANCELLED. %s.\n", res->job_id, res->diagnosis);
    else if (res->state == JOB_QUEUED)
        printf("[Event] Job %d moved back to QUEUED. %s.\n", res->job_id, res->diagnosis);
    else
        printf("[Event] Job %d FAILED. Reason: %s.\n", res->job_id, res->diagnosis);
    fflush(stdout);
}

static void print_mb(const char *label, uint64_t kb, int limit_mb)
{
    printf(" - %s: %.1fMB / %dMB Limit\n", label, kb / 1024.0, limit_mb);
}

static void cmd_status(int id)
{
    job_telemetry_t t;
    if (job_runner_get_telemetry(id, &t) == 0) {
        printf("Job %d [RUNNING] (pid %d)\n", id, (int)t.pid);
        print_mb("Current RAM", t.rss_kb, t.ram_limit_mb);
        printf(" - Peak RAM: %.1fMB\n", t.peak_rss_kb / 1024.0);
        printf(" - Page Faults: %llu\n", (unsigned long long)t.page_faults);
        printf(" - CPU Time: %.1fs\n", t.cpu_ms / 1000.0);
        return;
    }

    pthread_mutex_lock(&g_results_lock);
    for (int i = g_n_results - 1; i >= 0; i--) {
        if (g_results[i].job_id == id) {
            job_result_t *r = &g_results[i];
            printf("Job %d [%s]\n", id, job_state_name(r->state));
            print_mb("Peak RAM", r->peak_rss_kb, g_result_ram[i]);
            printf(" - Page Faults: %llu\n", (unsigned long long)r->page_faults);
            printf(" - CPU Time: %.1fs\n", r->cpu_ms / 1000.0);
            printf(" - Wall Time: %.1fs\n", r->wall_ms / 1000.0);
            printf(" - Diagnosis: %s\n", r->diagnosis);
            pthread_mutex_unlock(&g_results_lock);
            return;
        }
    }
    pthread_mutex_unlock(&g_results_lock);
    printf("Job %d: unknown\n", id);
}

static void cmd_jobs(void)
{
    job_telemetry_t t[MAX_RUNNING_JOBS];
    int n = job_runner_snapshot(t, MAX_RUNNING_JOBS);
    printf("%d running job(s)\n", n);
    for (int i = 0; i < n; i++)
        printf("  Job %d pid %d RAM %.1fMB CPU %.1fs\n", t[i].job_id, (int)t[i].pid,
               t[i].rss_kb / 1024.0, t[i].cpu_ms / 1000.0);
}

static int parse_int(const char *s, int *out)
{
    char *end;
    long v = strtol(s, &end, 10);
    if (s[0] == '\0' || *end != '\0')
        return -1;
    *out = (int)v;
    return 0;
}

static void cmd_run(char *rest)
{
    job_spec_t spec;
    memset(&spec, 0, sizeof spec);
    spec.prio = 2;
    spec.cores = 1;
    int nocopy = 0, have_ram = 0, have_time = 0;

    char *tok = strtok(rest, " \t");
    if (tok == NULL || parse_int(tok, &spec.job_id) < 0 || !valid_id(spec.job_id)) {
        printf("usage: run <id> -ram <MB> -time <sec> [-nocopy] <program> [args...]\n");
        return;
    }

    while ((tok = strtok(NULL, " \t")) != NULL) {
        int *target = NULL;
        if (strcmp(tok, "-ram") == 0)        { target = &spec.ram_mb; have_ram = 1; }
        else if (strcmp(tok, "-time") == 0)  { target = &spec.time_sec; have_time = 1; }
        else if (strcmp(tok, "-cores") == 0) target = &spec.cores;
        else if (strcmp(tok, "-gpu") == 0)   target = &spec.gpus;
        else if (strcmp(tok, "-prio") == 0)  target = &spec.prio;
        else if (strcmp(tok, "-nocopy") == 0) { nocopy = 1; continue; }
        else break; /* first non-flag is the program */

        char *val = strtok(NULL, " \t");
        if (val == NULL || parse_int(val, target) < 0) {
            printf("bad value for %s\n", tok);
            return;
        }
    }

    if (tok == NULL || !have_ram || !have_time) {
        printf("usage: run <id> -ram <MB> -time <sec> [-nocopy] <program> [args...]\n");
        return;
    }
    snprintf(spec.program, sizeof spec.program, "%s", tok);

    /* Remaining tokens are the program's arguments. */
    char *arg;
    while ((arg = strtok(NULL, " \t")) != NULL) {
        size_t used = strlen(spec.args);
        snprintf(spec.args + used, sizeof spec.args - used, "%s%s", used ? " " : "", arg);
    }

    /* A path means "a transferred file"; a bare name is a PATH command. */
    spec.copy_binary = !nocopy && strchr(spec.program, '/') != NULL;
    g_ram_limit[spec.job_id] = spec.ram_mb;
    g_mid_line[spec.job_id] = 0;

    if (job_runner_start(&spec) < 0)
        printf("Job %d could not be started\n", spec.job_id);
}

static void help(void)
{
    printf("commands:\n"
           "  run <id> -ram <MB> -time <sec> [-cores n] [-gpu n] [-prio p] [-nocopy] <program> [args...]\n"
           "  cancel <id>\n"
           "  status <id>\n"
           "  jobs\n"
           "  wait          wait until no jobs are running\n"
           "  sleep <sec>\n"
           "  quit\n");
}

int main(void)
{
    signal(SIGPIPE, SIG_IGN);
    log_set_component("WORKER");

    job_callbacks_t cb = { .on_output = on_output, .on_finished = on_finished, .ctx = NULL };
    if (job_runner_init(&cb) < 0)
        return 1;

    int interactive = isatty(STDIN_FILENO);
    char line[2048];

    for (;;) {
        if (interactive) {
            printf("jobctl> ");
            fflush(stdout);
        }
        if (fgets(line, sizeof line, stdin) == NULL)
            break;
        line[strcspn(line, "\n")] = '\0';

        /* `rest` = everything after the command word (an untouched copy). */
        char rest[sizeof line];
        const char *p = line + strspn(line, " \t");
        snprintf(rest, sizeof rest, "%s", p + strcspn(p, " \t"));

        char *cmd = strtok(line, " \t");
        if (cmd == NULL || cmd[0] == '#')
            continue;

        int id;
        if (strcmp(cmd, "run") == 0) {
            cmd_run(rest);
        } else if (strcmp(cmd, "cancel") == 0) {
            char *a = strtok(NULL, " \t");
            if (a == NULL || parse_int(a, &id) < 0)
                printf("usage: cancel <id>\n");
            else if (job_runner_kill(id, KILL_CANCEL) < 0)
                printf("Job %d is not running\n", id);
        } else if (strcmp(cmd, "status") == 0) {
            char *a = strtok(NULL, " \t");
            if (a == NULL || parse_int(a, &id) < 0)
                printf("usage: status <id>\n");
            else
                cmd_status(id);
        } else if (strcmp(cmd, "jobs") == 0) {
            cmd_jobs();
        } else if (strcmp(cmd, "wait") == 0) {
            while (job_runner_active_count() > 0)
                usleep(100 * 1000);
        } else if (strcmp(cmd, "sleep") == 0) {
            char *a = strtok(NULL, " \t");
            double s = a ? atof(a) : 1.0;
            usleep((useconds_t)(s * 1000000));
        } else if (strcmp(cmd, "help") == 0) {
            help();
        } else if (strcmp(cmd, "quit") == 0 || strcmp(cmd, "exit") == 0) {
            break;
        } else {
            printf("unknown command '%s' (try help)\n", cmd);
        }
    }

    job_runner_shutdown();
    return 0;
}
