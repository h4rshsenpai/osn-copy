#define _POSIX_C_SOURCE 200809L // localtime_r under -std=c23 on glibc
#include "log.h"

#include <pthread.h>
#include <stdarg.h>
#include <stdio.h>
#include <time.h>

static pthread_mutex_t g_log_lock = PTHREAD_MUTEX_INITIALIZER;
static char g_component[64] = "WORKER";

void log_set_component(const char *name)
{
    pthread_mutex_lock(&g_log_lock);
    snprintf(g_component, sizeof g_component, "%s", name);
    pthread_mutex_unlock(&g_log_lock);
}

void log_line(const char *tag, const char *fmt, ...)
{
    char msg[1024];
    va_list ap;

    va_start(ap, fmt);
    vsnprintf(msg, sizeof msg, fmt, ap);
    va_end(ap);

    time_t now = time(NULL);
    struct tm tm;
    localtime_r(&now, &tm);

    pthread_mutex_lock(&g_log_lock);
    printf("[%02d:%02d:%02d] [%s] %s\n", tm.tm_hour, tm.tm_min, tm.tm_sec,
           tag ? tag : g_component, msg);
    fflush(stdout);
    pthread_mutex_unlock(&g_log_lock);
}
