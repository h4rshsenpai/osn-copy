#define _GNU_SOURCE
#include "cache.h"

#include <dirent.h>
#include <errno.h>
#include <fcntl.h>
#include <pthread.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/stat.h>
#include <time.h>
#include <unistd.h>

#include "log.h"

#ifdef __APPLE__
#define ST_MTIME_NS(st) ((unsigned long long)(st).st_mtimespec.tv_sec * 1000000000ULL + \
                         (unsigned long long)(st).st_mtimespec.tv_nsec)
#else
#define ST_MTIME_NS(st) ((unsigned long long)(st).st_mtim.tv_sec * 1000000000ULL + \
                         (unsigned long long)(st).st_mtim.tv_nsec)
#endif

typedef struct {
    int used;                      /* slot in use */
    cache_hash_t hash;
    char name[CACHE_NAME_MAX];     /* original program name */
    char file[CACHE_NAME_MAX + SHA256_HEX_LEN + 2]; /* <name>-<hash> */
    unsigned long long size;
    unsigned long long last_used;  /* ns since epoch; also the file's mtime */
    int refs;                      /* running jobs using it */
} cache_entry_t;

static cache_entry_t g_entries[CACHE_MAX_ENTRIES];
static char g_dir[PATH_MAX];
static unsigned long long g_limit;
static pthread_mutex_t g_lock = PTHREAD_MUTEX_INITIALIZER;

static unsigned long long now_ns(void)
{
    struct timespec ts;
    clock_gettime(CLOCK_REALTIME, &ts);
    return (unsigned long long)ts.tv_sec * 1000000000ULL + (unsigned long long)ts.tv_nsec;
}

static void entry_path(const cache_entry_t *e, char *buf, size_t len)
{
    snprintf(buf, len, "%s/%s", g_dir, e->file);
}

static int is_hex_hash(const char *s)
{
    if (strlen(s) != SHA256_HEX_LEN)
        return 0;
    for (const char *p = s; *p; p++) {
        if (!((*p >= '0' && *p <= '9') || (*p >= 'a' && *p <= 'f')))
            return 0;
    }
    return 1;
}

/* Keeps file-name-safe characters of the program's base name. */
static void clean_name(const char *program_path, char out[CACHE_NAME_MAX])
{
    const char *base = strrchr(program_path, '/');
    base = base ? base + 1 : program_path;
    size_t k = 0;
    for (const char *p = base; *p && k < CACHE_NAME_MAX - 1; p++) {
        char c = *p;
        int ok = (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || (c >= '0' && c <= '9') ||
                 c == '.' || c == '_' || c == '-';
        out[k++] = ok ? c : '_';
    }
    if (k == 0 || (k == 1 && out[0] == '.') || (k == 2 && out[0] == '.' && out[1] == '.'))
        k = (size_t)snprintf(out, CACHE_NAME_MAX, "program");
    out[k] = '\0';
}

static cache_entry_t *find_locked(const char *hash)
{
    for (int i = 0; i < CACHE_MAX_ENTRIES; i++) {
        if (g_entries[i].used && strcmp(g_entries[i].hash, hash) == 0)
            return &g_entries[i];
    }
    return NULL;
}

static cache_entry_t *free_slot_locked(void)
{
    for (int i = 0; i < CACHE_MAX_ENTRIES; i++) {
        if (!g_entries[i].used)
            return &g_entries[i];
    }
    return NULL;
}

static unsigned long long total_locked(void)
{
    unsigned long long total = 0;
    for (int i = 0; i < CACHE_MAX_ENTRIES; i++) {
        if (g_entries[i].used)
            total += g_entries[i].size;
    }
    return total;
}

/* Record "used now" in memory and in the file's mtime, so LRU order survives restarts. */
static void touch_locked(cache_entry_t *e)
{
    char path[PATH_MAX];
    entry_path(e, path, sizeof path);
    e->last_used = now_ns();
    utimensat(AT_FDCWD, path, NULL, 0);
}

/* Deletes LRU programs until the folder fits. `keep` is never evicted. */
static int evict_locked(const cache_entry_t *keep)
{
    int evicted = 0;
    while (total_locked() > g_limit) {
        cache_entry_t *victim = NULL;
        for (int i = 0; i < CACHE_MAX_ENTRIES; i++) {
            cache_entry_t *e = &g_entries[i];
            if (!e->used || e == keep || e->refs > 0)
                continue;
            if (victim == NULL || e->last_used < victim->last_used)
                victim = e;
        }
        if (victim == NULL) {
            log_line(NULL, "Cache is over its %lluMB limit (%lluKB) but every other program "
                           "is in use; nothing evicted",
                     g_limit / (1024 * 1024), total_locked() / 1024);
            break;
        }
        char path[PATH_MAX];
        entry_path(victim, path, sizeof path);
        unlink(path);
        log_line(NULL, "Cache: evicted %s (sha256 %.8s..., %lluKB, least recently used)",
                 victim->name, victim->hash, victim->size / 1024);
        victim->used = 0;
        evicted++;
    }
    return evicted;
}

/* Loads <name>-<hash> files left from an earlier run. */
static void scan_locked(void)
{
    DIR *d = opendir(g_dir);
    if (d == NULL)
        return;

    struct dirent *de;
    while ((de = readdir(d)) != NULL) {
        char path[PATH_MAX];
        int n = snprintf(path, sizeof path, "%s/%s", g_dir, de->d_name);
        if (n < 0 || (size_t)n >= sizeof path)
            continue; /* path too long to open safely */

        if (strstr(de->d_name, ".tmp.") != NULL) { /* interrupted store */
            unlink(path);
            continue;
        }
        const char *dash = strrchr(de->d_name, '-');
        if (dash == NULL || !is_hex_hash(dash + 1))
            continue;
        size_t name_len = (size_t)(dash - de->d_name);
        if (name_len == 0 || name_len >= CACHE_NAME_MAX)
            continue;

        struct stat st;
        if (stat(path, &st) < 0 || !S_ISREG(st.st_mode))
            continue;
        if (find_locked(dash + 1) != NULL) {  /* same content under two names */
            unlink(path);
            continue;
        }
        cache_entry_t *e = free_slot_locked();
        if (e == NULL)
            break;

        memset(e, 0, sizeof *e);
        e->used = 1;
        snprintf(e->hash, sizeof e->hash, "%s", dash + 1);
        memcpy(e->name, de->d_name, name_len);
        e->name[name_len] = '\0';
        n = snprintf(e->file, sizeof e->file, "%s", de->d_name);
        if (n < 0 || (size_t)n >= sizeof e->file) {
            e->used = 0; /* file name too long to record; give the slot back */
            continue;
        }
        e->size = (unsigned long long)st.st_size;
        e->last_used = ST_MTIME_NS(st);
    }
    closedir(d);
}

int cache_init(void)
{
    const char *dir = getenv("OSN_CACHE_DIR");
    if (dir == NULL || dir[0] == '\0')
        dir = CACHE_DEFAULT_DIR;
    if (mkdir(dir, 0755) < 0 && errno != EEXIST) {
        log_line("ERROR", "Cannot create cache folder %s: %s", dir, strerror(errno));
        return -1;
    }
    /* Absolute, because job children chdir() before copying from here. */
    if (realpath(dir, g_dir) == NULL) {
        log_line("ERROR", "Cannot resolve cache folder %s: %s", dir, strerror(errno));
        return -1;
    }

    unsigned long long mb = CACHE_DEFAULT_SIZE_MB;
    const char *lim = getenv("OSN_CACHE_SIZE_MB");
    if (lim != NULL && lim[0] != '\0') {
        char *end;
        unsigned long long v = strtoull(lim, &end, 10);
        if (*end == '\0' && v > 0)
            mb = v;
        else
            log_line(NULL, "WARNING: ignoring invalid OSN_CACHE_SIZE_MB='%s', using %lluMB",
                     lim, mb);
    }
    g_limit = mb * 1024 * 1024;

    pthread_mutex_lock(&g_lock);
    memset(g_entries, 0, sizeof g_entries);
    scan_locked();
    int n = 0;
    for (int i = 0; i < CACHE_MAX_ENTRIES; i++)
        n += g_entries[i].used;
    unsigned long long total = total_locked();
    evict_locked(NULL); /* the limit may have been lowered since last run */
    pthread_mutex_unlock(&g_lock);

    log_line(NULL, "Cache folder %s: %d program(s), %lluKB used, limit %lluMB", g_dir, n,
             total / 1024, mb);
    return 0;
}

const char *cache_dir(void)
{
    return g_dir;
}

unsigned long long cache_limit_bytes(void)
{
    return g_limit;
}

static int write_all(int fd, const void *data, size_t len)
{
    const char *p = data;
    size_t off = 0;
    while (off < len) {
        ssize_t w = write(fd, p + off, len - off);
        if (w < 0) {
            if (errno == EINTR)
                continue;
            return -1;
        }
        off += (size_t)w;
    }
    return 0;
}

int cache_store(const char *program_path, const void *data, size_t len, cache_hash_t hash,
                char path[PATH_MAX], char name[CACHE_NAME_MAX])
{
    sha256_hex(data, len, hash);
    clean_name(program_path, name);

    pthread_mutex_lock(&g_lock);

    cache_entry_t *e = find_locked(hash);
    if (e != NULL) { /* already have this content */
        entry_path(e, path, PATH_MAX);
        if (access(path, F_OK) == 0) {
            snprintf(name, CACHE_NAME_MAX, "%s", e->name);
            touch_locked(e);
            pthread_mutex_unlock(&g_lock);
            return 0;
        }
        e->used = 0; /* file vanished: store it again below */
    }

    e = free_slot_locked();
    if (e == NULL) { /* table full: make room by evicting the oldest idle entry */
        cache_entry_t *victim = NULL;
        for (int i = 0; i < CACHE_MAX_ENTRIES; i++) {
            if (g_entries[i].refs == 0 &&
                (victim == NULL || g_entries[i].last_used < victim->last_used))
                victim = &g_entries[i];
        }
        if (victim == NULL) {
            pthread_mutex_unlock(&g_lock);
            log_line("ERROR", "Cache table is full and every program is in use");
            return -1;
        }
        char vpath[PATH_MAX];
        entry_path(victim, vpath, sizeof vpath);
        unlink(vpath);
        victim->used = 0;
        e = victim;
    }

    memset(e, 0, sizeof *e);
    snprintf(e->hash, sizeof e->hash, "%s", hash);
    snprintf(e->name, sizeof e->name, "%s", name);
    snprintf(e->file, sizeof e->file, "%s-%s", name, hash);
    entry_path(e, path, PATH_MAX);

    /* Write to a temp file and rename(), so a crash never leaves half a binary. */
    char tmp[PATH_MAX + 32];
    snprintf(tmp, sizeof tmp, "%s/.tmp.%d.%s", g_dir, (int)getpid(), hash);
    int fd = open(tmp, O_WRONLY | O_CREAT | O_TRUNC | O_CLOEXEC, 0755);
    if (fd < 0 || write_all(fd, data, len) < 0 || fchmod(fd, 0755) < 0) {
        int saved = errno;
        if (fd >= 0)
            close(fd);
        unlink(tmp);
        pthread_mutex_unlock(&g_lock);
        log_line("ERROR", "Cache: cannot write %s: %s", tmp, strerror(saved));
        return -1;
    }
    close(fd);
    if (rename(tmp, path) < 0) {
        int saved = errno;
        unlink(tmp);
        pthread_mutex_unlock(&g_lock);
        log_line("ERROR", "Cache: cannot store %s: %s", path, strerror(saved));
        return -1;
    }

    e->used = 1;
    e->size = len;
    touch_locked(e);
    log_line(NULL, "Cache: stored %s (%zu bytes, sha256 %.8s...)", name, len, hash);

    int evicted = evict_locked(e);
    pthread_mutex_unlock(&g_lock);
    return evicted;
}

int cache_lookup(const char *hash, char path[PATH_MAX], char name[CACHE_NAME_MAX])
{
    int rc = -1;
    pthread_mutex_lock(&g_lock);
    cache_entry_t *e = find_locked(hash);
    if (e != NULL) {
        entry_path(e, path, PATH_MAX);
        if (access(path, R_OK) == 0) {
            snprintf(name, CACHE_NAME_MAX, "%s", e->name);
            rc = 0;
        } else {
            log_line(NULL, "Cache: %s (sha256 %.8s...) has disappeared from %s", e->name, hash,
                     g_dir);
            e->used = 0;
        }
    }
    pthread_mutex_unlock(&g_lock);
    return rc;
}

void cache_acquire(const char *hash)
{
    pthread_mutex_lock(&g_lock);
    cache_entry_t *e = find_locked(hash);
    if (e != NULL) {
        e->refs++;
        touch_locked(e);
    }
    pthread_mutex_unlock(&g_lock);
}

void cache_release(const char *hash)
{
    pthread_mutex_lock(&g_lock);
    cache_entry_t *e = find_locked(hash);
    if (e != NULL && e->refs > 0)
        e->refs--;
    pthread_mutex_unlock(&g_lock);
}

int cache_list(cache_hash_t *out, int max)
{
    int n = 0;
    pthread_mutex_lock(&g_lock);
    for (int i = 0; i < CACHE_MAX_ENTRIES && n < max; i++) {
        if (g_entries[i].used)
            snprintf(out[n++], sizeof(cache_hash_t), "%s", g_entries[i].hash);
    }
    pthread_mutex_unlock(&g_lock);
    return n;
}
