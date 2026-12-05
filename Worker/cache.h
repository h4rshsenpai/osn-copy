#ifndef WORKER_CACHE_H
#define WORKER_CACHE_H

#include <limits.h>
#include <stddef.h>

#include "sha256.h"

/*
 * Section 13: executable cache.
 *
 * Programs are stored in a cache folder (OSN_CACHE_DIR, default ./cache) as
 * <name>-<sha256>. The folder is capped at OSN_CACHE_SIZE_MB (default 512):
 * when a new program pushes it over, least recently used programs are deleted.
 * A program is "used" when a job starts from it. The program just stored and
 * any program a running job is using are never evicted.
 *
 * Thread-safe: jobs finish on the job runner's monitor thread.
 */

#define CACHE_DEFAULT_DIR "cache"
#define CACHE_DEFAULT_SIZE_MB 512
#define CACHE_MAX_ENTRIES 256
#define CACHE_NAME_MAX 128

typedef char cache_hash_t[SHA256_HEX_LEN + 1];

/* Creates/scans the folder. 0, or -1 if it can't be created. */
int cache_init(void);

const char *cache_dir(void);
unsigned long long cache_limit_bytes(void);

/*
 * Stores a received program and evicts LRU entries if the folder is now over
 * the limit. Fills hash/path/name of the stored copy. Returns the number of
 * programs evicted (>= 0), or -1 on error.
 */
int cache_store(const char *program_path, const void *data, size_t len, cache_hash_t hash,
                char path[PATH_MAX], char name[CACHE_NAME_MAX]);

/*
 * Finds a program by hash. 0 if its file is still there (fills path/name),
 * -1 if unknown or the file has disappeared (the entry is then forgotten).
 */
int cache_lookup(const char *hash, char path[PATH_MAX], char name[CACHE_NAME_MAX]);

/* A job starts from / stops using this program (LRU + eviction pinning). */
void cache_acquire(const char *hash);
void cache_release(const char *hash);

/* Hashes currently cached, for telling the scheduler. Returns the count. */
int cache_list(cache_hash_t *out, int max);

#endif /* WORKER_CACHE_H */
