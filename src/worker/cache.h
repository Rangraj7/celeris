#pragma once

#include "../../include/msg.h"
#include <pthread.h>
#include <stddef.h>
#include <stdint.h>
#include <time.h>

#define CACHE_HASH_HEX_LEN 64
#define CACHE_NAME_MAX 128
#define CACHE_MAX_ENTRIES 512

typedef struct {
    char basename[CACHE_NAME_MAX];
    char hash[CACHE_HASH_HEX_LEN + 1];
    char filepath[512];
    uint64_t size_bytes;
    time_t last_used;
    uint64_t lru_seq;
    int active_jobs;
    int in_use;
    int present;
} cache_entry_t;

typedef struct {
    char dir_path[256];
    uint64_t max_bytes;
    uint64_t cur_bytes;
    uint64_t clock;
    cache_entry_t entries[CACHE_MAX_ENTRIES];
    int count;
    int dirty;
    pthread_mutex_t lock;
} worker_cache_t;

int wcache_init(worker_cache_t *c);
void wcache_destroy(worker_cache_t *c);
int wcache_scan_dir(worker_cache_t *c);
int wcache_normalize_hash(const char *text, char out[CACHE_HASH_HEX_LEN + 1]);
int wcache_verify_file(const char *path, const char *hash);
int wcache_copy_binary(const char *source, const char *destination, const char *hash);
int wcache_acquire(worker_cache_t *c, const char *hash, char *out_path, size_t out_len);
void wcache_release(worker_cache_t *c, const char *hash);
void wcache_invalidate(worker_cache_t *c, const char *hash);
int wcache_put_and_acquire(worker_cache_t *c, const char *basename, const char *hash, const char *source, uint64_t size_bytes, char *out_path, size_t out_len, int *did_evict);
int wcache_get_hashes(worker_cache_t *c, char out_hashes[][CACHE_HASH_HEX_LEN + 1], int max_out);
int wcache_needs_sync(worker_cache_t *c);