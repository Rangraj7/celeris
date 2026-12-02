#pragma once

#include <pthread.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>
#include <sys/socket.h>

typedef enum {
    ALIVE,
    SUSPECTED,
    DEAD,
    DRAINING
} WorkerState;

typedef struct {
    int fd;
    int closed;
    int refcount;
    pthread_mutex_t mut;
    pthread_mutex_t ref_mut;
} WorkerSock;

typedef struct {
    int id;
    int cores;
    int ram;
    int gpu;
    int free_cores;
    int free_ram;
    int free_gpu;
    int jobs;
    double cpu_load;
    int missed_heartbeats;
    double last_heartbeat;
    WorkerState state;
    WorkerSock *sock;
    char **cached_hashes;
    size_t cache_count;
    size_t cache_cap;
} Worker;

static inline WorkerSock* worker_sock_create(int fd) {
    WorkerSock *ws = (WorkerSock*)malloc(sizeof(WorkerSock));
    if (!ws) return NULL;
    ws->fd = fd;
    ws->closed = 0;
    ws->refcount = 1;
    pthread_mutex_init(&ws->mut, NULL);
    pthread_mutex_init(&ws->ref_mut, NULL);
    return ws;
}

static inline void worker_sock_retain(WorkerSock *ws) {
    if (!ws) return;
    pthread_mutex_lock(&ws->ref_mut);
    ws->refcount++;
    pthread_mutex_unlock(&ws->ref_mut);
}

static inline void worker_sock_shutdown(WorkerSock *ws) {
    if (!ws) return;
    pthread_mutex_lock(&ws->mut);
    if (!ws->closed && ws->fd >= 0) {
        shutdown(ws->fd, SHUT_RDWR);
    }
    pthread_mutex_unlock(&ws->mut);
}

static inline void worker_sock_close(WorkerSock *ws) {
    if (!ws) return;
    pthread_mutex_lock(&ws->mut);
    if (!ws->closed && ws->fd >= 0) {
        close(ws->fd);
        ws->fd = -1;
        ws->closed = 1;
    }
    pthread_mutex_unlock(&ws->mut);
}

static inline void worker_sock_release(WorkerSock *ws) {
    if (!ws) return;
    pthread_mutex_lock(&ws->ref_mut);
    int left = --ws->refcount;
    pthread_mutex_unlock(&ws->ref_mut);
    if (left == 0) {
        pthread_mutex_destroy(&ws->ref_mut);
        pthread_mutex_destroy(&ws->mut);
        free(ws);
    }
}

static inline int worker_has_hash(const Worker *w, const char *hash) {
    if (!w || !hash || hash[0] == '\0') return 0;
    for (size_t i = 0; i < w->cache_count; i++) {
        if (!strcmp(w->cached_hashes[i], hash)) return 1;
    }
    return 0;
}

static inline void worker_cache_add(Worker *w, const char *hash) {
    if (!w || !hash || hash[0] == '\0') return;
    if (worker_has_hash(w, hash)) return;
    if (w->cache_count == w->cache_cap) {
        size_t new_cap = (w->cache_cap == 0) ? 8 : (w->cache_cap * 2);
        char **tmp = (char **)realloc(w->cached_hashes, new_cap * sizeof(char *));
        if (!tmp) return;
        w->cached_hashes = tmp;
        w->cache_cap = new_cap;
    }
    size_t len = strlen(hash) + 1;
    char *copy = (char *)malloc(len);
    if (!copy) return;
    memcpy(copy, hash, len);
    w->cached_hashes[w->cache_count++] = copy;
}

static inline void worker_cache_remove(Worker *w, const char *hash) {
    if (!w || !hash || hash[0] == '\0') return;
    for (size_t i = 0; i < w->cache_count; i++) {
        if (!strcmp(w->cached_hashes[i], hash)) {
            free(w->cached_hashes[i]);
            w->cached_hashes[i] = w->cached_hashes[--w->cache_count];
            return;
        }
    }
}

static inline void worker_cache_clear(Worker *w) {
    if (!w) return;
    for (size_t i = 0; i < w->cache_count; i++) {
        free(w->cached_hashes[i]);
    }
    free(w->cached_hashes);
    w->cached_hashes = NULL;
    w->cache_count = 0;
    w->cache_cap = 0;
}

static inline void worker_cache_replace(Worker *w, char **hashes, size_t count) {
    worker_cache_clear(w);
    if (!hashes || count == 0) return;
    w->cached_hashes = hashes;
    w->cache_count = count;
    w->cache_cap = count;
}

static inline void state_to_str(WorkerState state, char* buf) {
    if (state == ALIVE) {
        sprintf(buf, "ALIVE");
    } else if (state == SUSPECTED) {
        sprintf(buf, "SUSPECTED");
    } else if (state == DEAD) {
        sprintf(buf, "DEAD");
    } else {
        sprintf(buf, "DRAINING");
    }
}