#pragma once

#include <pthread.h>
#include <stdio.h>
#include <stdlib.h>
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