#pragma once

#include <pthread.h>
#include <stdlib.h>
#include <unistd.h>
#include <sys/socket.h>

typedef struct {
    int fd;
    int closed;
    int refcount;
    pthread_mutex_t mut;
    pthread_mutex_t ref_mut;
} ClientSock;

typedef struct {
    int id;
    char user[256];
    ClientSock *sock;
} Client;

static inline ClientSock* client_sock_create(int fd) {
    ClientSock *cs = (ClientSock*)malloc(sizeof(ClientSock));
    if (!cs) return NULL;
    cs->fd = fd;
    cs->closed = 0;
    cs->refcount = 1;
    pthread_mutex_init(&cs->mut, NULL);
    pthread_mutex_init(&cs->ref_mut, NULL);
    return cs;
}

static inline void client_sock_retain(ClientSock *cs) {
    if (!cs) return;
    pthread_mutex_lock(&cs->ref_mut);
    cs->refcount++;
    pthread_mutex_unlock(&cs->ref_mut);
}

static inline void client_sock_close(ClientSock *cs) {
    if (!cs) return;
    pthread_mutex_lock(&cs->mut);
    if (!cs->closed && cs->fd >= 0) {
        close(cs->fd);
        cs->fd = -1;
        cs->closed = 1;
    }
    pthread_mutex_unlock(&cs->mut);
}

static inline void client_sock_release(ClientSock *cs) {
    if (!cs) return;
    pthread_mutex_lock(&cs->ref_mut);
    int left = --cs->refcount;
    pthread_mutex_unlock(&cs->ref_mut);
    if (left == 0) {
        pthread_mutex_destroy(&cs->ref_mut);
        pthread_mutex_destroy(&cs->mut);
        free(cs);
    }
}