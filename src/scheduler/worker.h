#pragma once

#include <pthread.h>
#include <stdio.h>

typedef enum {
    ALIVE,
    SUSPECTED,
    DEAD,
    DRAINING
} WorkerState;

typedef struct {
    int id;
    int conn_sock;
    int cores;
    int ram;
    int gpu;
    int free_cores;
    int free_ram;
    int free_gpu;
    int jobs;
    WorkerState state;
    pthread_mutex_t *sock_mut;
} Worker;

void state_to_str(WorkerState state, char* buf) {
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