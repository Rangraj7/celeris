#pragma once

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
    WorkerState state;
} Worker;