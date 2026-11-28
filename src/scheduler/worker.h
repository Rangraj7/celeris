#pragma once

typedef enum {
    ALIVE,
    SUSPECTED,
    DEAD,
    DRAINING
} WorkerState;

typedef struct {
    int id;
    int cores;
    int ram;
    int gpu;
    WorkerState state;
} Worker;