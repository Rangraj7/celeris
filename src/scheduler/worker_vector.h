#pragma once

#include <stdlib.h>
#include "utils.h"
#include "./worker.h"

typedef struct {
    size_t size;
    size_t capacity;
    Worker* workers;
} WorkerVector;

static inline WorkerVector* new_worker_vector(void) {
    WorkerVector *vec = (WorkerVector*)malloc(sizeof(WorkerVector));
    if (!vec) error("scheduler: malloc error");
    vec->size = 0;
    vec->capacity = 1;
    vec->workers = (Worker*)malloc(sizeof(Worker));
    if (!vec->workers) error("scheduler: malloc error");
    return vec;
}

static inline void push_back(WorkerVector* vec, Worker worker) {
    if (vec->size == vec->capacity) {
        size_t new_cap = vec->capacity * 2;
        Worker *temp = (Worker*)realloc(vec->workers, sizeof(Worker) * new_cap);
        if (!temp) error("scheduler: realloc error");
        vec->workers = temp;
        vec->capacity = new_cap;
    }
    vec->workers[vec->size++] = worker;
}

static inline void free_worker_vector(WorkerVector* vec) {
    for (size_t i = 0; i < vec->size; i++) {
        if (vec->workers[i].sock) {
            worker_sock_close(vec->workers[i].sock);
            worker_sock_release(vec->workers[i].sock);
        }
        worker_cache_clear(&vec->workers[i]);
    }
    free(vec->workers);
    free(vec);
}