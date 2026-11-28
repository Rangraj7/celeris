#pragma once

#include <stdlib.h>
#include "./worker.h"

typedef struct {
    size_t size;
    size_t capacity;
    Worker* workers;
} WorkerVector;

WorkerVector* new_worker_vector() {
    WorkerVector *vec = (WorkerVector*)malloc(sizeof(WorkerVector));
    vec->size = 0;
    vec->capacity = 1;
    vec->workers = (Worker*)malloc(sizeof(Worker));
    return vec;
}

void push_back(WorkerVector* vec, Worker worker) {
    if (vec->size == vec->capacity) {
        vec->capacity *= 2;
        Worker *temp = (Worker*)realloc(vec->workers, sizeof(Worker) * vec->capacity);
        vec->workers = temp;
    }
    vec->workers[vec->size++] = worker;
}

void free_worker_vector(WorkerVector* vec) {
    free(vec->workers);
    free(vec);
}