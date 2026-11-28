#pragma once

#include <pthread.h>
#include <stdlib.h>

typedef enum {
    WAITING,
    QUEUED,
    RUNNING,
    COMPLETED,
    FAILED,
    CANCELLED,
    LOST,
    FAILED_PERMANENT,
    INVALID
} JobState;

typedef struct {
    JobState state;
} Job;

typedef struct {
    pthread_mutex_t mut;
    Job* jobs;
    int head;
    int tail;
    int size;
} JobQueue;

JobQueue* queue;

void init_queue() {
    queue = (JobQueue*)malloc(sizeof(JobQueue));
    queue->head = 0;
    queue->tail = 0;
    queue->size = 1024;
    queue->jobs = (Job*)malloc(queue->size * sizeof(Job));
}

// 0 - successful add
// -1 - queue full
int add_job(Job job) {
    pthread_mutex_lock(&queue->mut);
    if ((queue->tail - queue->head + queue->size) % queue->size == queue->size) {
        pthread_mutex_unlock(&queue->mut);
        return -1;
    }
    queue->jobs[queue->tail] = job;
    queue->tail = (queue->tail + 1) % queue->size;
    pthread_mutex_unlock(&queue->mut);
    return 0;
}

// {.state = INVALID} on empty queue
Job fetch_job() {
    pthread_mutex_lock(&queue->mut);
    if (queue->head == queue->tail) {
        pthread_mutex_unlock(&queue->mut);
        return {INVALID};
    }
    Job res = queue->jobs[queue->head];
    queue->head = (queue->head + 1) % queue->size;
    pthread_mutex_unlock(&queue->mut);
    return res;
}