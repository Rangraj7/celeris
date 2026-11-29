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
    int job_id;
    char bin[1024];
    int cores, ram, time, prio, gpu;
    char user[256];
    JobState state;
} Job;

typedef struct {
    pthread_mutex_t mut;
    Job* jobs;
    int head;
    int tail;
    int size;
    int max_id;
} JobQueue;

JobQueue* queue;

void init_queue() {
    queue = (JobQueue*)malloc(sizeof(JobQueue));
    queue->head = 0;
    queue->tail = 0;
    queue->size = 1024;
    queue->jobs = (Job*)malloc(queue->size * sizeof(Job));
    queue->max_id = 0;
    pthread_mutex_init(&queue->mut, NULL);
}

int get_next_job_id() {
    int id;
    pthread_mutex_lock(&queue->mut);
    id = ++queue->max_id;
    pthread_mutex_unlock(&queue->mut);
    return id;
}

// 0 - successful add
// -1 - queue full
int add_job(Job job) {
    pthread_mutex_lock(&queue->mut);
    if ((queue->tail + 1) % queue->size == queue->head) {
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
        Job tmp = {.state = INVALID};
        return tmp;
    }
    Job res = queue->jobs[queue->head];
    queue->head = (queue->head + 1) % queue->size;
    pthread_mutex_unlock(&queue->mut);
    return res;
}

Job peek_job() {
    pthread_mutex_lock(&queue->mut);
    if (queue->head == queue->tail) {
        pthread_mutex_unlock(&queue->mut);
        Job tmp = {.state = INVALID};
        return tmp;
    }
    Job res = queue->jobs[queue->head];
    pthread_mutex_unlock(&queue->mut);
    return res;
}