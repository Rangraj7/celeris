#pragma once

#include <pthread.h>
#include <stdlib.h>
#include <time.h>
#include <string.h>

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
    time_t queued_at;
    JobState state;
} Job;

typedef struct {
    pthread_mutex_t mut;
    Job* jobs;
    int size;
    int capacity;
    int max_id;
} JobQueue;

JobQueue* queue;

void init_queue() {
    queue = (JobQueue*)malloc(sizeof(JobQueue));
    queue->size = 0;
    queue->capacity = 1024;
    queue->jobs = (Job*)malloc(queue->capacity * sizeof(Job));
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
    if (queue->size == queue->capacity) {
        pthread_mutex_unlock(&queue->mut);
        return -1;
    }
    queue->jobs[queue->size++] = job;
    pthread_mutex_unlock(&queue->mut);
    return 0;
}

// must hold mutex while calling
Job remove_job_at(int ind) {
    Job res = queue->jobs[ind];
    if (ind < queue->size - 1) {
        memmove(&queue->jobs[ind], &queue->jobs[ind + 1], (queue->size - ind - 1) * sizeof(Job));
    }
    queue->size--;
    return res;
}

int get_priority(Job* job, time_t now) {
    int prio = job->prio - ((now - job->queued_at) / 10);
    return prio < 1 ? 1 : prio;
}