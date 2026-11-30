#pragma once

#include <pthread.h>
#include <stdlib.h>
#include <time.h>
#include <string.h>
#include "utils.h"

#define JOB_QUEUE_LIMIT 1024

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

extern JobQueue* queue;

static inline void init_queue(void) {
    queue = (JobQueue*)malloc(sizeof(JobQueue));
    if (!queue) error("scheduler: malloc error");
    queue->size = 0;
    queue->capacity = JOB_QUEUE_LIMIT;
    queue->jobs = (Job*)malloc((size_t)queue->capacity * sizeof(Job));
    if (!queue->jobs) error("scheduler: malloc error");
    queue->max_id = 0;
    pthread_mutex_init(&queue->mut, NULL);
}

// Returns 0 on success, -1 if queue is full.
static inline int add_job(Job *job) {
    pthread_mutex_lock(&queue->mut);
    if (queue->size >= JOB_QUEUE_LIMIT) {
        pthread_mutex_unlock(&queue->mut);
        return -1;
    }
    if (queue->size == queue->capacity) {
        int new_cap = queue->capacity * 2;
        Job *tmp = (Job*)realloc(queue->jobs, (size_t)new_cap * sizeof(Job));
        if (!tmp) {
            pthread_mutex_unlock(&queue->mut);
            error("scheduler: realloc error");
        }
        queue->jobs = tmp;
        queue->capacity = new_cap;
    }
    job->job_id = ++queue->max_id;
    queue->jobs[queue->size++] = *job;
    pthread_mutex_unlock(&queue->mut);
    return 0;
}

static inline void requeue_job(Job job) {
    pthread_mutex_lock(&queue->mut);
    if (queue->size == queue->capacity) {
        int new_cap = queue->capacity * 2;
        Job *tmp = (Job*)realloc(queue->jobs, (size_t)new_cap * sizeof(Job));
        if (!tmp) {
            pthread_mutex_unlock(&queue->mut);
            error("scheduler: realloc error");
        }
        queue->jobs = tmp;
        queue->capacity = new_cap;
    }
    int pos = queue->size;
    while (pos > 0 && queue->jobs[pos - 1].job_id > job.job_id) {
        pos--;
    }
    if (pos < queue->size) {
        memmove(&queue->jobs[pos + 1], &queue->jobs[pos], (size_t)(queue->size - pos) * sizeof(Job));
    }
    queue->jobs[pos] = job;
    queue->size++;
    pthread_mutex_unlock(&queue->mut);
}

// Must hold queue->mut while calling.
static inline Job remove_job_at(int ind) {
    Job res = queue->jobs[ind];
    if (ind < queue->size - 1) {
        memmove(&queue->jobs[ind], &queue->jobs[ind + 1], (size_t)(queue->size - ind - 1) * sizeof(Job));
    }
    queue->size--;
    return res;
}

static inline int get_priority(Job* job, time_t now) {
    int prio = job->prio - (int)((now - job->queued_at) / 10);
    return prio < 1 ? 1 : prio;
}