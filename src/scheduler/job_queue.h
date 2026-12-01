#pragma once

#include <pthread.h>
#include <stdlib.h>
#include <string.h>
#include "utils.h"
#include "./job_table.h"

#define JOB_QUEUE_LIMIT 1024

typedef struct {
    pthread_mutex_t mut;
    int *job_ids;
    int size;
    int capacity;
} JobQueue;

extern JobQueue *queue;

static inline void init_queue(void) {
    queue = (JobQueue *)malloc(sizeof(JobQueue));
    if (!queue) error("scheduler: malloc error");
    queue->size = 0;
    queue->capacity = JOB_QUEUE_LIMIT;
    queue->job_ids = (int *)malloc((size_t)queue->capacity * sizeof(int));
    if (!queue->job_ids) error("scheduler: malloc error");
    pthread_mutex_init(&queue->mut, NULL);
}

// Returns 0 on success (writing assigned id to *out_job_id), -1 if queue is full.
static inline int submit_queued_job(const Job *tmpl, int *out_job_id) {
    pthread_mutex_lock(&queue->mut);
    if (queue->size >= JOB_QUEUE_LIMIT) {
        pthread_mutex_unlock(&queue->mut);
        return -1;
    }
    if (queue->size == queue->capacity) {
        int new_cap = queue->capacity * 2;
        int *tmp = (int *)realloc(queue->job_ids, (size_t)new_cap * sizeof(int));
        if (!tmp) {
            pthread_mutex_unlock(&queue->mut);
            error("scheduler: realloc error");
        }
        queue->job_ids = tmp;
        queue->capacity = new_cap;
    }
    pthread_mutex_lock(&job_table->mut);
    Job *inserted = job_table_insert_locked(tmpl);
    int job_id = inserted->job_id;
    pthread_mutex_unlock(&job_table->mut);
    queue->job_ids[queue->size++] = job_id;
    pthread_mutex_unlock(&queue->mut);
    if (out_job_id) *out_job_id = job_id;
    return 0;
}

// Must hold queue->mut while calling.
// Intentionally bypasses JOB_QUEUE_LIMIT so rescued jobs are never dropped.
static inline void requeue_job_id_locked(int job_id) {
    if (queue->size == queue->capacity) {
        int new_cap = queue->capacity * 2;
        int *tmp = (int *)realloc(queue->job_ids, (size_t)new_cap * sizeof(int));
        if (!tmp) error("scheduler: realloc error");
        queue->job_ids = tmp;
        queue->capacity = new_cap;
    }
    int pos = queue->size;
    while (pos > 0 && queue->job_ids[pos - 1] > job_id) {
        pos--;
    }
    if (pos < queue->size) {
        memmove(&queue->job_ids[pos + 1], &queue->job_ids[pos],
                (size_t)(queue->size - pos) * sizeof(int));
    }
    queue->job_ids[pos] = job_id;
    queue->size++;
}

static inline void requeue_job_id(int job_id) {
    pthread_mutex_lock(&queue->mut);
    pthread_mutex_lock(&job_table->mut);
    Job *j = job_table_get_locked(job_id);
    if (j) {
        j->state = QUEUED;
        j->worker_id = -1;
        j->queued_at = time(NULL);
        j->running_notified = 0;
        j->pending_finish = 0;
        j->cur_ram = 0;
        j->peak_ram = 0;
        j->page_faults = 0;
        j->cpu_time = 0.0;
    }
    pthread_mutex_unlock(&job_table->mut);
    requeue_job_id_locked(job_id);
    pthread_mutex_unlock(&queue->mut);
}

// Must hold queue->mut while calling.
static inline int remove_job_id_at(int ind) {
    int id = queue->job_ids[ind];
    if (ind < queue->size - 1) {
        memmove(&queue->job_ids[ind], &queue->job_ids[ind + 1],
                (size_t)(queue->size - ind - 1) * sizeof(int));
    }
    queue->size--;
    return id;
}
