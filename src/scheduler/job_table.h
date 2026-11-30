#pragma once

#include <pthread.h>
#include <stdlib.h>
#include <string.h>
#include <stdio.h>
#include <time.h>
#include "utils.h"

#define JOB_OUTPUT_MAX (64 * 1024)
#define MAX_JOB_ATTEMPTS 3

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
    int worker_id; // -1 when not assigned
    int exit_code;
    int attempts;
    int running_notified;
    int pending_finish;
    int cur_ram;
    int peak_ram;
    long page_faults;
    double cpu_time;
    char fail_reason[256];
    char *output; // sliding buffer keeping up to last 64 KB
    size_t output_len;
    size_t output_cap;
} Job;

typedef struct {
    int job_id;
    char bin[1024];
    int cores, ram, time, gpu;
    int attempt;
    char user[256];
} JobDispatch;

typedef struct {
    int job_id;
    JobState state;
    int worker_id;
    int exit_code;
    int ram;
    int cur_ram;
    int peak_ram;
    long page_faults;
    double cpu_time;
    char user[256];
    char fail_reason[256];
} JobStatus;

typedef struct {
    pthread_mutex_t mut;
    Job **entries; // index = job_id - 1
    size_t size;
    size_t capacity;
} JobTable;

extern JobTable *job_table;

static inline void job_state_to_str(JobState state, char *buf) {
    switch (state) {
        case WAITING:          sprintf(buf, "WAITING"); break;
        case QUEUED:           sprintf(buf, "QUEUED"); break;
        case RUNNING:          sprintf(buf, "RUNNING"); break;
        case COMPLETED:        sprintf(buf, "COMPLETED"); break;
        case FAILED:           sprintf(buf, "FAILED"); break;
        case CANCELLED:        sprintf(buf, "CANCELLED"); break;
        case LOST:             sprintf(buf, "LOST"); break;
        case FAILED_PERMANENT: sprintf(buf, "FAILED_PERMANENT"); break;
        default:               sprintf(buf, "INVALID"); break;
    }
}

static inline int get_priority(const Job *job, time_t now) {
    int prio = job->prio - (int)((now - job->queued_at) / 10);
    return prio < 1 ? 1 : prio;
}

static inline JobDispatch job_make_dispatch(const Job *job) {
    JobDispatch d;
    d.job_id = job->job_id;
    memcpy(d.bin, job->bin, sizeof(d.bin));
    d.bin[sizeof(d.bin) - 1] = '\0';
    d.cores = job->cores;
    d.ram = job->ram;
    d.time = job->time;
    d.gpu = job->gpu;
    d.attempt = job->attempts;
    memcpy(d.user, job->user, sizeof(d.user));
    d.user[sizeof(d.user) - 1] = '\0';
    return d;
}

static inline void init_job_table(void) {
    job_table = (JobTable *)malloc(sizeof(JobTable));
    if (!job_table) error("scheduler: malloc error");
    job_table->size = 0;
    job_table->capacity = 64;
    job_table->entries = (Job **)malloc(job_table->capacity * sizeof(Job *));
    if (!job_table->entries) error("scheduler: malloc error");
    pthread_mutex_init(&job_table->mut, NULL);
}

// Must hold job_table->mut
static inline Job *job_table_get_locked(int job_id) {
    if (job_id <= 0 || (size_t)job_id > job_table->size) return NULL;
    return job_table->entries[job_id - 1];
}

// Must hold job_table->mut
static inline Job *job_table_insert_locked(const Job *tmpl) {
    if (job_table->size == job_table->capacity) {
        size_t new_cap = job_table->capacity * 2;
        Job **tmp = (Job **)realloc(job_table->entries, new_cap * sizeof(Job *));
        if (!tmp) error("scheduler: realloc error");
        job_table->entries = tmp;
        job_table->capacity = new_cap;
    }
    Job *j = (Job *)calloc(1, sizeof(Job));
    if (!j) error("scheduler: calloc error");
    *j = *tmpl;
    j->job_id = (int)job_table->size + 1;
    j->worker_id = -1;
    j->running_notified = 0;
    j->pending_finish = 0;
    j->cur_ram = 0;
    j->peak_ram = 0;
    j->page_faults = 0;
    j->cpu_time = 0.0;
    j->output = NULL;
    j->output_len = 0;
    j->output_cap = 0;
    job_table->entries[job_table->size++] = j;
    return j;
}

// Must hold job_table->mut
static inline void job_table_update_telemetry_locked(int job_id, int worker_id,
                                                     int cur_ram, long page_faults,
                                                     double cpu_time) {
    Job *j = job_table_get_locked(job_id);
    if (!j || j->state != RUNNING || j->worker_id != worker_id) return;
    if (cur_ram < 0) cur_ram = 0;
    if (page_faults < 0) page_faults = 0;
    if (cpu_time < 0.0) cpu_time = 0.0;
    j->cur_ram = cur_ram;
    if (cur_ram > j->peak_ram) {
        j->peak_ram = cur_ram;
    }
    j->page_faults = page_faults;
    j->cpu_time = cpu_time;
}

static inline int job_table_append_output(int job_id, const char *data, size_t len) {
    if (len == 0 || data == NULL) return 0;
    pthread_mutex_lock(&job_table->mut);
    Job *j = job_table_get_locked(job_id);
    if (!j) {
        pthread_mutex_unlock(&job_table->mut);
        return -1;
    }
    if (len >= JOB_OUTPUT_MAX) {
        if (j->output_cap < JOB_OUTPUT_MAX) {
            char *tmp = (char *)realloc(j->output, JOB_OUTPUT_MAX);
            if (!tmp) {
                pthread_mutex_unlock(&job_table->mut);
                error("scheduler: realloc error");
            }
            j->output = tmp;
            j->output_cap = JOB_OUTPUT_MAX;
        }
        memcpy(j->output, data + (len - JOB_OUTPUT_MAX), JOB_OUTPUT_MAX);
        j->output_len = JOB_OUTPUT_MAX;
    } else if (j->output_len + len <= JOB_OUTPUT_MAX) {
        size_t needed = j->output_len + len;
        if (needed > j->output_cap) {
            size_t new_cap = j->output_cap == 0 ? 4096 : j->output_cap;
            while (new_cap < needed) new_cap *= 2;
            if (new_cap > JOB_OUTPUT_MAX) new_cap = JOB_OUTPUT_MAX;
            char *tmp = (char *)realloc(j->output, new_cap);
            if (!tmp) {
                pthread_mutex_unlock(&job_table->mut);
                error("scheduler: realloc error");
            }
            j->output = tmp;
            j->output_cap = new_cap;
        }
        memcpy(j->output + j->output_len, data, len);
        j->output_len += len;
    } else {
        if (j->output_cap < JOB_OUTPUT_MAX) {
            char *tmp = (char *)realloc(j->output, JOB_OUTPUT_MAX);
            if (!tmp) {
                pthread_mutex_unlock(&job_table->mut);
                error("scheduler: realloc error");
            }
            j->output = tmp;
            j->output_cap = JOB_OUTPUT_MAX;
        }
        size_t keep = JOB_OUTPUT_MAX - len;
        memmove(j->output, j->output + (j->output_len - keep), keep);
        memcpy(j->output + keep, data, len);
        j->output_len = JOB_OUTPUT_MAX;
    }
    pthread_mutex_unlock(&job_table->mut);
    return 0;
}

static inline int job_table_get_status(int job_id, JobStatus *out) {
    pthread_mutex_lock(&job_table->mut);
    Job *j = job_table_get_locked(job_id);
    if (!j) {
        pthread_mutex_unlock(&job_table->mut);
        return -1;
    }
    out->job_id = j->job_id;
    out->state = j->state;
    out->worker_id = j->worker_id;
    out->exit_code = j->exit_code;
    out->ram = j->ram;
    out->cur_ram = j->cur_ram;
    out->peak_ram = j->peak_ram;
    out->page_faults = j->page_faults;
    out->cpu_time = j->cpu_time;
    memcpy(out->user, j->user, sizeof(out->user));
    out->user[sizeof(out->user) - 1] = '\0';
    memcpy(out->fail_reason, j->fail_reason, sizeof(out->fail_reason));
    out->fail_reason[sizeof(out->fail_reason) - 1] = '\0';
    pthread_mutex_unlock(&job_table->mut);
    return 0;
}

// Caller must free(*out_buf).
static inline int job_table_copy_output(int job_id, char **out_buf, size_t *out_len) {
    pthread_mutex_lock(&job_table->mut);
    Job *j = job_table_get_locked(job_id);
    if (!j) {
        pthread_mutex_unlock(&job_table->mut);
        return -1;
    }
    if (j->output_len == 0) {
        *out_buf = NULL;
        *out_len = 0;
    } else {
        char *copy = (char *)malloc(j->output_len + 1);
        if (!copy) {
            pthread_mutex_unlock(&job_table->mut);
            error("scheduler: malloc error");
        }
        memcpy(copy, j->output, j->output_len);
        copy[j->output_len] = '\0';
        *out_buf = copy;
        *out_len = j->output_len;
    }
    pthread_mutex_unlock(&job_table->mut);
    return 0;
}

static inline int job_table_finish_job(int job_id, int worker_id, JobState final_state,
                                       int exit_code, const char *reason, int peak_ram,
                                       JobDispatch *out_info, int *out_defer_event) {
    pthread_mutex_lock(&job_table->mut);
    Job *j = job_table_get_locked(job_id);
    if (!j || j->state != RUNNING || j->worker_id != worker_id) {
        pthread_mutex_unlock(&job_table->mut);
        return -1;
    }
    j->state = final_state;
    j->exit_code = exit_code;
    if (peak_ram > j->peak_ram) {
        j->peak_ram = peak_ram;
    }
    j->cur_ram = 0;
    if (reason) {
        snprintf(j->fail_reason, sizeof(j->fail_reason), "%s", reason);
    } else {
        j->fail_reason[0] = '\0';
    }
    if (out_info) *out_info = job_make_dispatch(j);
    if (!j->running_notified) {
        j->pending_finish = 1;
        if (out_defer_event) *out_defer_event = 1;
    } else {
        if (out_defer_event) *out_defer_event = 0;
    }
    pthread_mutex_unlock(&job_table->mut);
    return 0;
}

// Returns 1 if this (worker_id, attempt) is still active (or awaiting deferred finish),
// 0 if the job was already rescued/requeued/cancelled/failed-permanent.
static inline int job_table_should_notify_running(int job_id, int worker_id, int attempt) {
    int ok = 0;
    pthread_mutex_lock(&job_table->mut);
    Job *j = job_table_get_locked(job_id);
    if (j && j->worker_id == worker_id && j->attempts == attempt &&
        (j->state == RUNNING || j->pending_finish)) {
        ok = 1;
    }
    pthread_mutex_unlock(&job_table->mut);
    return ok;
}

// Returns 1 if a deferred completion/failure event should be sent now, 0 otherwise.
static inline int job_table_mark_running_notified(int job_id, int worker_id, int attempt,
                                                  JobState *out_final_state,
                                                  char *out_reason, size_t reason_cap) {
    int flush = 0;
    pthread_mutex_lock(&job_table->mut);
    Job *j = job_table_get_locked(job_id);
    if (j && j->worker_id == worker_id && j->attempts == attempt) {
        j->running_notified = 1;
        if (j->pending_finish) {
            j->pending_finish = 0;
            flush = 1;
            if (out_final_state) *out_final_state = j->state;
            if (out_reason && reason_cap > 0) {
                snprintf(out_reason, reason_cap, "%s", j->fail_reason);
            }
        }
    }
    pthread_mutex_unlock(&job_table->mut);
    return flush;
}