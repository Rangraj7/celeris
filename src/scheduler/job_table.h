#pragma once

#include <pthread.h>
#include <stdlib.h>
#include <string.h>
#include <stdio.h>
#include <time.h>
#include "utils.h"
#include "./client.h"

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
    int client_id;
    ClientSock *sock;
} LogSubscriber;

typedef struct {
    int job_id;
    char bin[1024];
    int cores, ram, time, prio, gpu;
    char user[256];
    time_t queued_at;
    JobState state;
    int worker_id;
    int exit_code;
    int attempts;
    int running_notified;
    int pending_finish;
    int cur_ram;
    int peak_ram;
    long page_faults;
    double cpu_time;
    char fail_reason[256];
    char *output;
    size_t output_len;
    size_t output_cap;
    LogSubscriber *subscribers;
    size_t sub_count;
    size_t sub_cap;
    int group_id;
    int *deps;
    size_t dep_count;
    int preemptible;
    int held_by_job_id;
    char bin_hash[65];
    int is_path_cmd;
    char *ckpt_data;
    size_t ckpt_size;
    int ckpt_num;
    time_t ckpt_time;
    int migrating;
    int migrate_exclude_worker;
} Job;

typedef struct {
    int job_id;
    char bin[1024];
    char bin_hash[65];
    int is_path_cmd;
    int cores, ram, time, gpu;
    int attempt;
    char user[256];
    int has_ckpt;
    char *ckpt_data;
    size_t ckpt_size;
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
    int ckpt_num;
    size_t size_bytes;
    long age_sec;
} JobCkptStatus;

typedef struct {
    pthread_mutex_t mut;
    Job **entries;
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

static inline int job_state_is_terminal(JobState state) {
    return state == COMPLETED || state == FAILED ||
           state == CANCELLED || state == FAILED_PERMANENT;
}

static inline int get_priority(const Job *job, time_t now) {
    int prio = job->prio - (int)((now - job->queued_at) / 10);
    return prio < 1 ? 1 : prio;
}

static inline JobDispatch job_make_dispatch(const Job *job) {
    JobDispatch d;
    memset(&d, 0, sizeof(d));
    d.job_id = job->job_id;
    memcpy(d.bin, job->bin, sizeof(d.bin));
    d.bin[sizeof(d.bin) - 1] = '\0';
    memcpy(d.bin_hash, job->bin_hash, sizeof(d.bin_hash));
    d.bin_hash[sizeof(d.bin_hash) - 1] = '\0';
    d.is_path_cmd = job->is_path_cmd;
    d.cores = job->cores;
    d.ram = job->ram;
    d.time = job->time;
    d.gpu = job->gpu;
    d.attempt = job->attempts;
    memcpy(d.user, job->user, sizeof(d.user));
    d.user[sizeof(d.user) - 1] = '\0';
    d.has_ckpt = 0;
    d.ckpt_data = NULL;
    d.ckpt_size = 0;
    return d;
}

static inline void job_dispatch_copy_ckpt_locked(JobDispatch *d, const Job *job) {
    if (!d || !job || job->ckpt_num <= 0) return;
    d->has_ckpt = 1;
    if (job->ckpt_size > 0 && job->ckpt_data != NULL) {
        d->ckpt_data = (char *)malloc(job->ckpt_size);
        if (!d->ckpt_data) error("scheduler: malloc error");
        memcpy(d->ckpt_data, job->ckpt_data, job->ckpt_size);
        d->ckpt_size = job->ckpt_size;
    } else {
        d->ckpt_data = NULL;
        d->ckpt_size = 0;
    }
}

static inline void job_dispatch_free(JobDispatch *d) {
    if (!d) return;
    free(d->ckpt_data);
    d->ckpt_data = NULL;
    d->ckpt_size = 0;
    d->has_ckpt = 0;
}

static inline void job_set_deps_locked(Job *j, const int *deps, size_t count) {
    free(j->deps);
    j->deps = NULL;
    j->dep_count = 0;
    if (!deps || count == 0) return;
    j->deps = (int *)malloc(count * sizeof(int));
    if (!j->deps) error("scheduler: malloc error");
    memcpy(j->deps, deps, count * sizeof(int));
    j->dep_count = count;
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

static inline Job *job_table_get_locked(int job_id) {
    if (job_id <= 0 || (size_t)job_id > job_table->size) return NULL;
    return job_table->entries[job_id - 1];
}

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
    j->subscribers = NULL;
    j->sub_count = 0;
    j->sub_cap = 0;
    j->deps = NULL;
    j->dep_count = 0;
    j->held_by_job_id = 0;
    j->ckpt_data = NULL;
    j->ckpt_size = 0;
    j->ckpt_num = 0;
    j->ckpt_time = 0;
    j->migrating = 0;
    j->migrate_exclude_worker = -1;
    job_table->entries[job_table->size++] = j;
    return j;
}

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

static inline int job_table_save_checkpoint(int job_id, int worker_id,
                                            char *data, size_t size) {
    int ckpt_num = -1;
    pthread_mutex_lock(&job_table->mut);
    Job *j = job_table_get_locked(job_id);
    if (j && j->state == RUNNING && j->worker_id == worker_id) {
        free(j->ckpt_data);
        j->ckpt_data = data;
        j->ckpt_size = size;
        j->ckpt_num++;
        j->ckpt_time = time(NULL);
        ckpt_num = j->ckpt_num;
    }
    pthread_mutex_unlock(&job_table->mut);
    return ckpt_num;
}

static inline int job_table_get_ckpt_status(int job_id, JobCkptStatus *out) {
    pthread_mutex_lock(&job_table->mut);
    Job *j = job_table_get_locked(job_id);
    if (!j) {
        pthread_mutex_unlock(&job_table->mut);
        return -1;
    }
    if (j->ckpt_num > 0) {
        long age = (long)(time(NULL) - j->ckpt_time);
        if (age < 0) age = 0;
        out->ckpt_num = j->ckpt_num;
        out->size_bytes = j->ckpt_size;
        out->age_sec = age;
    } else {
        out->ckpt_num = 0;
        out->size_bytes = 0;
        out->age_sec = 0;
    }
    pthread_mutex_unlock(&job_table->mut);
    return 0;
}

static inline void job_add_subscriber_locked(Job *j, int client_id, ClientSock *cs) {
    for (size_t i = 0; i < j->sub_count; i++) {
        if (j->subscribers[i].client_id == client_id) return;
    }
    if (j->sub_count == j->sub_cap) {
        size_t new_cap = j->sub_cap == 0 ? 4 : j->sub_cap * 2;
        LogSubscriber *tmp = (LogSubscriber *)realloc(j->subscribers, new_cap * sizeof(LogSubscriber));
        if (!tmp) error("scheduler: realloc error");
        j->subscribers = tmp;
        j->sub_cap = new_cap;
    }
    client_sock_retain(cs);
    j->subscribers[j->sub_count].client_id = client_id;
    j->subscribers[j->sub_count].sock = cs;
    j->sub_count++;
}

static inline void job_snapshot_subscribers_locked(const Job *j,
                                                   ClientSock ***out_socks,
                                                   size_t *out_count) {
    if (!out_socks || !out_count) return;
    if (j->sub_count == 0) {
        *out_socks = NULL;
        *out_count = 0;
        return;
    }
    ClientSock **socks = (ClientSock **)malloc(j->sub_count * sizeof(ClientSock *));
    if (!socks) error("scheduler: malloc error");
    for (size_t i = 0; i < j->sub_count; i++) {
        client_sock_retain(j->subscribers[i].sock);
        socks[i] = j->subscribers[i].sock;
    }
    *out_socks = socks;
    *out_count = j->sub_count;
}

static inline void job_detach_subscribers_locked(Job *j,
                                                 ClientSock ***out_socks,
                                                 size_t *out_count) {
    if (j->sub_count == 0) {
        if (out_socks) *out_socks = NULL;
        if (out_count) *out_count = 0;
        free(j->subscribers);
        j->subscribers = NULL;
        j->sub_cap = 0;
        return;
    }
    ClientSock **socks = NULL;
    if (out_socks && out_count) {
        socks = (ClientSock **)malloc(j->sub_count * sizeof(ClientSock *));
        if (!socks) error("scheduler: malloc error");
        for (size_t i = 0; i < j->sub_count; i++) {
            socks[i] = j->subscribers[i].sock;
        }
        *out_socks = socks;
        *out_count = j->sub_count;
    } else {
        for (size_t i = 0; i < j->sub_count; i++) {
            client_sock_release(j->subscribers[i].sock);
        }
    }
    free(j->subscribers);
    j->subscribers = NULL;
    j->sub_count = 0;
    j->sub_cap = 0;
}

static inline int job_table_append_output_for_worker(int job_id, int worker_id,
                                                     const char *data, size_t len,
                                                     ClientSock ***out_subs,
                                                     size_t *out_sub_count) {
    if (out_subs) *out_subs = NULL;
    if (out_sub_count) *out_sub_count = 0;
    if (len == 0 || data == NULL) return 0;

    pthread_mutex_lock(&job_table->mut);
    Job *j = job_table_get_locked(job_id);
    if (!j || j->state != RUNNING || j->worker_id != worker_id) {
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
    job_snapshot_subscribers_locked(j, out_subs, out_sub_count);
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

static inline int job_table_follow_job(int job_id, int client_id, ClientSock *cs,
                                       char **out_buf, size_t *out_len,
                                       int *out_terminal, JobState *out_state) {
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
    int term = job_state_is_terminal(j->state);
    if (out_terminal) *out_terminal = term;
    if (out_state) *out_state = j->state;
    if (!term) {
        job_add_subscriber_locked(j, client_id, cs);
    }
    pthread_mutex_unlock(&job_table->mut);
    return 0;
}

static inline void job_table_unfollow_job(int job_id, int client_id) {
    ClientSock *removed = NULL;
    pthread_mutex_lock(&job_table->mut);
    Job *j = job_table_get_locked(job_id);
    if (j) {
        for (size_t i = 0; i < j->sub_count; i++) {
            if (j->subscribers[i].client_id == client_id) {
                removed = j->subscribers[i].sock;
                j->subscribers[i] = j->subscribers[--j->sub_count];
                break;
            }
        }
    }
    pthread_mutex_unlock(&job_table->mut);
    if (removed) {
        client_sock_release(removed);
    }
}

static inline void job_table_unfollow_all(int client_id) {
    ClientSock **to_release = NULL;
    size_t rel_count = 0;
    size_t rel_cap = 0;
    pthread_mutex_lock(&job_table->mut);
    for (size_t i = 0; i < job_table->size; i++) {
        Job *j = job_table->entries[i];
        for (size_t k = 0; k < j->sub_count; ) {
            if (j->subscribers[k].client_id == client_id) {
                ClientSock *cs = j->subscribers[k].sock;
                j->subscribers[k] = j->subscribers[--j->sub_count];
                if (rel_count == rel_cap) {
                    size_t new_cap = rel_cap == 0 ? 8 : rel_cap * 2;
                    ClientSock **tmp = (ClientSock **)realloc(to_release, new_cap * sizeof(ClientSock *));
                    if (tmp) {
                        to_release = tmp;
                        rel_cap = new_cap;
                    }
                }
                if (rel_count < rel_cap) {
                    to_release[rel_count++] = cs;
                } else {
                    client_sock_release(cs);
                }
            } else {
                k++;
            }
        }
    }
    pthread_mutex_unlock(&job_table->mut);
    for (size_t i = 0; i < rel_count; i++) {
        client_sock_release(to_release[i]);
    }
    free(to_release);
}

static inline int job_table_finish_job(int job_id, int worker_id, JobState final_state,
                                       int exit_code, const char *reason, int peak_ram,
                                       JobDispatch *out_info, int *out_defer_event,
                                       ClientSock ***out_subs, size_t *out_sub_count) {
    if (out_subs) *out_subs = NULL;
    if (out_sub_count) *out_sub_count = 0;
    pthread_mutex_lock(&job_table->mut);
    Job *j = job_table_get_locked(job_id);
    if (!j || j->state != RUNNING || j->worker_id != worker_id) {
        pthread_mutex_unlock(&job_table->mut);
        return -1;
    }
    j->state = final_state;
    j->exit_code = exit_code;
    j->migrating = 0;
    j->migrate_exclude_worker = -1;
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
    job_detach_subscribers_locked(j, out_subs, out_sub_count);
    pthread_mutex_unlock(&job_table->mut);
    return 0;
}

static inline int job_table_is_dispatch_active(int job_id, int worker_id, int attempt) {
    int ok = 0;
    pthread_mutex_lock(&job_table->mut);
    Job *j = job_table_get_locked(job_id);
    if (j && j->state == RUNNING && j->worker_id == worker_id && j->attempts == attempt) {
        ok = 1;
    }
    pthread_mutex_unlock(&job_table->mut);
    return ok;
}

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