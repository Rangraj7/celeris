#pragma once

#include <pthread.h>
#include <stdlib.h>
#include <string.h>
#include "utils.h"
#include "./job_table.h"

typedef struct {
    int id;
    int interval;
    int runs;
    int active;
    double next_run;
    Job tmpl;
} CronJob;

typedef struct {
    int id;
    int interval;
    int runs;
    char user[256];
    char bin[1024];
} CronSnapshot;

typedef struct {
    int id;
    Job tmpl;
} DueCron;

typedef struct {
    pthread_mutex_t mut;
    CronJob **entries;
    size_t size;
    size_t capacity;
} CronTable;

extern CronTable *cron_table;

static inline void init_cron_table(void) {
    cron_table = (CronTable *)malloc(sizeof(CronTable));
    if (!cron_table) error("scheduler: malloc error");
    cron_table->size = 0;
    cron_table->capacity = 16;
    cron_table->entries = (CronJob **)malloc(cron_table->capacity * sizeof(CronJob *));
    if (!cron_table->entries) error("scheduler: malloc error");
    pthread_mutex_init(&cron_table->mut, NULL);
}

static inline int cron_table_add(const Job *tmpl, int interval, double next_run) {
    pthread_mutex_lock(&cron_table->mut);
    if (cron_table->size == cron_table->capacity) {
        size_t new_cap = cron_table->capacity * 2;
        CronJob **tmp = (CronJob **)realloc(cron_table->entries, new_cap * sizeof(CronJob *));
        if (!tmp) {
            pthread_mutex_unlock(&cron_table->mut);
            error("scheduler: realloc error");
        }
        cron_table->entries = tmp;
        cron_table->capacity = new_cap;
    }
    CronJob *c = (CronJob *)calloc(1, sizeof(CronJob));
    if (!c) {
        pthread_mutex_unlock(&cron_table->mut);
        error("scheduler: calloc error");
    }
    c->id = (int)cron_table->size + 1;
    c->interval = interval;
    c->runs = 0;
    c->active = 1;
    c->next_run = next_run;
    c->tmpl = *tmpl;
    c->tmpl.deps = NULL;
    c->tmpl.dep_count = 0;
    c->tmpl.output = NULL;
    c->tmpl.output_len = 0;
    c->tmpl.output_cap = 0;
    c->tmpl.subscribers = NULL;
    c->tmpl.sub_count = 0;
    c->tmpl.sub_cap = 0;
    c->tmpl.ckpt_data = NULL;
    c->tmpl.ckpt_size = 0;
    cron_table->entries[cron_table->size++] = c;
    int id = c->id;
    pthread_mutex_unlock(&cron_table->mut);
    return id;
}

static inline int cron_table_inc_runs(int template_id) {
    int runs = 0;
    pthread_mutex_lock(&cron_table->mut);
    if (template_id > 0 && (size_t)template_id <= cron_table->size) {
        CronJob *c = cron_table->entries[template_id - 1];
        c->runs++;
        runs = c->runs;
    }
    pthread_mutex_unlock(&cron_table->mut);
    return runs;
}

static inline int cron_table_cancel(int template_id) {
    pthread_mutex_lock(&cron_table->mut);
    if (template_id <= 0 || (size_t)template_id > cron_table->size) {
        pthread_mutex_unlock(&cron_table->mut);
        return -1;
    }
    CronJob *c = cron_table->entries[template_id - 1];
    if (!c->active) {
        pthread_mutex_unlock(&cron_table->mut);
        return -2;
    }
    c->active = 0;
    pthread_mutex_unlock(&cron_table->mut);
    return 0;
}

static inline void cron_table_snapshot_active(CronSnapshot **out_list, size_t *out_count) {
    *out_list = NULL;
    *out_count = 0;
    pthread_mutex_lock(&cron_table->mut);
    size_t count = 0;
    for (size_t i = 0; i < cron_table->size; i++) {
        if (cron_table->entries[i]->active) count++;
    }
    if (count > 0) {
        CronSnapshot *list = (CronSnapshot *)malloc(count * sizeof(CronSnapshot));
        if (!list) {
            pthread_mutex_unlock(&cron_table->mut);
            error("scheduler: malloc error");
        }
        size_t idx = 0;
        for (size_t i = 0; i < cron_table->size; i++) {
            CronJob *c = cron_table->entries[i];
            if (!c->active) continue;
            list[idx].id = c->id;
            list[idx].interval = c->interval;
            list[idx].runs = c->runs;
            snprintf(list[idx].user, sizeof(list[idx].user), "%s", c->tmpl.user);
            snprintf(list[idx].bin, sizeof(list[idx].bin), "%s", c->tmpl.bin);
            idx++;
        }
        *out_list = list;
        *out_count = count;
    }
    pthread_mutex_unlock(&cron_table->mut);
}

static inline void cron_table_collect_due(double now, DueCron **out_list, size_t *out_count) {
    *out_list = NULL;
    *out_count = 0;
    pthread_mutex_lock(&cron_table->mut);
    if (cron_table->size == 0) {
        pthread_mutex_unlock(&cron_table->mut);
        return;
    }
    size_t count = 0;
    for (size_t i = 0; i < cron_table->size; i++) {
        CronJob *c = cron_table->entries[i];
        if (c->active && now >= c->next_run) count++;
    }
    if (count > 0) {
        DueCron *list = (DueCron *)malloc(count * sizeof(DueCron));
        if (!list) {
            pthread_mutex_unlock(&cron_table->mut);
            error("scheduler: malloc error");
        }
        size_t idx = 0;
        for (size_t i = 0; i < cron_table->size; i++) {
            CronJob *c = cron_table->entries[i];
            if (!c->active || now < c->next_run) continue;
            c->next_run += (double)c->interval;
            if (c->next_run <= now) {
                c->next_run = now + (double)c->interval;
            }
            list[idx].id = c->id;
            list[idx].tmpl = c->tmpl;
            idx++;
        }
        *out_list = list;
        *out_count = count;
    }
    pthread_mutex_unlock(&cron_table->mut);
}