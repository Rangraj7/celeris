#pragma once

#include <pthread.h>
#include <time.h>
#include <stdarg.h>
#include <stdio.h>
#include <stdlib.h>

static inline void error(char* e) {
    fprintf(stderr, "%s\n", e);
    exit(1);
}

static inline void log_line(const char *tag, const char *fmt, ...) {
    static pthread_mutex_t log_mut = PTHREAD_MUTEX_INITIALIZER;
    time_t now = time(NULL);
    struct tm tm_now;
    localtime_r(&now, &tm_now);
    char ts[16];
    strftime(ts, sizeof(ts), "%H:%M:%S", &tm_now);
    pthread_mutex_lock(&log_mut);
    printf("[%s] [%s] ", ts, tag);
    va_list ap;
    va_start(ap, fmt);
    vprintf(fmt, ap);
    va_end(ap);
    printf("\n");
    fflush(stdout);
    pthread_mutex_unlock(&log_mut);
}