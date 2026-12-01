#pragma once

#include <stddef.h>

typedef struct {
    int job_id;
    char bin_path[1024];
    int cores;
    int ram_mb;
    int time_sec;
    int gpu;
    char username[32];
    size_t file_size;
} JobRequest;

int parse_job(const char *message, JobRequest *job);