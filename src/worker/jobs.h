#pragma once

#include <stddef.h>
#include "cache.h"

//job information taken from a scheduler assignment
typedef struct {
    int job_id;
    char bin_path[1024];

    //requested resources
    int cores;
    int ram_mb;
    int time_sec;
    int gpu;
    
    char username[32];
    size_t file_size;   //executable bytes following the header
    int cached; //if this is a job cached request
    char hash[CACHE_HASH_HEX_LEN + 1];  //binary hash for cached request
} JobRequest;

int parse_job(const char *message, JobRequest *job);