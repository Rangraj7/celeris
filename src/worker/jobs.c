#define _POSIX_C_SOURCE 200809L
#include "../../include/msg.h"
#include "jobs.h"

#include <errno.h>
#include <limits.h>
#include <stdint.h>
#include <stdlib.h>
#include <string.h>

//reading job header
int parse_job(const char *message, JobRequest *job) {
    if (message == NULL || job == NULL) {
        return -1;
    }
    char copy[MSG_MAX_LEN];
    if (strlen(message) >= sizeof(copy)) {
        return -1;
    }
    strcpy(copy, message);

    char *fields[9];
    char *next;
    char *word = strtok_r(copy, " \t\r\n", &next);

    //job plus its eight values all must be present
    for (int i=0; i<9; i++) {
        if (word == NULL) {
            return -1;
        }
        fields[i] = word;
        word = strtok_r(NULL, " \t\r\n", &next);
    }

    if (word != NULL || strcmp(fields[0], "JOB") != 0) {
        return -1; //extra fields or wrong message type
    }
    if (strlen(fields[2]) >= sizeof(job->bin_path) || strlen(fields[7]) >= sizeof(job->username)) {
        return -1;
    }
    if (strspn(fields[7],"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789_-.") != strlen(fields[7])) {
        return -1;
    }
    //positions of job_id, cores, ram, time, gpu and file_size
    int positions[6] = {1, 3, 4, 5, 6, 8};
    unsigned long long values[6];

    for (int i=0; i<6; i++) {
        char *text = fields[positions[i]];
        char *end;
        if (text[0] == '-') {
            return -1;
        }
        errno = 0;
        values[i] = strtoull(text, &end, 10);
        if (errno != 0 || end == text || *end != '\0') {
            return -1;
        }
        if (i < 4 && values[i] == 0) {
            return -1; //gpu and file_size may be zero
        }
        if ((i < 5 && values[i] > INT_MAX) || (i == 5 && values[i] > SIZE_MAX)) {
            return -1;
        }
    }

    memset(job, 0, sizeof(*job));
    job->job_id = (int)values[0];
    strcpy(job->bin_path, fields[2]);
    job->cores = (int)values[1];
    job->ram_mb = (int)values[2];
    job->time_sec = (int)values[3];
    job->gpu = (int)values[4];
    strcpy(job->username, fields[7]);
    job->file_size = (size_t)values[5];

    return 0;
}