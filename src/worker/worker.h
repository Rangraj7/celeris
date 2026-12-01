#ifndef WORKER_H
#define WORKER_H

#include <stdbool.h>
#include"../../include/msg.h"

#define DEFAULT_DISCOVERY_PORT 9999

typedef enum {
    WORKER_ALIVE,
    WORKER_SUSPECTED,
    WORKER_DEAD,
    WORKER_DRAINING
} WorkerState;

typedef struct {
    int worker_id; /* -1 until registered with scheduler */
    WorkerState state;
    bool is_root;

    /* Capacity */
    int cores;
    int ram_mb;
    int gpu;

    /* Network config */
    char fallback_ip[64];
    int fallback_port;
    bool has_fallback;
    int discovery_port;
    int sched_fd;
    msg_reader_t reader; //buffers incoming TCP data
} WorkerContext;

int discover_scheduler(WorkerContext *ctx,char *scheduler_ip,int *scheduler_port);
int connect_and_register(WorkerContext *ctx,char *ip,int port,msg_reader_t *reader);

#endif