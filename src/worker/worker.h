#ifndef WORKER_H
#define WORKER_H

#include "../../include/msg.h"
#include <stdbool.h>
#include <pthread.h>
#include "cache.h"
#include <sys/stat.h>

#define DEFAULT_DISCOVERY_PORT 9999
#define MAX_ACTIVE_JOBS 64

typedef enum {
    WORKER_ALIVE,
    WORKER_SUSPECTED,
    WORKER_DEAD,
    WORKER_DRAINING
} WorkerState;

typedef struct {
    int job_id;
    pid_t pid;
    bool active;
    bool finished;
    bool cancelled;
    bool preempted;
    bool migrating;
    double migration_deadline;

    int cores;
    int ram_mb;
    int time_limit_sec;
    int gpu;

    char work_dir[256];
    char output_path[300];
    int output_fd;
    off_t output_offset;

    double start_time;
    double last_output;
    bool timed_out;
    bool ram_exceeded;

    int cur_ram;
    int peak_ram;
    long page_faults;
    double cpu_time;
    char cache_hash[CACHE_HASH_HEX_LEN + 1];
    char checkpoint_dir[300];
    int checkpoint_fd;
    bool checkpoint_seen;
    struct stat checkpoint_stat;
} ActiveJob;

typedef struct {
    int job_id;
    int fd;
    bool active;
} PendingCheckpoint;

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

    /* Concurrency and running jobs */
    pthread_mutex_t send_lock;
    pthread_mutex_t jobs_lock;
    pthread_cond_t jobs_changed;
    ActiveJob jobs[MAX_ACTIVE_JOBS];
    int active_jobs;

    pthread_t monitor_thread;
    bool monitor_stopping;
    bool heartbeat_stopping;
    worker_cache_t cache;
    PendingCheckpoint pending_checkpoints[MAX_ACTIVE_JOBS];
} WorkerContext;

//doscovery.c
int discover_scheduler(WorkerContext *ctx,char *scheduler_ip,int *scheduler_port);
int connect_and_register(WorkerContext *ctx,char *ip,int port,msg_reader_t *reader);

//jobs.c
int handle_job_message(WorkerContext *ctx, const char *message);
int start_job_monitor(WorkerContext *ctx);
void stop_job_monitor(WorkerContext *ctx);
void kill_all_jobs(WorkerContext *ctx);
int send_worker_heartbeat(WorkerContext *ctx, double load);
int cancel_job(WorkerContext *ctx, int job_id);
int preempt_job(WorkerContext *ctx, int job_id);

double job_now(void);
int begin_worker_drain(WorkerContext *ctx);
bool worker_jobs_pending(WorkerContext *ctx);

//monitor.c
void release_job_slot(WorkerContext *ctx, ActiveJob *job);
int remove_job_directory(const char *path);
int send_job_message(WorkerContext *ctx, const char *header, const void *data, size_t size);
int send_cache_list(WorkerContext *ctx, int force);
//checkpoint.c
int receive_job_checkpoint(WorkerContext *ctx, const char *message);
int prepare_job_checkpoint(WorkerContext *ctx, ActiveJob *job);
int checkpoint_set_owner(ActiveJob *job, uid_t uid, gid_t gid);
char **checkpoint_environment(const ActiveJob *job, char *entry, size_t capacity);
int send_job_checkpoint(WorkerContext *ctx, ActiveJob *job);
void close_job_checkpoint(ActiveJob *job);
void discard_job_checkpoint(WorkerContext *ctx, int job_id);

int migrate_job(WorkerContext *ctx, int job_id);
int flush_job_checkpoint(WorkerContext *ctx, ActiveJob *job);
#endif