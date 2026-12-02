#ifndef WORKER_H
#define WORKER_H

#include "../../include/msg.h"
#include <stdbool.h>
#include <pthread.h>
#include "cache.h"
#include <sys/stat.h>

#define DEFAULT_DISCOVERY_PORT 9999
#define MAX_ACTIVE_JOBS 64

//Possible worker states.
typedef enum {
    WORKER_ALIVE,
    WORKER_SUSPECTED,
    WORKER_DEAD,
    WORKER_DRAINING
} WorkerState;

//Information and runtime statistics for one job.
typedef struct {
    int job_id;
    pid_t pid;                  //Main child process ID.
    bool active;                //This job slot is occupied.
    bool finished;              //Main child has been reaped.

    //Actions requested by the scheduler.
    bool cancelled;
    bool preempted;
    bool migrating;
    double migration_deadline;  //Time after which migration forces a stop.

    //Resources requested by this job.
    int cores;
    int ram_mb;
    int time_limit_sec;
    int gpu;

    //Job directory and captured stdout/stderr.
    char work_dir[256];
    char output_path[300];
    int output_fd;
    off_t output_offset;        //Output bytes already sent.

    //Monotonic timestamps and detected limit violations.
    double start_time;
    double last_output;
    bool timed_out;
    bool ram_exceeded;

    //Statistics reported in heartbeats and final results.
    int cur_ram;
    int peak_ram;
    long page_faults;
    double cpu_time;

    char cache_hash[CACHE_HASH_HEX_LEN + 1]; //Cached binary used by this job.

    //Checkpoint directory and last transferred/restored version.
    char checkpoint_dir[300];
    int checkpoint_fd;          //Open directory descriptor.
    bool checkpoint_seen;
    struct stat checkpoint_stat;
} ActiveJob;

//Received checkpoint waiting for its matching JOB message.
typedef struct {
    int job_id;
    int fd;                     //Temporary checkpoint contents.
    bool active;
} PendingCheckpoint;

//Shared worker configuration, connection and job state.
typedef struct {
    int worker_id;              //-1 until registration succeeds.
    WorkerState state;
    bool is_root;               //Whether job privileges must be dropped.

    //Total resources offered to the scheduler.
    int cores;
    int ram_mb;
    int gpu;

    //Fallback connection used when discovery fails.
    char fallback_ip[64];
    int fallback_port;
    bool has_fallback;

    int discovery_port;
    int sched_fd;               //Scheduler TCP socket.
    msg_reader_t reader;        //Buffered incoming messages and payloads.

    //Protect outgoing frames and shared job information.
    pthread_mutex_t send_lock;
    pthread_mutex_t jobs_lock;
    pthread_cond_t jobs_changed; //Wake threads waiting for job cleanup.

    ActiveJob jobs[MAX_ACTIVE_JOBS];
    int active_jobs;            //Running children not yet reaped.

    //Background monitoring and heartbeat shutdown flags.
    pthread_t monitor_thread;
    bool monitor_stopping;
    bool heartbeat_stopping;

    worker_cache_t cache;
    PendingCheckpoint pending_checkpoints[MAX_ACTIVE_JOBS];
} WorkerContext;

//discovery.c: find the scheduler and register this worker.
int discover_scheduler(WorkerContext *ctx, char *scheduler_ip, int *scheduler_port);
int connect_and_register(WorkerContext *ctx, char *ip, int port, msg_reader_t *reader);

//jobs.c: receive, launch, stop and clean up jobs.
int handle_job_message(WorkerContext *ctx, const char *message);
int cancel_job(WorkerContext *ctx, int job_id);
int preempt_job(WorkerContext *ctx, int job_id);
int migrate_job(WorkerContext *ctx, int job_id);
void kill_all_jobs(WorkerContext *ctx);
void release_job_slot(WorkerContext *ctx, ActiveJob *job);
int remove_job_directory(const char *path);

//jobs.c: timing, graceful draining and outgoing messages.
double job_now(void);
int begin_worker_drain(WorkerContext *ctx);
bool worker_jobs_pending(WorkerContext *ctx);
int send_job_message(WorkerContext *ctx, const char *header, const void *data, size_t size);
int send_cache_list(WorkerContext *ctx, int force);

//monitor.c: background monitoring, heartbeats and error details.
int start_job_monitor(WorkerContext *ctx);
void stop_job_monitor(WorkerContext *ctx);
int send_worker_heartbeat(WorkerContext *ctx, double load);
int read_job_error(const ActiveJob *job, char *text, size_t capacity);

//checkpoint.c: receive and restore state before launching a job.
int receive_job_checkpoint(WorkerContext *ctx, const char *message);
int prepare_job_checkpoint(WorkerContext *ctx, ActiveJob *job);
int checkpoint_set_owner(ActiveJob *job, uid_t uid, gid_t gid);
char **checkpoint_environment(const ActiveJob *job, char *entry, size_t capacity);

//checkpoint.c: upload changed state and release checkpoint resources.
int send_job_checkpoint(WorkerContext *ctx, ActiveJob *job);
int flush_job_checkpoint(WorkerContext *ctx, ActiveJob *job);
void close_job_checkpoint(ActiveJob *job);
void discard_job_checkpoint(WorkerContext *ctx, int job_id);

#endif