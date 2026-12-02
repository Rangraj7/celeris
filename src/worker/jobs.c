#define _DEFAULT_SOURCE
#define _POSIX_C_SOURCE 200809L

#include "../../include/msg.h"
#include "jobs.h"
#include "worker.h"
#include "../../include/utils.h"

#include <dirent.h>
#include <errno.h>
#include <fcntl.h>
#include <grp.h>
#include <limits.h>
#include <poll.h>
#include <pwd.h>
#include <signal.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/resource.h>
#include <sys/stat.h>
#include <sys/time.h>
#include <sys/wait.h>
#include <unistd.h>

#ifdef __APPLE__
#include <libproc.h>
#endif

#define JOB_NPROC_LIMIT 64
extern char **environ;

//reading job header
//Both JOB and JOB_CACHED use the same resource fields.
int parse_job(const char *message, JobRequest *job) {
    if (message == NULL || job == NULL) return -1;

    char copy[MSG_MAX_LEN];
    if (strlen(message) >= sizeof(copy)) return -1;
    strcpy(copy, message);

    char *fields[10], *next;
    int count=0;
    char *word=strtok_r(copy, " \t\r\n", &next);

    while (word != NULL && count<10) {
        fields[count++]=word;
        word=strtok_r(NULL, " \t\r\n", &next);
    }

    if (word != NULL || count==0) return -1;

    int cached=strcmp(fields[0], "JOB_CACHED")==0;

    if ((!cached && strcmp(fields[0], "JOB")!=0) || count!=(cached?10:9)) return -1;
    if (strlen(fields[2])>=sizeof(job->bin_path) || strlen(fields[7])>=sizeof(job->username)) return -1;
    if (strspn(fields[7], "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789_-.")!=strlen(fields[7])) return -1;

    int positions[6]={1,3,4,5,6,cached?9:8};
    unsigned long long values[6];

    for (int i=0; i<6; i++) {
        char *text=fields[positions[i]], *end;

        if (text[0]=='-') return -1;

        errno=0;
        values[i]=strtoull(text,&end,10);

        if (errno || end==text || *end!='\0') return -1;
        if (i<4 && values[i]==0) return -1;
        if ((i<5 && values[i]>INT_MAX) || (i==5 && values[i]>SIZE_MAX)) return -1;
    }

    memset(job,0,sizeof(*job));

    job->job_id=(int)values[0];
    strcpy(job->bin_path,fields[2]);

    job->cores=(int)values[1];
    job->ram_mb=(int)values[2];
    job->time_sec=(int)values[3];
    job->gpu=(int)values[4];

    strcpy(job->username,fields[7]);

    job->file_size=(size_t)values[5];
    job->cached=cached;

    if (cached && wcache_normalize_hash(fields[8],job->hash)!=0) return -1;

    return 0;
}

//Monotonic time is unaffected by changes to the system clock.
double job_now(void) {
    struct timespec now;
    clock_gettime(CLOCK_MONOTONIC, &now);
    return now.tv_sec + now.tv_nsec / 1000000000.0;
}

ActiveJob *alloc_job_slot(WorkerContext *ctx, int job_id) {
    pthread_mutex_lock(&ctx->jobs_lock);

    //Reject a repeated ID while the previous job still occupies its slot.
    for (int i=0; i<MAX_ACTIVE_JOBS; i++) {
        if (ctx->jobs[i].active && ctx->jobs[i].job_id == job_id) {
            pthread_mutex_unlock(&ctx->jobs_lock);
            return NULL;
        }
    }

    for (int i=0; i<MAX_ACTIVE_JOBS; i++) {
        if (!ctx->jobs[i].active) {
            ActiveJob *job = &ctx->jobs[i];
            memset(job, 0, sizeof(*job));
            job->job_id = job_id;
            job->pid = -1;
            job->output_fd = -1;
            job->checkpoint_fd = -1;
            job->active = true;

            //Count the job as running only after fork succeeds.
            pthread_mutex_unlock(&ctx->jobs_lock);
            return job;
        }
    }

    pthread_mutex_unlock(&ctx->jobs_lock);
    return NULL;
}

void release_job_slot(WorkerContext *ctx, ActiveJob *job) {
    //Keep cached binaries pinned until this job has been reaped and cleaned up.
    close_job_checkpoint(job);
    if (job->cache_hash[0]) {
        wcache_release(&ctx->cache, job->cache_hash);
        job->cache_hash[0]='\0';
    }
    (void)send_cache_list(ctx, 0);
    pthread_mutex_lock(&ctx->jobs_lock);
    if (job->active && job->pid > 0 && !job->finished) {
        ctx->active_jobs--;
    }
    job->active = false;
    pthread_cond_broadcast(&ctx->jobs_changed);
    pthread_mutex_unlock(&ctx->jobs_lock);
}

//Remove files and nested directories without using nftw.
//lstat checks a symbolic link itself instead of following its target.
int remove_job_directory(const char *path) {
    struct stat info;
    if (lstat(path, &info) != 0) {
        return errno == ENOENT ? 0 : -1;
    }
    if (!S_ISDIR(info.st_mode)) {
        return unlink(path);
    }

    DIR *directory = opendir(path);
    if (directory == NULL) {
        return -1;
    }
    int result = 0;

    while (1) {
        errno = 0;
        struct dirent *entry = readdir(directory);
        if (entry == NULL) {
            if (errno != 0) {
                result = -1;
            }
            break;
        }
        if (strcmp(entry->d_name, ".") == 0 || strcmp(entry->d_name, "..") == 0) {
            continue;
        }

        char child[PATH_MAX];
        int length = snprintf(child, sizeof(child), "%s/%s", path, entry->d_name);
        if (length < 0 || (size_t)length >= sizeof(child) || remove_job_directory(child) != 0) {
            result = -1;
        }
    }
    if (closedir(directory) != 0) {
        result = -1;
    }
    //Remove the directory after removing its contents.
    if (rmdir(path) != 0) {
        result = -1;
    }

    return result;
}

int receive_job_binary(WorkerContext *ctx, const char *path, size_t file_size) {
    int fd = open(path, O_WRONLY | O_CREAT | O_EXCL, 0600);
    if (fd < 0) {
        return -1;
    }
    unsigned char buffer[MSG_MAX_LEN];
    size_t remaining = file_size;
    int result = 0;

    while (remaining > 0) {
        size_t amount = remaining < sizeof(buffer) ? remaining : sizeof(buffer);
        //Use the same reader because recv_msg may have buffered binary bytes.
        if (recv_bytes(&ctx->reader, buffer, amount) != 1) {
            result = -1;
            break;
        }
        size_t offset = 0;

        //write may write fewer bytes than requested.
        while (offset < amount) {
            ssize_t written = write(fd, buffer + offset, amount - offset);
            if (written < 0 && errno == EINTR) {
                continue;
            }
            if (written <= 0) {
                result = -1;
                break;
            }
            offset += (size_t)written;
        }
        if (result != 0) {
            break;
        }
        remaining -= amount;
    }
    //Make the file executable only after receiving it completely.
    if (result == 0 && fchmod(fd, 0700) != 0) {
        result = -1;
    }
    if (close(fd) != 0) {
        result = -1;
    }
    if (result != 0) {
        unlink(path);
    }

    return result;
}

int send_job_message(WorkerContext *ctx, const char *header, const void *data, size_t size) {
    //Keep the header and its payload together so heartbeats cannot split them.
    pthread_mutex_lock(&ctx->send_lock);

    int result = send_msg(ctx->sched_fd, "%s", header);
    if (result == 0 && size > 0) {
        result = send_bytes(ctx->sched_fd, data, size);
    }
    pthread_mutex_unlock(&ctx->send_lock);
    if (result != 0) {
        shutdown(ctx->sched_fd, SHUT_RDWR);
    }
    return result;
}

int send_cache_list(WorkerContext *ctx, int force) {
    char hashes[CACHE_MAX_ENTRIES][CACHE_HASH_HEX_LEN + 1];
    pthread_mutex_lock(&ctx->send_lock);
    if (!force && !wcache_needs_sync(&ctx->cache)) {
        pthread_mutex_unlock(&ctx->send_lock);
        return 0;
    }
    int count=wcache_get_hashes(&ctx->cache,hashes,CACHE_MAX_ENTRIES);
    int result=count<0?-1:send_msg(ctx->sched_fd,"CACHE_LIST %d",count);
    for (int i=0; result==0 && i<count; i++) result=send_msg(ctx->sched_fd,"%s",hashes[i]);
    pthread_mutex_unlock(&ctx->send_lock);
    if (result!=0) shutdown(ctx->sched_fd,SHUT_RDWR);
    return result;
}

void setup_child_isolation(const WorkerContext *ctx, const ActiveJob *job, uid_t uid, gid_t gid) {
    //Give the job its own process group and redirect both output streams.
    if (setpgid(0, 0) != 0 || chdir(job->work_dir) != 0 || dup2(job->output_fd, STDOUT_FILENO) < 0 || dup2(job->output_fd, STDERR_FILENO) < 0) {
        _exit(126);
    }
    if (job->output_fd > STDERR_FILENO) {
        close(job->output_fd);
    }
    //The executed program must not inherit the scheduler connection.
    close(ctx->sched_fd);

    //Jobs must not consume commands typed into the worker's terminal.
    int input_fd = open("/dev/null", O_RDONLY);
    if (input_fd < 0) {
        _exit(126);
    }
    if (dup2(input_fd, STDIN_FILENO) < 0) {
        close(input_fd);
        _exit(126);
    }
    if (input_fd > STDERR_FILENO) {
        close(input_fd);
    }
    //Drop supplementary groups, then group ID, then user ID.
    if (ctx->is_root && (setgroups(0, NULL) != 0 || setgid(gid) != 0 || setuid(uid) != 0)) {
        ssize_t n = write(STDERR_FILENO, "Privilege change failed\n", sizeof("Privilege change failed\n") - 1);
        (void)n;
        _exit(126);
    }

    struct rlimit cpu = {(rlim_t)job->time_limit_sec, (rlim_t)job->time_limit_sec + 1};
    rlim_t bytes = (rlim_t)job->ram_mb * 1024 * 1024;
    //The monitor checks actual resident RAM usage.
    //Virtual memory also includes mappings and reserved address space.
    rlim_t address_limit = bytes * 2 + (rlim_t)64 * 1024 * 1024;
    struct rlimit ram = {address_limit, address_limit};

    struct rlimit processes = {JOB_NPROC_LIMIT, JOB_NPROC_LIMIT};
    struct rlimit core_files = {0, 0};

    if (setrlimit(RLIMIT_CPU, &cpu) != 0 || setrlimit(RLIMIT_AS, &ram) != 0 || setrlimit(RLIMIT_NPROC, &processes) != 0 || setrlimit(RLIMIT_CORE, &core_files) != 0) {
        ssize_t n = write(STDERR_FILENO, "Resource limit setup failed\n", sizeof("Resource limit setup failed\n") - 1);
        (void)n;
        _exit(126);
    }
}

int launch_job(WorkerContext *ctx, ActiveJob *job, char *program, bool uploaded) {
    int fd = open(job->output_path, O_RDWR | O_CREAT | O_EXCL | O_APPEND | O_CLOEXEC, 0600);

    if (fd < 0) {
        return -1;
    }

    job->output_fd = fd;
    uid_t uid = 0;
    gid_t gid = 0;

    if (ctx->is_root) {
        //Look up nobody before fork.
        struct passwd *account = getpwnam("nobody");

        if (account == NULL) {
            return -1;
        }

        uid = account->pw_uid;
        gid = account->pw_gid;

        if (chown(job->work_dir, uid, gid) != 0 || fchown(fd, uid, gid) != 0 || (uploaded && chown(program, uid, gid) != 0)) {
            return -1;
        }
    }

    if (ctx->is_root && checkpoint_set_owner(job,uid,gid)!=0) return -1;

    char checkpoint_entry[sizeof(job->checkpoint_dir)+32];
    char **job_env=checkpoint_environment(job,checkpoint_entry,sizeof(checkpoint_entry));

    if (!job_env) return -1;

    double started = job_now();
    pid_t pid = fork();

    if (pid < 0) {
        free(job_env);
        return -1;
    }

    if (pid == 0) {
        //Give this child its own checkpoint directory in its environment.
        environ=job_env;

        setup_child_isolation(ctx, job, uid, gid);

        char *args[] = {program, NULL};
        execvp(program, args);

        ssize_t n = write(STDERR_FILENO, "Could not execute program\n", sizeof("Could not execute program\n") - 1);
        (void)n;
        _exit(127);
    }

    free(job_env);

    //Both parent and child attempt this to avoid a scheduling race.
    setpgid(pid, pid);

    pthread_mutex_lock(&ctx->jobs_lock);
    job->start_time = started;
    job->last_output = started;
    job->pid = pid;
    ctx->active_jobs++;
    pthread_mutex_unlock(&ctx->jobs_lock);

    char tag[32];
    snprintf(tag, sizeof(tag), "WORKER %d", ctx->worker_id);
    log_line(tag, "Job %d RUNNING (PID %ld).", job->job_id, (long)pid);

    return 0;
}

//Request cancellation; the monitor handles reaping and cleanup.
//Cancellation and preemption both stop the whole process group.
//The monitor remains responsible for reaping and cleanup.
int request_job_stop(WorkerContext *ctx, int job_id, bool preempting) {
    pthread_mutex_lock(&ctx->jobs_lock);

    for (int i=0; i<MAX_ACTIVE_JOBS; i++) {
        ActiveJob *job = &ctx->jobs[i];
        if (!job->active || job->pid <= 0 || job->finished || job->job_id != job_id) {
            continue;
        }
        if (job->cancelled || job->preempted) {
            pthread_mutex_unlock(&ctx->jobs_lock);
            return 0;
        }

        //Negative PID targets the job's whole process group.
        int result = kill(-job->pid, SIGKILL);
        if (result < 0 && errno == ESRCH) {
            result = kill(job->pid, SIGKILL);
        }
        if (result < 0 && errno != ESRCH) {
            pthread_mutex_unlock(&ctx->jobs_lock);
            return -1;
        }
        if (preempting) {
            job->preempted = true;
        } else {
            job->cancelled = true;
        }
        pthread_mutex_unlock(&ctx->jobs_lock);
        return 0;
    }

    pthread_mutex_unlock(&ctx->jobs_lock);
    return 1; //Already finished or not running on this worker.
}

int cancel_job(WorkerContext *ctx, int job_id) {
    return request_job_stop(ctx, job_id, false);
}

int preempt_job(WorkerContext *ctx, int job_id) {
    int result = request_job_stop(ctx, job_id, true);
    if (result < 0) {
        return -1;
    }
    pthread_mutex_lock(&ctx->jobs_lock);

    while (1) {
        bool pending = false;
        for (int i=0; i<MAX_ACTIVE_JOBS; i++) {
            if (ctx->jobs[i].active && ctx->jobs[i].job_id == job_id) {
                pending = true;
                break;
            }
        }

        if (!pending) {
            pthread_mutex_unlock(&ctx->jobs_lock);
            return result;
        }
        if (ctx->monitor_stopping) {
            pthread_mutex_unlock(&ctx->jobs_lock);
            return -1;
        }
        //Release the lock while the monitor reaps, flushes and removes the old job.
        //Wait before accepting a new JOB with the same ID.
        pthread_cond_wait(&ctx->jobs_changed, &ctx->jobs_lock);
    }
}

//The monitor still handles waiting for children, final output and cleanup.
int migrate_job(WorkerContext *ctx, int job_id) {
    pthread_mutex_lock(&ctx->jobs_lock);

    for (int i=0; i<MAX_ACTIVE_JOBS; i++) {
        ActiveJob *job=&ctx->jobs[i];

        if (!job->active || job->pid<=0 || job->finished || job->job_id!=job_id) continue;

        if (job->cancelled || job->preempted) {
            pthread_mutex_unlock(&ctx->jobs_lock);
            return 1;
        }

        //Give the program a chance to save its final checkpoint.
        int result=kill(-job->pid,SIGTERM);

        if (result<0 && errno==ESRCH) {
            result=kill(job->pid,SIGTERM);
        }

        if (result<0 && errno!=ESRCH) {
            pthread_mutex_unlock(&ctx->jobs_lock);
            return -1;
        }

        job->migrating=true;
        job->migration_deadline=job_now()+2.0;

        //Wait until the monitor finishes cleanup before accepting another JOB.
        while (job->active && !ctx->monitor_stopping) {
            pthread_cond_wait(&ctx->jobs_changed,&ctx->jobs_lock);
        }

        result=ctx->monitor_stopping?-1:0;
        pthread_mutex_unlock(&ctx->jobs_lock);

        return result;
    }

    pthread_mutex_unlock(&ctx->jobs_lock);
    return 1;
}

int handle_job_message(WorkerContext *ctx, const char *message) {
    JobRequest request;

    if (parse_job(message, &request) != 0) return -1;

    ActiveJob *job=alloc_job_slot(ctx, request.job_id);
    if (job == NULL) return -1;

    char tag[32];
    snprintf(tag,sizeof(tag),"WORKER %d",ctx->worker_id);
    log_line(tag,"Job %d ASSIGNED.",job->job_id);

    job->cores=request.cores;
    job->ram_mb=request.ram_mb;
    job->time_limit_sec=request.time_sec;
    job->gpu=request.gpu;

    snprintf(job->work_dir,sizeof(job->work_dir),"/tmp/osn_job_%d",job->job_id);
    snprintf(job->output_path,sizeof(job->output_path),"%s/output.log",job->work_dir);

    if (mkdir(job->work_dir,0700)!=0) {
        release_job_slot(ctx,job);
        return -1;
    }

    char program[1200],cached_path[512];
    bool uploaded=request.cached || request.file_size>0;

    if (uploaded) snprintf(program,sizeof(program),"%s/program",job->work_dir);
    else snprintf(program,sizeof(program),"%s",request.bin_path);

    if (request.cached && request.file_size==0) {
        if (wcache_acquire(&ctx->cache,request.hash,cached_path,sizeof(cached_path))!=0) goto cache_miss;

        strcpy(job->cache_hash,request.hash);

        //Each job gets its own copy. Never chown or execute the shared cache file.
        if (wcache_copy_binary(cached_path,program,request.hash)!=0) {
            wcache_invalidate(&ctx->cache,request.hash);
            goto cache_miss;
        }

        log_line(tag,"Job %d cache hit (%.12s).",job->job_id,request.hash);
    } else if (request.file_size>0) {
        if (receive_job_binary(ctx,program,request.file_size)!=0) goto failed;

        if (request.cached) {
            const char *name=strrchr(request.bin_path,'/');
            name=name?name+1:request.bin_path;

            int did_evict=0;

            if (wcache_put_and_acquire(&ctx->cache,name,request.hash,program,(uint64_t)request.file_size,cached_path,sizeof(cached_path),&did_evict)!=0) goto failed;

            strcpy(job->cache_hash,request.hash);

            log_line(tag,"Job %d cached %zu bytes (%.12s).",job->job_id,request.file_size,request.hash);

            if (did_evict) log_line(tag,"Evicted unused cache entries.");
        }
    }
    if (send_cache_list(ctx,0)!=0) goto failed;
    if (prepare_job_checkpoint(ctx,job)!=0) goto failed;
    if (launch_job(ctx,job,program,uploaded)!=0) goto failed;
    //Keep pending state through cache misses; discard it after successful launch.
    discard_job_checkpoint(ctx,request.job_id);
    return 0;

cache_miss:
    remove_job_directory(job->work_dir);
    release_job_slot(ctx,job);

    char header[128];
    snprintf(header,sizeof(header),"CACHE_MISS %d %s",request.job_id,request.hash);

    log_line(tag,"Job %d cache miss (%.12s); requesting binary.",request.job_id,request.hash);

    return send_job_message(ctx,header,NULL,0);

failed:
    if (job->output_fd>=0) close(job->output_fd);

    remove_job_directory(job->work_dir);
    release_job_slot(ctx,job);

    return -1;
}

//Call after stopping the monitor so two threads never reap the same child.
void kill_all_jobs(WorkerContext *ctx) {
    for (int i=0; i<MAX_ACTIVE_JOBS; i++) {
        ActiveJob *job = &ctx->jobs[i];
        if (!job->active) {
            continue;
        }
        if (job->pid > 0) {
            kill(-job->pid, SIGKILL);
            if (!job->finished) {
                while (waitpid(job->pid, NULL, 0) < 0 && errno == EINTR) {
                }
            }
        }
        if (job->output_fd >= 0) {
            close(job->output_fd);
        }
        remove_job_directory(job->work_dir);
        release_job_slot(ctx, job);
    }
    discard_job_checkpoint(ctx,0);
}

int begin_worker_drain(WorkerContext *ctx) {
    //Use the existing send lock so DRAIN cannot interrupt an output payload.
    if (send_job_message(ctx, "DRAIN", NULL, 0) != 0) {
        return -1;
    }

    pthread_mutex_lock(&ctx->jobs_lock);
    ctx->state = WORKER_DRAINING;
    pthread_mutex_unlock(&ctx->jobs_lock);

    return 0;
}

bool worker_jobs_pending(WorkerContext *ctx) {
    //A received checkpoint may still be waiting for its matching JOB.
    for (int i=0; i<MAX_ACTIVE_JOBS; i++) {
        if (ctx->pending_checkpoints[i].active) return true;
    }
    pthread_mutex_lock(&ctx->jobs_lock);
    for (int i=0; i<MAX_ACTIVE_JOBS; i++) {
        if (ctx->jobs[i].active) {
            pthread_mutex_unlock(&ctx->jobs_lock);
            return true;
        }
    }
    pthread_mutex_unlock(&ctx->jobs_lock);
    return false;
}