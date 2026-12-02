#define _DEFAULT_SOURCE
#define _POSIX_C_SOURCE 200809L
#include "../../include/msg.h"
#include "worker.h"
#include "../../include/utils.h"

#include <errno.h>
#include <fcntl.h>
#include <limits.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/stat.h>
#include <unistd.h>

extern char **environ;

//job_id 0 means remove all pending checkpoints.
//Only the main receiver thread uses this pending table.
void discard_job_checkpoint(WorkerContext *ctx, int job_id) {
    for (int i=0; i<MAX_ACTIVE_JOBS; i++) {
        PendingCheckpoint *p=&ctx->pending_checkpoints[i];

        if (p->active && (job_id==0 || p->job_id==job_id)) {
            close(p->fd);
            p->fd=-1;
            p->active=false;
        }
    }
}

void close_job_checkpoint(ActiveJob *job) {
    if (job->checkpoint_fd>=0) {
        close(job->checkpoint_fd);
        job->checkpoint_fd=-1;
    }
}

//write() can write fewer bytes than requested.
int checkpoint_write_all(int fd, const void *data, size_t size) {
    const char *p=data;

    while (size>0) {
        ssize_t n=write(fd,p,size);

        if (n<0 && errno==EINTR) continue;
        if (n<=0) return -1;

        p+=n;
        size-=(size_t)n;
    }

    return 0;
}

//Keep received state temporarily until its matching JOB arrives.
int checkpoint_temp_fd(void) {
    char path[]="/tmp/osn_checkpoint_XXXXXX";
    int fd=mkstemp(path);

    if (fd<0) return -1;

    //The contents remain accessible through fd until close(fd).
    int result=unlink(path);

    if (result!=0 || fcntl(fd,F_SETFD,FD_CLOEXEC)!=0) {
        close(fd);
        return -1;
    }

    return fd;
}

int receive_job_checkpoint(WorkerContext *ctx, const char *message) {
    char copy[MSG_MAX_LEN];

    if (strlen(message)>=sizeof(copy)) return -1;
    strcpy(copy,message);

    char *next;
    char *type=strtok_r(copy," \t\r\n",&next);
    char *id_text=strtok_r(NULL," \t\r\n",&next);
    char *size_text=strtok_r(NULL," \t\r\n",&next);

    if (!type || strcmp(type,"CHECKPOINT")!=0 || !id_text || !size_text || strtok_r(NULL," \t\r\n",&next)!=NULL) return -1;

    char *end;
    errno=0;
    long long id=strtoll(id_text,&end,10);

    if (errno || end==id_text || *end || id<1 || id>INT_MAX) return -1;
    if (*size_text=='-') return -1;

    errno=0;
    unsigned long long size=strtoull(size_text,&end,10);

    if (errno || end==size_text || *end || size>SIZE_MAX) return -1;

    pthread_mutex_lock(&ctx->jobs_lock);
    bool running=false;

    for (int i=0; i<MAX_ACTIVE_JOBS; i++) {
        if (ctx->jobs[i].active && ctx->jobs[i].job_id==(int)id) running=true;
    }

    pthread_mutex_unlock(&ctx->jobs_lock);

    if (running) return -1;

    int slot=-1;

    for (int i=0; i<MAX_ACTIVE_JOBS; i++) {
        PendingCheckpoint *p=&ctx->pending_checkpoints[i];

        if (p->active && p->job_id==(int)id) {
            slot=i;
            break;
        }

        if (!p->active && slot<0) slot=i;
    }

    if (slot<0) return -1;

    int fd=checkpoint_temp_fd();
    if (fd<0) return -1;

    size_t remaining=(size_t)size;
    char buffer[MSG_MAX_LEN];

    while (remaining>0) {
        size_t amount=remaining<sizeof(buffer)?remaining:sizeof(buffer);

        //Use recv_bytes because the message reader may already hold payload bytes.
        if (recv_bytes(&ctx->reader,buffer,amount)!=1 || checkpoint_write_all(fd,buffer,amount)!=0) {
            close(fd);
            return -1;
        }

        remaining-=amount;
    }

    //Replace an older pending version only after receiving the whole new one.
    PendingCheckpoint *p=&ctx->pending_checkpoints[slot];

    if (p->active) close(p->fd);

    p->job_id=(int)id;
    p->fd=fd;
    p->active=true;

    char tag[32];
    snprintf(tag,sizeof(tag),"WORKER %d",ctx->worker_id);
    log_line(tag,"Received checkpoint for job %d (%zu bytes).",(int)id,(size_t)size);

    return 0;
}

int prepare_job_checkpoint(WorkerContext *ctx, ActiveJob *job) {
    int n=snprintf(job->checkpoint_dir,sizeof(job->checkpoint_dir),"%s/checkpoint",job->work_dir);

    if (n<0 || (size_t)n>=sizeof(job->checkpoint_dir)) return -1;
    if (mkdir(job->checkpoint_dir,0700)!=0) return -1;

    job->checkpoint_fd=open(job->checkpoint_dir,O_RDONLY|O_DIRECTORY|O_CLOEXEC|O_NOFOLLOW);

    if (job->checkpoint_fd<0) return -1;

    for (int i=0; i<MAX_ACTIVE_JOBS; i++) {
        PendingCheckpoint *p=&ctx->pending_checkpoints[i];

        if (!p->active || p->job_id!=job->job_id) continue;

        int fd=openat(job->checkpoint_fd,"state",O_WRONLY|O_CREAT|O_EXCL|O_CLOEXEC|O_NOFOLLOW,0600);

        if (fd<0) return -1;

        char buffer[MSG_MAX_LEN];
        off_t offset=0;
        int result=0;

        while (1) {
            ssize_t count=pread(p->fd,buffer,sizeof(buffer),offset);

            if (count<0 && errno==EINTR) continue;

            if (count<0) {
                result=-1;
                break;
            }

            if (count==0) break;

            if (checkpoint_write_all(fd,buffer,(size_t)count)!=0) {
                result=-1;
                break;
            }

            offset+=count;
        }

        if (close(fd)!=0) result=-1;
        if (result!=0) return -1;
        if (fstatat(job->checkpoint_fd,"state",&job->checkpoint_stat,AT_SYMLINK_NOFOLLOW)!=0) return -1;

        //The scheduler already has this restored version.
        job->checkpoint_seen=true;
        break;
    }

    return 0;
}

//A job running as nobody needs ownership of its checkpoint directory and state.
int checkpoint_set_owner(ActiveJob *job, uid_t uid, gid_t gid) {
    if (fchown(job->checkpoint_fd,uid,gid)!=0) return -1;
    if (fchownat(job->checkpoint_fd,"state",uid,gid,AT_SYMLINK_NOFOLLOW)!=0 && errno!=ENOENT) return -1;

    //Changing ownership must not count as an application state update.
    if (job->checkpoint_seen && fstatat(job->checkpoint_fd,"state",&job->checkpoint_stat,AT_SYMLINK_NOFOLLOW)!=0) return -1;

    return 0;
}

//Prepare the child's environment in the parent before fork.
char **checkpoint_environment(const ActiveJob *job, char *entry, size_t capacity) {
    int n=snprintf(entry,capacity,"OSN_CHECKPOINT_DIR=%s",job->checkpoint_dir);

    if (n<0 || (size_t)n>=capacity) return NULL;

    size_t count=0;
    while (environ[count]) count++;

    char **result=malloc((count+2)*sizeof(*result));
    if (!result) return NULL;

    size_t used=0;

    for (size_t i=0; i<count; i++) {
        if (strncmp(environ[i],"OSN_CHECKPOINT_DIR=",19)!=0) result[used++]=environ[i];
    }

    result[used++]=entry;
    result[used]=NULL;

    return result;
}

//Compare file identity, size and modification times.
int checkpoint_same_version(const struct stat *a, const struct stat *b) {
    if (a->st_dev!=b->st_dev || a->st_ino!=b->st_ino || a->st_size!=b->st_size) return 0;

#ifdef __APPLE__
    return a->st_mtimespec.tv_sec==b->st_mtimespec.tv_sec && a->st_mtimespec.tv_nsec==b->st_mtimespec.tv_nsec && a->st_ctimespec.tv_sec==b->st_ctimespec.tv_sec && a->st_ctimespec.tv_nsec==b->st_ctimespec.tv_nsec;
#else
    return a->st_mtim.tv_sec==b->st_mtim.tv_sec && a->st_mtim.tv_nsec==b->st_mtim.tv_nsec && a->st_ctim.tv_sec==b->st_ctim.tv_sec && a->st_ctim.tv_nsec==b->st_ctim.tv_nsec;
#endif
}

int send_job_checkpoint(WorkerContext *ctx, ActiveJob *job) {
    if (job->checkpoint_fd<0) return 0;

    int fd=openat(job->checkpoint_fd,"state",O_RDONLY|O_CLOEXEC|O_NOFOLLOW|O_NONBLOCK);
    if (fd<0) return 0;

    struct stat before,after,current;

    //Only read an ordinary file with a valid size.
    if (fstat(fd,&before)!=0 || !S_ISREG(before.st_mode) || before.st_size<0 || (uintmax_t)before.st_size>SIZE_MAX) {
        close(fd);
        return 0;
    }

    //Do not send the same unchanged checkpoint again.
    if (job->checkpoint_seen && checkpoint_same_version(&before,&job->checkpoint_stat)) {
        close(fd);
        return 0;
    }

    size_t size=(size_t)before.st_size;
    char *data=malloc(size==0?1:size);

    if (data==NULL) {
        close(fd);
        return 0;
    }

    size_t received=0;

    while (received<size) {
        ssize_t n=read(fd,data+received,size-received);

        if (n<0 && errno==EINTR) continue;
        if (n<=0) break;

        received+=(size_t)n;
    }

    //If state changed during our read, retry on the next monitor check.
    bool complete=received==size && fstat(fd,&after)==0 && fstatat(job->checkpoint_fd,"state",&current,AT_SYMLINK_NOFOLLOW)==0 && checkpoint_same_version(&before,&after) && checkpoint_same_version(&before,&current);

    close(fd);

    if (!complete) {
        free(data);
        return 0;
    }

    char header[128];
    snprintf(header,sizeof(header),"CHECKPOINT %d %zu",job->job_id,size);

    //Our existing helper handles locking and sending the header with its bytes.
    int result=send_job_message(ctx,header,data,size);

    free(data);

    if (result!=0) return -1;

    job->checkpoint_stat=before;
    job->checkpoint_seen=true;

    return 0;
}

//Confirm that the final state was uploaded before acknowledging migration.
int flush_job_checkpoint(WorkerContext *ctx, ActiveJob *job) {
    if (send_job_checkpoint(ctx,job)!=0) return -1;

    struct stat info;

    if (fstatat(job->checkpoint_fd,"state",&info,AT_SYMLINK_NOFOLLOW)!=0) {
        return errno==ENOENT?0:-1;
    }

    if (!S_ISREG(info.st_mode)) return 0;

    if (!job->checkpoint_seen || !checkpoint_same_version(&info,&job->checkpoint_stat)) {
        return -1;
    }

    return 0;
}