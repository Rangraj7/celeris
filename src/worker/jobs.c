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
    pthread_mutex_lock(&ctx->jobs_lock);

    if (job->active && job->pid > 0 && !job->finished) {
        ctx->active_jobs--;
    }

    job->active = false;

    //Wake the receiver after this job's cleanup has finished.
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
        write(STDERR_FILENO, "Privilege change failed\n", sizeof("Privilege change failed\n") - 1);
        _exit(126);
    }

    struct rlimit cpu = {(rlim_t)job->time_limit_sec, (rlim_t)job->time_limit_sec + 1};
    rlim_t bytes = (rlim_t)job->ram_mb * 1024 * 1024;
    struct rlimit ram = {bytes, bytes};
    struct rlimit processes = {JOB_NPROC_LIMIT, JOB_NPROC_LIMIT};
    struct rlimit core_files = {0, 0};

    if (setrlimit(RLIMIT_CPU, &cpu) != 0 || setrlimit(RLIMIT_AS, &ram) != 0 || setrlimit(RLIMIT_NPROC, &processes) != 0 || setrlimit(RLIMIT_CORE, &core_files) != 0) {
        write(STDERR_FILENO, "Resource limit setup failed\n", sizeof("Resource limit setup failed\n") - 1);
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
        //Look up nobody in the parent, before fork.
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

    double started = job_now();
    pid_t pid = fork();

    if (pid < 0) {
        return -1;
    }

    if (pid == 0) {
        setup_child_isolation(ctx, job, uid, gid);

        //The current interface provides an executable without extra arguments.
        char *args[] = {program, NULL};
        execvp(program, args);

        write(STDERR_FILENO, "Could not execute program\n", sizeof("Could not execute program\n") - 1);
        _exit(127);
    }

    //Parent and child both attempt this to avoid a scheduling race.
    setpgid(pid, pid);

    //Publish the PID only after preparing the complete slot.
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

int handle_job_message(WorkerContext *ctx, const char *message) {
    JobRequest request;

    //Use your existing parser.
    if (parse_job(message, &request) != 0) {
        return -1;
    }

    ActiveJob *job = alloc_job_slot(ctx, request.job_id);
    if (job == NULL) {
        return -1;
    }
    char tag[32];
    snprintf(tag, sizeof(tag), "WORKER %d", ctx->worker_id);
    log_line(tag, "Job %d ASSIGNED.", job->job_id);

    job->cores = request.cores;
    job->ram_mb = request.ram_mb;
    job->time_limit_sec = request.time_sec;
    job->gpu = request.gpu;

    snprintf(job->work_dir, sizeof(job->work_dir), "/tmp/osn_job_%d", job->job_id);
    snprintf(job->output_path, sizeof(job->output_path), "%s/output.log", job->work_dir);

    //Do not overwrite a directory belonging to another job or an earlier run.
    if (mkdir(job->work_dir, 0700) != 0) {
        release_job_slot(ctx, job);
        return -1;
    }

    char program[1200];
    bool uploaded = request.file_size > 0;

    if (uploaded) {
        //Use a fixed destination filename instead of a scheduler-provided path.
        snprintf(program, sizeof(program), "%s/program", job->work_dir);

        if (receive_job_binary(ctx, program, request.file_size) != 0) {
            goto failed;
        }
    } else {
        //Zero file_size means a direct command; no binary bytes follow.
        snprintf(program, sizeof(program), "%s", request.bin_path);
    }

    if (launch_job(ctx, job, program, uploaded) != 0) {
        goto failed;
    }

    return 0;

failed:
    if (job->output_fd >= 0) {
        close(job->output_fd);
    }

    remove_job_directory(job->work_dir);
    release_job_slot(ctx, job);
    return -1;
}

int memory_mb(unsigned long long bytes) {
    unsigned long long mb = bytes / 1048576ULL;

    if (bytes % 1048576ULL != 0) {
        mb++;
    }

    return mb > INT_MAX ? INT_MAX : (int)mb;
}

unsigned long long sample_job_usage(ActiveJob *job, long *faults, double *cpu_time) {
#ifdef __APPLE__
    struct proc_taskinfo info;

    if (proc_pidinfo(job->pid, PROC_PIDTASKINFO, 0, &info, sizeof(info)) != sizeof(info)) {
        return 0;
    }

    *faults = info.pti_faults;
    *cpu_time = (info.pti_total_user + info.pti_total_system) / 1000000000.0;
    return info.pti_resident_size;
#else
    char path[80], line[4096];
    snprintf(path, sizeof(path), "/proc/%ld/stat", (long)job->pid);

    FILE *file = fopen(path, "r");
    if (file == NULL) {
        return 0;
    }

    char *result = fgets(line, sizeof(line), file);
    fclose(file);

    if (result == NULL) {
        return 0;
    }

    //Process names may contain spaces; fields start after the final ')'.
    char *end = strrchr(line, ')');
    if (end == NULL) {
        return 0;
    }

    unsigned long long minor=0, major=0, user=0, system=0;
    long long pages=0;

    char *next;
    char *value = strtok_r(end + 1, " ", &next);

    for (int field=3; value != NULL && field<=24; field++) {
        if (field == 10) minor = strtoull(value, NULL, 10);
        if (field == 12) major = strtoull(value, NULL, 10);
        if (field == 14) user = strtoull(value, NULL, 10);
        if (field == 15) system = strtoull(value, NULL, 10);
        if (field == 24) pages = strtoll(value, NULL, 10);

        value = strtok_r(NULL, " ", &next);
    }

    *faults = minor + major > LONG_MAX ? LONG_MAX : (long)(minor + major);

    long ticks = sysconf(_SC_CLK_TCK);
    long page_size = sysconf(_SC_PAGESIZE);

    if (ticks > 0) {
        *cpu_time = ((double)user + (double)system) / ticks;
    }

    return pages > 0 && page_size > 0 ? (unsigned long long)pages * (unsigned long long)page_size : 0;
#endif
}

int stream_job_output(WorkerContext *ctx, ActiveJob *job) {
    struct stat info;

    if (fstat(job->output_fd, &info) != 0) {
        return -1;
    }

    off_t end = info.st_size;

    //Limit each running job's turn; flush everything after completion.
    if (!job->finished && end - job->output_offset > 65536) {
        end = job->output_offset + 65536;
    }

    char data[MSG_MAX_LEN];

    while (job->output_offset < end) {
        off_t remaining = end - job->output_offset;
        size_t amount = remaining < (off_t)sizeof(data) ? (size_t)remaining : sizeof(data);

        //pread does not change the file offset shared with the child.
        ssize_t count = pread(job->output_fd, data, amount, job->output_offset);

        if (count < 0 && errno == EINTR) {
            continue;
        }

        if (count <= 0) {
            return -1;
        }

        char header[80];
        snprintf(header, sizeof(header), "OUTPUT %d %zu", job->job_id, (size_t)count);

        if (send_job_message(ctx, header, data, (size_t)count) != 0) {
            return -1;
        }

        job->output_offset += count;
    }

    return 0;
}

void get_job_diagnosis(const ActiveJob *job, int status, char *reason, size_t capacity) {
    if (capacity == 0) {
        return;
    }

    reason[0] = '\0';

    //Explain actions taken by the worker before interpreting signal numbers.
    if (job->cancelled) {
        snprintf(reason, capacity, "Cancelled by scheduler");
        return;
    }

    if (job->timed_out || (WIFSIGNALED(status) && WTERMSIG(status) == SIGXCPU)) {
        snprintf(reason, capacity, "Wall-clock timeout exceeded (%ds limit)", job->time_limit_sec);
        return;
    }

    if (job->ram_exceeded) {
        snprintf(reason, capacity, "Memory limit exceeded (%dMB limit)", job->ram_mb);
        return;
    }

    if (WIFEXITED(status)) {
        int code = WEXITSTATUS(status);

        if (code == 127) {
            snprintf(reason, capacity, "Exited with code 127 (command not found or exec failed)");
        } else if (code != 0) {
            snprintf(reason, capacity, "Exited with code %d", code);
        }

        //An empty reason means successful completion.
        return;
    }

    if (WIFSIGNALED(status)) {
        int signal_number = WTERMSIG(status);
        const char *description = "Unknown signal";

        switch (signal_number) {
            case SIGSEGV:
                description = "SIGSEGV - Segmentation fault";
                break;
            case SIGFPE:
                description = "SIGFPE - Arithmetic exception";
                break;
            case SIGABRT:
                description = "SIGABRT - Aborted";
                break;
            case SIGILL:
                description = "SIGILL - Illegal instruction";
                break;
            case SIGBUS:
                description = "SIGBUS - Bus error";
                break;
            case SIGKILL:
                description = "SIGKILL - Killed";
                break;
            case SIGTERM:
                description = "SIGTERM - Termination requested";
                break;
            case SIGPIPE:
                description = "SIGPIPE - Broken pipe";
                break;
        }

        snprintf(reason, capacity, "Terminated by signal %d (%s)", signal_number, description);
        return;
    }

    snprintf(reason, capacity, "Unknown termination status");
}

void *monitor_jobs_loop(void *arg) {
    WorkerContext *ctx = arg;

    while (1) {
        pthread_mutex_lock(&ctx->jobs_lock);
        bool stopping = ctx->monitor_stopping;
        pthread_mutex_unlock(&ctx->jobs_lock);

        if (stopping) {
            return NULL;
        }

        for (int i=0; i<MAX_ACTIVE_JOBS; i++) {
            ActiveJob *job = &ctx->jobs[i];
            struct rusage usage = {0};
            int status = 0;

            pthread_mutex_lock(&ctx->jobs_lock);

            if (!job->active || job->pid <= 0) {
                pthread_mutex_unlock(&ctx->jobs_lock);
                continue;
            }

            //Only this thread reaps children while the session is active.
            pid_t result = wait4(job->pid, &status, WNOHANG, &usage);
            int saved_errno = errno;

            if (result == job->pid) {
                job->finished = true;
                ctx->active_jobs--;
            }
            //Read this flag while holding the lock used by cancel_job().
            bool cancelled = job->cancelled;
            bool preempted = job->preempted;
            pthread_mutex_unlock(&ctx->jobs_lock);

            if (result < 0) {
                if (saved_errno == EINTR) {
                    continue;
                }

                shutdown(ctx->sched_fd, SHUT_RDWR);
                return NULL;
            }

            double now = job_now();

            if (result == 0) {
                long faults = job->page_faults;
                double cpu_time = job->cpu_time;
                unsigned long long rss = sample_job_usage(job, &faults, &cpu_time);

                pthread_mutex_lock(&ctx->jobs_lock);

                job->cur_ram = memory_mb(rss);

                if (job->cur_ram > job->peak_ram) {
                    job->peak_ram = job->cur_ram;
                }

                job->page_faults = faults;
                job->cpu_time = cpu_time;

                pthread_mutex_unlock(&ctx->jobs_lock);

                //Wall-clock time also includes time spent sleeping.
                if (!job->timed_out && now - job->start_time >= job->time_limit_sec) {
                    job->timed_out = true;
                    kill(-job->pid, SIGKILL);
                }

#ifdef __APPLE__
                if (!job->ram_exceeded && rss > (unsigned long long)job->ram_mb * 1048576ULL) {
                    job->ram_exceeded = true;
                    kill(-job->pid, SIGKILL);
                }
#endif

                if (now - job->last_output >= 0.5) {
                    if (stream_job_output(ctx, job) != 0) {
                        shutdown(ctx->sched_fd, SHUT_RDWR);
                        return NULL;
                    }

                    job->last_output = now;
                }

                continue;
            }

            //Stop ordinary descendants left after the main process exits.
            kill(-job->pid, SIGKILL);

#ifdef __APPLE__
            int peak = memory_mb((unsigned long long)usage.ru_maxrss);
#else
            int peak = memory_mb((unsigned long long)usage.ru_maxrss * 1024ULL);
#endif

            if (peak > job->peak_ram) {
                job->peak_ram = peak;
            }

            //Send the final output before reporting DONE or FAIL.
            if (stream_job_output(ctx, job) != 0) {
                shutdown(ctx->sched_fd, SHUT_RDWR);
                return NULL;
            }

            int exit_code = WIFEXITED(status) ? WEXITSTATUS(status) : -1;
            char reason[160];
            get_job_diagnosis(job, status, reason, sizeof(reason));

            //The scheduler already marked a cancelled job CANCELLED.
            //Do not report it as a normal completion or failure.
            char tag[32];
            snprintf(tag, sizeof(tag), "WORKER %d", ctx->worker_id);

            if (!cancelled && !preempted) {
                char header[256];

                if (reason[0] == '\0') {
                    snprintf(header, sizeof(header), "DONE %d %d", job->job_id, job->peak_ram);
                } else {
                    snprintf(header, sizeof(header), "FAIL %d %d %d %s", job->job_id, exit_code, job->peak_ram, reason);
                }

                if (send_job_message(ctx, header, NULL, 0) != 0) {
                    return NULL;
                }

                if (reason[0] == '\0') {
                    log_line(tag, "Job %d COMPLETED.", job->job_id);
                } else {
                    log_line(tag, "Job %d FAILED. Diagnosis: %s", job->job_id, reason);
                }
            } else if (preempted) {
                log_line(tag, "Job %d PREEMPTED. Process reaped.", job->job_id);
            } else {
                log_line(tag, "Job %d CANCELLED. Process reaped.", job->job_id);
            }

            close(job->output_fd);
            job->output_fd = -1;

            if (remove_job_directory(job->work_dir) != 0) {
                log_line("WORKER", "Could not fully clean job %d.", job->job_id);
            }

            release_job_slot(ctx, job);
        }

        poll(NULL, 0, 100);
    }
}

//wake a preemption waiter, including when the monitor exits on an error.
void *monitor_jobs(void *arg) {
    WorkerContext *ctx = arg;
    monitor_jobs_loop(arg);

    pthread_mutex_lock(&ctx->jobs_lock);
    ctx->monitor_stopping = true;
    pthread_cond_broadcast(&ctx->jobs_changed);
    pthread_mutex_unlock(&ctx->jobs_lock);

    return NULL;
}

int start_job_monitor(WorkerContext *ctx) {
    //A blocked output send should not hang the worker indefinitely.
    struct timeval timeout = {.tv_sec = 1, .tv_usec = 0};

    if (setsockopt(ctx->sched_fd, SOL_SOCKET, SO_SNDTIMEO, &timeout, sizeof(timeout)) != 0) {
        return -1;
    }

    pthread_mutex_lock(&ctx->jobs_lock);
    ctx->monitor_stopping = false;
    pthread_mutex_unlock(&ctx->jobs_lock);

    return pthread_create(&ctx->monitor_thread, NULL, monitor_jobs, ctx) == 0 ? 0 : -1;
}

void stop_job_monitor(WorkerContext *ctx) {
    pthread_mutex_lock(&ctx->jobs_lock);
    ctx->monitor_stopping = true;
    pthread_mutex_unlock(&ctx->jobs_lock);

    pthread_join(ctx->monitor_thread, NULL);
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
}

int send_worker_heartbeat(WorkerContext *ctx, double load) {
    char message[MSG_MAX_LEN];

    pthread_mutex_lock(&ctx->jobs_lock);

    int used = snprintf(message, sizeof(message), "HEARTBEAT %.2f %d", load, ctx->active_jobs);

    for (int i=0; i<MAX_ACTIVE_JOBS; i++) {
        ActiveJob *job = &ctx->jobs[i];

        if (!job->active || job->pid <= 0 || job->finished) {
            continue;
        }

        int written = snprintf(message + used, sizeof(message) - (size_t)used, " %d %d %ld %.3f", job->job_id, job->cur_ram, job->page_faults, job->cpu_time);

        if (written < 0 || (size_t)written >= sizeof(message) - (size_t)used) {
            pthread_mutex_unlock(&ctx->jobs_lock);
            shutdown(ctx->sched_fd, SHUT_RDWR);
            return -1;
        }

        used += written;
    }

    pthread_mutex_unlock(&ctx->jobs_lock);
    return send_job_message(ctx, message, NULL, 0);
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