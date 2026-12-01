#define _DEFAULT_SOURCE

#define _POSIX_C_SOURCE 200809L
#include"../../include/msg.h" //updated receive and send funcs
#include "worker.h"
#include "../../include/utils.h"

#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>
#ifdef __APPLE__
#include <sys/sysctl.h>
#endif
#include<errno.h>
#include<limits.h>
#include <stdint.h>
#include <sys/socket.h>
#include <arpa/inet.h>
#include <poll.h>
#include <signal.h>
#include<pthread.h>

//send heartbeats even when main is waiting for messages
void* send_heartbeats(void* arg) {
    WorkerContext *ctx = arg;
    int sock = ctx->sched_fd;
    long cores = sysconf(_SC_NPROCESSORS_ONLN);
    if (cores <= 0) {
        cores = 1;
    }

    while(1){
        double load = 0;
        if (getloadavg(&load, 1) != 1) {
            load = 0;
        }
        load = (load / cores) * 100;
        if (load > 100) {
            load = 100;
        }
        if (load < 0) {
            load = 0;
        }
        //Send actual running jobs and their usage using the shared send lock.
        if (send_worker_heartbeat(ctx, load) < 0) {
            //wake main if it is waiting in recv_msg()
            shutdown(sock, SHUT_RDWR);
            return NULL;
        }
        sleep(2);
    }
}

int parse_args(int argc, char **argv, WorkerContext *ctx) {
    memset(ctx, 0, sizeof(*ctx));
    ctx->worker_id = -1;
    ctx->sched_fd = -1;
    ctx->state = WORKER_ALIVE;
    ctx->discovery_port = DEFAULT_DISCOVERY_PORT;
    ctx->is_root = (geteuid() == 0);

    int i=1;
    if (i < argc && argv[i][0] != '-') {
        if (i + 1 >= argc ||
            strlen(argv[i]) >= sizeof(ctx->fallback_ip)) {
            return -1;
        }
        strcpy(ctx->fallback_ip, argv[i++]);
        struct in_addr checked_ip;
        if (inet_pton(AF_INET, ctx->fallback_ip, &checked_ip) != 1) {
            fprintf(stderr,"Invalid fallback IPv4 address: %s\n",ctx->fallback_ip);
            return -1;
        }

        const char *port_text = argv[i++];
        char *end;
        errno = 0;

        long long port = strtoll(port_text, &end, 10);
        if (errno != 0 || end == port_text || *end != '\0' || port < 1 || port > 65535)
            return -1;

        ctx->fallback_port = (int)port;
        ctx->has_fallback = true;
    }

    bool cores_seen = false, ram_seen = false, gpu_seen = false, port_seen = false;
    while (i < argc) {
        const char *flag = argv[i++];
        if (i >= argc) {
            return -1;  //missing value after flag
        }

        const char *value = argv[i++];
        int *destination;
        int min = 1;
        int max = INT_MAX;

        if (strcmp(flag, "-cores") == 0)
        {
            if(cores_seen){
                return -1;
            }
            cores_seen = true;
            destination = &ctx->cores;
        }
        else if (strcmp(flag, "-ram") == 0)
        {
            if(ram_seen){
                return -1;
            }
            ram_seen = true;
            destination = &ctx->ram_mb;
        }
        else if (strcmp(flag, "-gpu") == 0)
        {
            if(gpu_seen){
                return -1;
            }
            gpu_seen = true;
            destination = &ctx->gpu;
            min = 0;
        }
        else if (strcmp(flag, "-discovery-port") == 0)
        {
            if(port_seen){
                return -1;
            }
            port_seen = true;
            destination = &ctx->discovery_port;
            max = 65535;
        }
        else
        {
            return -1;  // unknown flag
        }

        char *end;
        errno = 0;
        long long number = strtoll(value, &end, 10);
        if(errno!=0 || end==value || number<min || number>max || (*end)!='\0')
            return -1;

        *destination = (int)number;
    }

    if (ctx->cores <= 0 || ctx->ram_mb <= 0) {
        return -1;  //required flags missing
    }
    return 0;
}

void clamp_hardware_limits(WorkerContext *ctx) {
    long real_cores = sysconf(_SC_NPROCESSORS_ONLN);
    if (real_cores <= 0) {
        log_line("WORKER", "Could not find CPU core count.");
        exit(1);
    }
     if (ctx->cores > real_cores) {
        log_line("WORKER","Warning: requested %d cores, but only %ld available. Clamping.",ctx->cores, real_cores);
        ctx->cores = (int)real_cores;
    }

    uint64_t ram_bytes;
    #ifdef __APPLE__
        size_t size = sizeof(ram_bytes);
        if (sysctlbyname("hw.memsize", &ram_bytes, &size, NULL, 0) != 0) {
            log_line("WORKER", "Could not find RAM size.");
            exit(1);
        }
    #else
        long pages = sysconf(_SC_PHYS_PAGES);
        long page_size = sysconf(_SC_PAGESIZE);
        if (pages <= 0 || page_size <= 0) {
            log_line("WORKER", "Could not find RAM size.");
            exit(1);
        }

        ram_bytes = (uint64_t)pages * (uint64_t)page_size;
    #endif
        //convert bytes to MB
        uint64_t real_ram_mb = ram_bytes / (1024ULL * 1024ULL);
        if (real_ram_mb == 0) {
            log_line("WORKER", "Invalid RAM size.");
            exit(1);
        }

        if ((uint64_t)ctx->ram_mb > real_ram_mb) {
            log_line("WORKER","Warning: requested %dMB RAM, but only %lluMB available. Clamping.",ctx->ram_mb, (unsigned long long)real_ram_mb);
            ctx->ram_mb = (int)real_ram_mb;
        }
}

int main(int argc, char **argv) {
    WorkerContext ctx;

    if (parse_args(argc, argv, &ctx) != 0) {
        fprintf(stderr,
                "Usage: ./worker [<scheduler_ip> <scheduler_port>] "
                "-cores <num> -ram <MB> [-gpu <num>] [-discovery-port <port>]\n");
        return 1;
    }
    //Initialize after parse_args(), because parse_args clears ctx.
    if (pthread_mutex_init(&ctx.send_lock, NULL) != 0) {
        fprintf(stderr, "Could not initialize send lock.\n");
        return 1;
    }
    if (pthread_mutex_init(&ctx.jobs_lock, NULL) != 0) {
        pthread_mutex_destroy(&ctx.send_lock);
        fprintf(stderr, "Could not initialize jobs lock.\n");
        return 1;
    }

    if (!ctx.is_root) {
        log_line("WORKER", "Warning: not running as root; jobs will run without privilege-dropping.");
    }

    clamp_hardware_limits(&ctx);

    log_line("WORKER", "Initialized (Cores: %d, RAM: %dMB, GPU: %d, Discovery UDP: %d)",ctx.cores, ctx.ram_mb, ctx.gpu, ctx.discovery_port);

    bool registered_before = false;
    while(1){
        char scheduler_ip[64];
        int scheduler_port;

        //trying auto discovery first
        if (discover_scheduler(&ctx, scheduler_ip, &scheduler_port) != 0) {
            if (!ctx.has_fallback) {
                log_line("WORKER","Discovery failed and no fallback was provided.");
                if (!registered_before) {
                    return 1;
                }
                log_line("WORKER", "Retrying discovery in 1 second...");
                sleep(1);
                continue;
            }
            strcpy(scheduler_ip, ctx.fallback_ip);
            scheduler_port = ctx.fallback_port;
            log_line("WORKER", "Discovery failed; using fallback %s:%d.",scheduler_ip, scheduler_port);
        }

        //connect and receive worker ID
        if (connect_and_register(&ctx, scheduler_ip,scheduler_port, &ctx.reader) != 0) {
            log_line("WORKER", "Connection or registration failed.");
            if (!registered_before) {
                return 1;
            }
            log_line("WORKER", "Retrying connection in 1 second...");
            sleep(1);
            continue;
        }
        registered_before = true;
        
        char tag[32];
        snprintf(tag, sizeof(tag), "WORKER %d", ctx.worker_id);
        log_line(tag, "Registered successfully. Waiting for jobs.");
        if (start_job_monitor(&ctx) != 0) {
            log_line(tag, "Could not start job monitor.");
            close(ctx.sched_fd);
            return 1;
        }
        pthread_t heartbeat_thread;
        if (pthread_create(&heartbeat_thread, NULL, send_heartbeats, &ctx) != 0) {
            log_line(tag, "Could not start heartbeat thread.");
            stop_job_monitor(&ctx);
            kill_all_jobs(&ctx);
            close(ctx.sched_fd);
            return 1;
        }

        //For this part, just print received instructions
        //Receive job assignments and cancellation requests.
        char message[MSG_MAX_LEN];

        while (recv_msg(&ctx.reader, message, sizeof(message)) == 1) {
            if(strncmp(message, "JOB ", 4)==0){
                if (handle_job_message(&ctx, message) != 0) {
                    log_line(tag, "Could not receive or start job.");
                    //A failed transfer may leave binary bytes; reconnect.
                    break;
                }
            }else if(strncmp(message, "CANCEL ", 7)==0){
                const char *text = message + 7;
                char *end;
                errno = 0;

                long long job_id = strtoll(text, &end, 10);

                if (errno != 0 || end == text || *end != '\0' || job_id < 1 || job_id > INT_MAX) {
                    log_line(tag, "Invalid CANCEL message: %s", message);
                    continue;
                }

                int result = cancel_job(&ctx, (int)job_id);

                if (result < 0) {
                    log_line(tag, "Could not cancel job %d.", (int)job_id);
                    break;
                }

                if (result == 1) {
                    log_line(tag, "Job %d is no longer running here.", (int)job_id);
                }
            }else{
                log_line(tag, "Received: %s", message);
            }
        }
        log_line(tag, "Disconnected. Searching for scheduler again.");

        //stop the sender before this socket is closed or replaced
        shutdown(ctx.sched_fd, SHUT_RDWR);
        pthread_join(heartbeat_thread, NULL);
        stop_job_monitor(&ctx);

        //monitor stopped, so cleanup cannot race with its wait4().
        kill_all_jobs(&ctx);
        close(ctx.sched_fd);
        ctx.sched_fd = -1;
        ctx.worker_id = -1;
    }
    
}