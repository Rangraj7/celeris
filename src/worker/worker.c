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
volatile sig_atomic_t drain_requested = 0;

//Signal handlers should only set a flag, not log or acquire mutexes.
void request_drain_signal(int signum) {
    (void)signum;
    drain_requested = 1;
}

//send heartbeats even when main is waiting for messages
void* send_heartbeats(void* arg) {
    WorkerContext *ctx = arg;
    int sock = ctx->sched_fd;
    long cores = sysconf(_SC_NPROCESSORS_ONLN);
    if (cores <= 0) {
        cores = 1;
    }

    while(1){
        pthread_mutex_lock(&ctx->jobs_lock);
        bool stopping = ctx->heartbeat_stopping;
        pthread_mutex_unlock(&ctx->jobs_lock);

        if (stopping) {
            return NULL;
        }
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

//Returns 1 for a complete message, 0 for incomplete input, -1 for an error.
int read_worker_message(msg_reader_t *reader, char *message, size_t capacity) {
    if (memchr(reader->data,'\n',reader->len)==NULL) {
        if (reader->len==sizeof(reader->data)) return -1;

        ssize_t n=recv(reader->sock,reader->data+reader->len,sizeof(reader->data)-reader->len,MSG_DONTWAIT);

        if (n<0) {
            if (errno==EINTR || errno==EAGAIN || errno==EWOULDBLOCK) return 0;
            return -1;
        }

        if (n==0) return -1;

        reader->len+=(size_t)n;
    }

    if (memchr(reader->data,'\n',reader->len)==NULL) {
        return reader->len==sizeof(reader->data)?-1:0;
    }

    //A complete header is buffered, so recv_msg will not block.
    return recv_msg(reader,message,capacity)==1?1:-1;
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

    if (pthread_cond_init(&ctx.jobs_changed, NULL) != 0) {
        pthread_mutex_destroy(&ctx.jobs_lock);
        pthread_mutex_destroy(&ctx.send_lock);
        fprintf(stderr, "Could not initialize job condition variable.\n");
        return 1;
    }

    struct sigaction action;
    memset(&action, 0, sizeof(action));
    action.sa_handler = request_drain_signal;
    sigemptyset(&action.sa_mask);

    if (sigaction(SIGINT, &action, NULL) != 0) {
        log_line("WORKER", "Could not install SIGINT handler.");
        return 1;
    }

    if (!ctx.is_root) {
        log_line("WORKER", "Warning: not running as root; jobs will run without privilege-dropping.");
    }

    clamp_hardware_limits(&ctx);

    log_line("WORKER", "Initialized (Cores: %d, RAM: %dMB, GPU: %d, Discovery UDP: %d)",ctx.cores, ctx.ram_mb, ctx.gpu, ctx.discovery_port);

    if (wcache_init(&ctx.cache)!=0) {
        log_line("WORKER","Could not initialize cache; check OSN_CACHE_DIR and OSN_CACHE_SIZE_MB.");
        return 1;
    }
    bool registered_before = false;
    while(1){
        if (drain_requested) {
            break;
        }
        char scheduler_ip[64];
        int scheduler_port;

        //trying auto discovery first
        if (discover_scheduler(&ctx, scheduler_ip, &scheduler_port) != 0) {
            if (drain_requested) {
                break;
            }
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
            if (drain_requested) {
                break;
            }
            log_line("WORKER", "Connection or registration failed.");
            if (!registered_before) {
                return 1;
            }
            log_line("WORKER", "Retrying connection in 1 second...");
            sleep(1);
            continue;
        }
        //Previous jobs have been stopped before reconnecting, so a rescan is safe.
        if ((registered_before && wcache_scan_dir(&ctx.cache)!=0) || send_cache_list(&ctx,1)!=0) {
            close(ctx.sched_fd);
            ctx.sched_fd=-1;
            ctx.worker_id=-1;
            if (!registered_before) return 1;
            sleep(1);
            continue;
        }
        registered_before = true;
        
        char tag[32];
        snprintf(tag, sizeof(tag), "WORKER %d", ctx.worker_id);
        log_line(tag, "Registered successfully. Waiting for jobs.");
        pthread_mutex_lock(&ctx.jobs_lock);
        ctx.heartbeat_stopping = false;
        pthread_mutex_unlock(&ctx.jobs_lock);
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
        char command[64];

        size_t command_length = 0;
        bool command_too_long = false;
        bool stdin_open = true;
        bool draining = false;
        bool drained = false;
        double last_message = job_now();

        while (1) {
            if (drain_requested && !draining) {
                if (begin_worker_drain(&ctx) != 0) {
                    log_line(tag, "Could not notify scheduler about draining.");
                    break;
                }

                draining = true;
                last_message = job_now();
                log_line(tag, "Draining initiated locally.");
            }

            //recv_msg may already have buffered another complete message.
            bool buffered_message = memchr(ctx.reader.data, '\n', ctx.reader.len) != NULL;

            struct pollfd fds[2] = {
                {ctx.sched_fd, POLLIN, 0},
                {stdin_open ? STDIN_FILENO : -1, POLLIN, 0}
            };

            int ready = poll(fds, 2, buffered_message ? 0 : 200);

            if (ready < 0) {
                if (errno == EINTR) {
                    continue;
                }

                log_line(tag, "Could not poll worker inputs.");
                break;
            }

                        if (buffered_message || (fds[0].revents & (POLLIN | POLLHUP | POLLERR | POLLNVAL))) {
                int received=read_worker_message(&ctx.reader,message,sizeof(message));

                if (received<0) {
                    drained = draining && !worker_jobs_pending(&ctx);
                    break;
                }

                if (received==1) {
                    if(strncmp(message,"CHECKPOINT ",11)==0){
                        if (receive_job_checkpoint(&ctx,message)!=0) {
                            log_line(tag,"Could not receive checkpoint.");
                            break;
                        }
                    }else if(strncmp(message,"JOB ",4)==0 || strncmp(message,"JOB_CACHED ",11)==0){
                        //An assignment sent before DRAIN may still arrive.
                        if (handle_job_message(&ctx,message)!=0) {
                            log_line(tag,"Could not receive or start job.");
                            break;
                        }
                    }else if(strncmp(message,"CANCEL ",7)==0 || strncmp(message,"PREEMPT ",8)==0 || strncmp(message,"MIGRATE ",8)==0){
                        bool preempting=strncmp(message,"PREEMPT ",8)==0;
                        bool migrating=strncmp(message,"MIGRATE ",8)==0;

                        const char *action_name="CANCEL";
                        if (preempting) action_name="PREEMPT";
                        if (migrating) action_name="MIGRATE";

                        const char *text=message+((preempting || migrating)?8:7);
                        char *end;

                        errno=0;
                        long long job_id=strtoll(text,&end,10);

                        if (errno!=0 || end==text || *end!='\0' || job_id<1 || job_id>INT_MAX) {
                            log_line(tag,"Invalid %s message: %s",action_name,message);
                            continue;
                        }

                        int result;

                        if (migrating) result=migrate_job(&ctx,(int)job_id);
                        else if (preempting) result=preempt_job(&ctx,(int)job_id);
                        else result=cancel_job(&ctx,(int)job_id);

                        if (result<0) {
                            log_line(tag,"Could not process %s for job %d.",action_name,(int)job_id);
                            break;
                        }

                        if (result==1) {
                            log_line(tag,"Job %d is no longer running here.",(int)job_id);
                        }
                    }else{
                        log_line(tag,"Received: %s",message);
                    }

                    last_message = job_now();
                }
            }

            if (stdin_open && (fds[1].revents & (POLLIN | POLLHUP))) {
                char input[64];
                ssize_t count = read(STDIN_FILENO, input, sizeof(input));

                if (count == 0) {
                    stdin_open = false;
                } else if (count < 0) {
                    if (errno != EINTR) {
                        stdin_open = false;
                    }
                } else {
                    for (ssize_t i=0; i<count; i++) {
                        if (input[i] == '\n') {
                            command[command_length] = '\0';

                            if (!command_too_long && strcmp(command, "drain") == 0) {
                                drain_requested = 1;
                            }

                            command_length = 0;
                            command_too_long = false;
                        } else if (input[i] != '\r') {
                            if (command_length < sizeof(command) - 1) {
                                command[command_length++] = input[i];
                            } else {
                                command_too_long = true;
                            }
                        }
                    }
                }
            }

            if (fds[1].revents & (POLLERR | POLLNVAL)) {
                stdin_open = false;
            }

            //Allow already-dispatched messages a quiet interval before closing.
            //An active slot also covers final output, result reporting and cleanup.
            if (draining && !worker_jobs_pending(&ctx) && ctx.reader.len == 0 && job_now() - last_message >= 1.0) {
                drained = true;
                break;
            }
        }
        pthread_mutex_lock(&ctx.jobs_lock);
        ctx.heartbeat_stopping = true;
        pthread_mutex_unlock(&ctx.jobs_lock);

        //On unexpected disconnection, wake any sender blocked on the socket.
        //On a completed drain, leave the socket open until senders have stopped.
        if (!drained) {
            shutdown(ctx.sched_fd, SHUT_RDWR);
        }

        pthread_join(heartbeat_thread, NULL);
        stop_job_monitor(&ctx);

        if (!drained) {
            //Connection failure still follows the existing kill/reap cleanup path.
            kill_all_jobs(&ctx);
        }

        close(ctx.sched_fd);
        ctx.sched_fd = -1;
        ctx.worker_id = -1;

        if (drained) {
            log_line(tag, "Drain complete (0 active jobs). Exiting gracefully.");
            break;
        }

        if (drain_requested) {
            log_line(tag, "Connection lost while draining. Remaining jobs stopped; exiting.");
            break;
        }

        log_line(tag, "Disconnected. Searching for scheduler again.");
    }
    discard_job_checkpoint(&ctx,0);
    wcache_destroy(&ctx.cache);
    pthread_cond_destroy(&ctx.jobs_changed);
    pthread_mutex_destroy(&ctx.jobs_lock);
    pthread_mutex_destroy(&ctx.send_lock);
    return 0;
}