#define _POSIX_C_SOURCE 200809L
#include "msg.h"
#include <string.h>
#include <pthread.h>
#include <errno.h>
#include <time.h>
#include <signal.h>
#include <sys/stat.h>
#include "utils.h"
#include "./udp.h"
#include "./tcp.h"
#include "./worker.h"
#include "./worker_vector.h"
#include "./job_queue.h"

int disc_port = 9999;
int port;
int algo; // 0 = fifo, 1 = priority
int disc_sock;
int sock;
pthread_t disc_thr, sched_thr;
WorkerVector *worker_vec;
JobQueue *queue = NULL;
pthread_mutex_t worker_vec_mut, sched_mut;
pthread_cond_t sched_cond;

typedef struct {
    int worker_id;
    WorkerSock *sock;
    msg_reader_t reader;
} worker_args_t;

typedef struct {
    int conn_sock;
    char user[256];
    msg_reader_t reader;
} client_args_t;

void* discovery_thread(void* arg);
void* handle_connection(void* arg);
void* handle_worker(void* arg);
void* handle_client(void* arg);
void* scheduler_thread(void* arg);
void wakeup_scheduler(void);
void run_fifo(void);
void run_prio(void);
void send_job_to_worker(WorkerSock *ws, int worker_id, Job job);

int main(int argc, char** argv) {
    signal(SIGPIPE, SIG_IGN);
    if (argc != 3 && argc != 5) {
        error("scheduler: invalid arguments");
    }
    sscanf(argv[1], "%d", &port);
    if (!strcmp(argv[2], "FIFO")) algo = 0;
    else if (!strcmp(argv[2], "PRIORITY")) algo = 1;
    else error("scheduler: invalid scheduling algorithm");
    if (argc == 5) {
        if (!strcmp(argv[3], "-discovery-port")) {
            sscanf(argv[4], "%d", &disc_port);
        } else {
            error("scheduler: invalid arguments");
        }
    }
    disc_sock = get_discovery_socket(disc_port);
    sock = get_tcp_socket(port);
    worker_vec = new_worker_vector();
    init_queue();
    pthread_mutex_init(&worker_vec_mut, NULL);
    pthread_mutex_init(&sched_mut, NULL);
    pthread_cond_init(&sched_cond, NULL);
    pthread_create(&disc_thr, NULL, discovery_thread, NULL);
    pthread_create(&sched_thr, NULL, scheduler_thread, NULL);
    pthread_detach(disc_thr);
    pthread_detach(sched_thr);
    printf("[SCHEDULER] Started on port %d. Algorithm: %s\n", port, algo == 0 ? "FIFO" : "PRIORITY");
    printf("[SCHEDULER] Discovery responder listening on UDP port %d.\n", disc_port);
    printf("[SCHEDULER] Listening for incoming connections...\n");
    while (1) {
        struct sockaddr_in saddr;
        socklen_t slen = sizeof(saddr);
        int conn_sock = accept(sock, (struct sockaddr*)&saddr, &slen);
        if (conn_sock < 0) {
            if (errno == EINTR) continue;
            error("scheduler: accept error");
        }
        int *conn_sock_ptr = malloc(sizeof(int));
        *conn_sock_ptr = conn_sock;
        pthread_t thr;
        pthread_create(&thr, NULL, handle_connection, conn_sock_ptr);
        pthread_detach(thr);
    }
    return 0;
}

void get_local_ip(char* buf, struct sockaddr_in* addr, size_t buf_len) {
    sprintf(buf, "127.0.0.1");
    int tmp = socket(AF_INET, SOCK_DGRAM, 0);
    if (tmp < 0) return;
    if (connect(tmp, (const struct sockaddr *)addr, sizeof(*addr)) == 0) {
        struct sockaddr_in local_addr;
        socklen_t len = sizeof(local_addr);
        if (getsockname(tmp, (struct sockaddr *)&local_addr, &len) == 0) {
            inet_ntop(AF_INET, &local_addr.sin_addr, buf, buf_len);
        }
    }
    close(tmp);
}

void* discovery_thread(void* arg) {
    (void)arg;
    char buf[256];
    while (1) {
        struct sockaddr_in saddr;
        socklen_t slen = sizeof(saddr);
        memset(&saddr, 0, slen);
        if (recv_udp_msg(disc_sock, buf, sizeof(buf), &saddr, &slen) < 0) {
            error("scheduler: recv error");
        }
        if (!strcmp(buf, "WORKER CON") || !strcmp(buf, "CLIENT CON")) {
            char ip[INET_ADDRSTRLEN+1];
            get_local_ip(ip, &saddr, sizeof(ip)-1);
            send_udp_msg(disc_sock, &saddr, slen, "SCHEDULER %s %d", ip, port);
        }
    }
    return NULL;
}

void* handle_connection(void* arg) {
    int conn_sock = *(int*)arg;
    free(arg);
    msg_reader_t reader;
    msg_reader_init(&reader, conn_sock);
    char buf[256];
    if (!recv_msg(&reader, buf, sizeof(buf))) {
        close(conn_sock);
        return NULL;
    }
    char *sptr;
    char *tok = strtok_r(buf, " ", &sptr);
    if (tok != NULL && !strcmp(tok, "WORKER")) {
        tok = strtok_r(NULL, " ", &sptr);
        if (tok != NULL && !strcmp(tok, "SETUP")) {
            tok = strtok_r(NULL, " ", &sptr);
            int cores, ram, gpu;
            if (tok != NULL) {
                sscanf(tok, "%d", &cores);
                tok = strtok_r(NULL, " ", &sptr);
                if (tok != NULL) {
                    sscanf(tok, "%d", &ram);
                    tok = strtok_r(NULL, " ", &sptr);
                    if (tok != NULL) {
                        sscanf(tok, "%d", &gpu);
                        WorkerSock *ws = worker_sock_create(conn_sock);
                        if (!ws) {
                            close(conn_sock);
                            return NULL;
                        }
                        pthread_mutex_lock(&worker_vec_mut);
                        Worker worker = {
                            .id = (int)worker_vec->size + 1,
                            .cores = cores,
                            .ram = ram,
                            .gpu = gpu,
                            .free_cores = cores,
                            .free_ram = ram,
                            .free_gpu = gpu,
                            .jobs = 0,
                            .state = ALIVE,
                            .sock = ws
                        };
                        if (send_msg(conn_sock, "SCHEDULER %d", worker.id) < 0) {
                            pthread_mutex_unlock(&worker_vec_mut);
                            worker_sock_close(ws);
                            worker_sock_release(ws);
                            return NULL;
                        }
                        worker_sock_retain(ws);
                        push_back(worker_vec, worker);
                        pthread_mutex_unlock(&worker_vec_mut);
                        wakeup_scheduler();
                        printf("[SCHEDULER] Worker %d connected. Cores: %d, RAM: %dMB, GPU: %d\n",
                               worker.id, worker.cores, worker.ram, worker.gpu);
                        worker_args_t* args = malloc(sizeof(worker_args_t));
                        args->worker_id = worker.id;
                        args->sock = ws;
                        args->reader = reader;
                        pthread_t thr;
                        pthread_create(&thr, NULL, handle_worker, args);
                        pthread_detach(thr);
                        return NULL;
                    }
                }
            }
        }
    } else if (tok != NULL && !strcmp(tok, "CLIENT")) {
        tok = strtok_r(NULL, " ", &sptr);
        if (tok != NULL && !strcmp(tok, "USER")) {
            tok = strtok_r(NULL, " ", &sptr);
            if (tok != NULL) {
                printf("[SCHEDULER] Client '%s' connected.\n", tok);
                client_args_t* args = malloc(sizeof(client_args_t));
                args->conn_sock = conn_sock;
                strcpy(args->user, tok);
                args->reader = reader;
                pthread_t thr;
                pthread_create(&thr, NULL, handle_client, args);
                pthread_detach(thr);
                return NULL;
            }
        }
    }
    close(conn_sock);
    return NULL;
}

void* handle_worker(void* arg) {
    worker_args_t* args = (worker_args_t*)arg;
    int worker_id = args->worker_id;
    WorkerSock *ws = args->sock;
    msg_reader_t reader = args->reader;
    int conn_sock = reader.sock;
    free(args);
    char buf[MSG_MAX_LEN];
    char tmp[MSG_MAX_LEN];
    while (recv_msg(&reader, buf, sizeof(buf))) {
        strcpy(tmp, buf);
        char *sptr;
        char *tok = strtok_r(tmp, " ", &sptr);
        (void)tok;
    }
    WorkerSock *vec_ws = NULL;
    pthread_mutex_lock(&worker_vec_mut);
    for (size_t i = 0; i < worker_vec->size; i++) {
        if (worker_vec->workers[i].id == worker_id) {
            worker_vec->workers[i].state = DEAD;
            vec_ws = worker_vec->workers[i].sock;
            worker_vec->workers[i].sock = NULL;
            break;
        }
    }
    pthread_mutex_unlock(&worker_vec_mut);
    shutdown(conn_sock, SHUT_RDWR);
    worker_sock_close(ws);
    worker_sock_release(vec_ws);
    worker_sock_release(ws);
    printf("[SCHEDULER] Worker %d disconnected.\n", worker_id);
    return NULL;
}

void* handle_client(void* arg) {
    client_args_t* args = (client_args_t*)arg;
    int conn_sock = args->conn_sock;
    char user[256];
    strcpy(user, args->user);
    msg_reader_t reader = args->reader;
    free(args);
    char buf[MSG_MAX_LEN];
    char tmp[MSG_MAX_LEN];
    if (send_msg(conn_sock, "SCHEDULER LOGIN") < 0) {
        close(conn_sock);
        return NULL;
    }
    while (recv_msg(&reader, buf, sizeof(buf))) {
        strcpy(tmp, buf);
        char *sptr;
        char *tok = strtok_r(tmp, " ", &sptr);
        if (tok != NULL && !strcmp(tok, "SUBMIT")) {
            Job job;
            sscanf(buf, "SUBMIT %1023s %d %d %d %d %d", job.bin, &job.cores, &job.ram, &job.time, &job.prio, &job.gpu);
            job.state = QUEUED;
            job.queued_at = time(NULL);
            strcpy(job.user, user);
            if (add_job(&job) < 0) {
                if (send_msg(conn_sock, "QUEUE_FULL") < 0) break;
            } else {
                wakeup_scheduler();
                if (send_msg(conn_sock, "JOB %d", job.job_id) < 0) break;
            }
        } else if (tok != NULL && !strcmp(tok, "NODES")) {
            pthread_mutex_lock(&worker_vec_mut);
            size_t count = worker_vec->size;
            Worker *snap = count > 0 ? malloc(count * sizeof(Worker)) : NULL;
            if (snap) {
                memcpy(snap, worker_vec->workers, count * sizeof(Worker));
            }
            pthread_mutex_unlock(&worker_vec_mut);
            int err = 0;
            if (count > 0 && !snap) {
                err = 1;
            } else if (send_msg(conn_sock, "WORKERS %d", (int)count) < 0) {
                err = 1;
            } else {
                for (size_t i = 0; i < count; i++) {
                    Worker *w = &snap[i];
                    state_to_str(w->state, buf);
                    if (send_msg(conn_sock, "%d %s %d %d %d %d %d %d %d",
                                 w->id, buf, w->free_cores, w->cores,
                                 w->free_ram, w->ram, w->free_gpu, w->gpu, w->jobs) < 0) {
                        err = 1;
                        break;
                    }
                }
            }
            free(snap);
            if (err) break;
        }
    }
    close(conn_sock);
    printf("[SCHEDULER] Client %s disconnected.\n", user);
    return NULL;
}

void wakeup_scheduler(void) {
    pthread_mutex_lock(&sched_mut);
    pthread_cond_signal(&sched_cond);
    pthread_mutex_unlock(&sched_mut);
}

void* scheduler_thread(void* arg) {
    (void)arg;
    while (1) {
        // wakes up at least once per second
        struct timespec ts;
        clock_gettime(CLOCK_REALTIME, &ts);
        ts.tv_sec += 1;
        pthread_mutex_lock(&sched_mut);
        pthread_cond_timedwait(&sched_cond, &sched_mut, &ts);
        pthread_mutex_unlock(&sched_mut);
        if (algo == 0) {
            run_fifo();
        } else if (algo == 1) {
            run_prio();
        }
    }
    return NULL;
}

void run_fifo(void) {
    while (1) {
        pthread_mutex_lock(&queue->mut);
        if (queue->size == 0) {
            pthread_mutex_unlock(&queue->mut);
            break;
        }
        Job *job = &queue->jobs[0];
        int worker_ind = -1;
        pthread_mutex_lock(&worker_vec_mut);
        for (size_t i = 0; i < worker_vec->size; i++) {
            Worker *w = &worker_vec->workers[i];
            if (w->state == ALIVE && w->sock != NULL &&
                w->free_cores >= job->cores && w->free_ram >= job->ram && w->free_gpu >= job->gpu) {
                worker_ind = (int)i;
                break;
            }
        }
        if (worker_ind == -1) {
            pthread_mutex_unlock(&worker_vec_mut);
            pthread_mutex_unlock(&queue->mut);
            break;
        }
        Worker *w = &worker_vec->workers[worker_ind];
        w->free_cores -= job->cores;
        w->free_ram -= job->ram;
        w->free_gpu -= job->gpu;
        w->jobs++;
        WorkerSock *ws = w->sock;
        worker_sock_retain(ws);
        int worker_id = w->id;
        Job cur_job = remove_job_at(0);
        cur_job.state = RUNNING;
        pthread_mutex_unlock(&worker_vec_mut);
        pthread_mutex_unlock(&queue->mut);
        send_job_to_worker(ws, worker_id, cur_job);
    }
}

void run_prio(void) {
    while (1) {
        pthread_mutex_lock(&queue->mut);
        if (queue->size == 0) {
            pthread_mutex_unlock(&queue->mut);
            break;
        }
        pthread_mutex_lock(&worker_vec_mut);
        time_t now = time(NULL);
        int best_prio = 4;
        time_t best_queued_at = 0;
        int best_job_id = 0;
        int best_job_ind = -1, best_worker_ind = -1;
        for (int i = 0; i < queue->size; i++) {
            Job *job = &queue->jobs[i];
            int prio = get_priority(job, now);
            if (best_job_ind != -1) {
                if (prio > best_prio) continue;
                if (prio == best_prio &&
                    (job->queued_at > best_queued_at ||
                     (job->queued_at == best_queued_at && job->job_id >= best_job_id))) {
                    continue;
                }
            }
            int worker_ind = -1;
            for (size_t j = 0; j < worker_vec->size; j++) {
                Worker *w = &worker_vec->workers[j];
                if (w->state == ALIVE && w->sock != NULL &&
                    w->free_cores >= job->cores && w->free_ram >= job->ram && w->free_gpu >= job->gpu) {
                    worker_ind = (int)j;
                    break;
                }
            }
            if (worker_ind != -1) {
                best_job_ind = i;
                best_worker_ind = worker_ind;
                best_prio = prio;
                best_queued_at = job->queued_at;
                best_job_id = job->job_id;
            }
        }
        if (best_job_ind == -1) {
            pthread_mutex_unlock(&worker_vec_mut);
            pthread_mutex_unlock(&queue->mut);
            break;
        }
        Worker *w = &worker_vec->workers[best_worker_ind];
        Job job = remove_job_at(best_job_ind);
        w->free_cores -= job.cores;
        w->free_ram -= job.ram;
        w->free_gpu -= job.gpu;
        w->jobs++;
        WorkerSock *ws = w->sock;
        worker_sock_retain(ws);
        int worker_id = w->id;
        job.state = RUNNING;
        pthread_mutex_unlock(&worker_vec_mut);
        pthread_mutex_unlock(&queue->mut);
        send_job_to_worker(ws, worker_id, job);
    }
}

void worker_send_failure(int worker_id, Job job) {
    pthread_mutex_lock(&worker_vec_mut);
    for (size_t i = 0; i < worker_vec->size; i++) {
        if (worker_vec->workers[i].id == worker_id) {
            worker_vec->workers[i].state = DEAD;
            worker_vec->workers[i].jobs--;
            worker_vec->workers[i].free_cores += job.cores;
            worker_vec->workers[i].free_ram += job.ram;
            worker_vec->workers[i].free_gpu += job.gpu;
            break;
        }
    }
    pthread_mutex_unlock(&worker_vec_mut);
    job.state = QUEUED;
    requeue_job(job);
    wakeup_scheduler();
}

void send_job_to_worker(WorkerSock *ws, int worker_id, Job job) {
    FILE* fp = NULL;
    size_t file_size = 0;
    struct stat st;
    if (strchr(job.bin, '/') != NULL && stat(job.bin, &st) == 0 && S_ISREG(st.st_mode)) {
        fp = fopen(job.bin, "rb");
        if (fp != NULL) {
            file_size = (size_t)st.st_size;
        }
    }
    int failed = 0;
    pthread_mutex_lock(&ws->mut);
    if (ws->closed || ws->fd < 0) {
        failed = 1;
    } else if (send_msg(ws->fd, "JOB %d %s %d %d %d %d %s %zu",
                        job.job_id, job.bin, job.cores, job.ram,
                        job.time, job.gpu, job.user, file_size) < 0) {
        shutdown(ws->fd, SHUT_RDWR);
        failed = 1;
    } else if (fp != NULL && file_size > 0) {
        char chunk[MSG_MAX_LEN];
        size_t rem = file_size;
        while (rem > 0) {
            size_t to_read = rem < sizeof(chunk) ? rem : sizeof(chunk);
            size_t got = fread(chunk, 1, to_read, fp);
            if (got == 0 || send_bytes(ws->fd, chunk, got) < 0) {
                shutdown(ws->fd, SHUT_RDWR);
                failed = 1;
                break;
            }
            rem -= got;
        }
    }
    pthread_mutex_unlock(&ws->mut);
    if (fp) fclose(fp);
    worker_sock_release(ws);
    if (failed) {
        worker_send_failure(worker_id, job);
    }
}