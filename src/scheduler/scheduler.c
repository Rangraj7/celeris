#define _POSIX_C_SOURCE 200809L
#include "msg.h"
#include <string.h>
#include <stdarg.h>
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
#include "./client.h"
#include "./client_vector.h"
#include "./job_table.h"
#include "./job_queue.h"

// lock order: queue->mut -> job_table->mut -> worker_vec_mut
// client_vec_mut and socket mutexes are never held together with the above

int disc_port = 9999;
int port;
int algo; // 0 = fifo, 1 = priority
int disc_sock;
int sock;
pthread_t disc_thr, sched_thr;
WorkerVector *worker_vec;
ClientVector *client_vec;
JobTable *job_table = NULL;
JobQueue *queue = NULL;
pthread_mutex_t worker_vec_mut, client_vec_mut, sched_mut;
pthread_cond_t sched_cond;

typedef struct {
    int worker_id;
    WorkerSock *sock;
    msg_reader_t reader;
} worker_args_t;

typedef struct {
    int client_id;
    char user[256];
    ClientSock *sock;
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
void send_job_to_worker(WorkerSock *ws, int worker_id, JobDispatch job);
void send_to_user(const char *user, const char *fmt, ...);
void release_worker_resources(int worker_id, JobDispatch job);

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
    client_vec = new_client_vector();
    init_job_table();
    init_queue();
    pthread_mutex_init(&worker_vec_mut, NULL);
    pthread_mutex_init(&client_vec_mut, NULL);
    pthread_mutex_init(&sched_mut, NULL);
    pthread_cond_init(&sched_cond, NULL);
    pthread_create(&disc_thr, NULL, discovery_thread, NULL);
    pthread_create(&sched_thr, NULL, scheduler_thread, NULL);
    pthread_detach(disc_thr);
    pthread_detach(sched_thr);
    log_line("SCHEDULER", "Started on port %d. Algorithm: %s", port, algo == 0 ? "FIFO" : "PRIORITY");
    log_line("SCHEDULER", "Discovery responder listening on UDP port %d.", disc_port);
    log_line("SCHEDULER", "Listening for incoming connections...");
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
                        log_line("SCHEDULER", "Worker %d connected (ALIVE). Cores: %d, RAM: %dMB, GPU: %d",
                                 worker.id, worker.cores, worker.ram, worker.gpu);
                        worker_args_t* args = malloc(sizeof(worker_args_t));
                        args->worker_id = worker.id;
                        args->sock = ws;
                        args->reader = reader;
                        pthread_t thr;
                        pthread_create(&thr, NULL, handle_worker, args);
                        pthread_detach(thr);
                        wakeup_scheduler();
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
                ClientSock *cs = client_sock_create(conn_sock);
                if (!cs) {
                    close(conn_sock);
                    return NULL;
                }
                if (send_msg(conn_sock, "SCHEDULER LOGIN") < 0) {
                    client_sock_close(cs);
                    client_sock_release(cs);
                    return NULL;
                }
                pthread_mutex_lock(&client_vec_mut);
                client_sock_retain(cs);
                int client_id = client_push_back(client_vec, tok, cs);
                pthread_mutex_unlock(&client_vec_mut);
                log_line("SCHEDULER", "Client '%s' connected.", tok);
                client_args_t* args = malloc(sizeof(client_args_t));
                args->client_id = client_id;
                args->sock = cs;
                snprintf(args->user, sizeof(args->user), "%s", tok);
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
        if (tok != NULL && !strcmp(tok, "OUTPUT")) {
            int job_id;
            size_t nbytes;
            if (sscanf(buf, "OUTPUT %d %zu", &job_id, &nbytes) == 2) {
                char chunk[4096];
                size_t rem = nbytes;
                int disc = 0;
                while (rem > 0) {
                    size_t to_read = rem < sizeof(chunk) ? rem : sizeof(chunk);
                    if (!recv_bytes(&reader, chunk, to_read)) {
                        disc = 1;
                        break;
                    }
                    job_table_append_output(job_id, chunk, to_read);
                    rem -= to_read;
                }
                if (disc) break;
            }
        } else if (tok != NULL && !strcmp(tok, "DONE")) {
            int job_id;
            if (sscanf(buf, "DONE %d", &job_id) == 1) {
                JobDispatch info;
                int defer = 0;
                if (job_table_finish_job(job_id, worker_id, COMPLETED, 0, NULL, &info, &defer) == 0) {
                    release_worker_resources(worker_id, info);
                    log_line("SCHEDULER", "Job %d RUNNING -> COMPLETED (Worker %d)", job_id, worker_id);
                    if (!defer) {
                        send_to_user(info.user, "EVENT Job %d COMPLETED successfully.", job_id);
                    }
                    wakeup_scheduler();
                }
            }
        } else if (tok != NULL && !strcmp(tok, "FAIL")) {
            int job_id, exit_code, offset = 0;
            if (sscanf(buf, "FAIL %d %d%n", &job_id, &exit_code, &offset) == 2) {
                const char *reason = buf + offset;
                while (*reason == ' ') reason++;
                if (*reason == '\0') reason = "Unknown error";
                JobDispatch info;
                int defer = 0;
                if (job_table_finish_job(job_id, worker_id, FAILED, exit_code, reason, &info, &defer) == 0) {
                    release_worker_resources(worker_id, info);
                    log_line("SCHEDULER", "Job %d RUNNING -> FAILED (Worker %d, %s)", job_id, worker_id, reason);
                    if (!defer) {
                        send_to_user(info.user, "EVENT Job %d FAILED. Reason: %s", job_id, reason);
                    }
                    wakeup_scheduler();
                }
            }
        }
    }
    WorkerSock *vec_ws = NULL;
    int became_dead = 0;
    pthread_mutex_lock(&worker_vec_mut);
    for (size_t i = 0; i < worker_vec->size; i++) {
        if (worker_vec->workers[i].id == worker_id) {
            if (worker_vec->workers[i].state != DEAD) {
                worker_vec->workers[i].state = DEAD;
                became_dead = 1;
            }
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
    if (became_dead) {
        log_line("SCHEDULER", "Worker %d -> DEAD (disconnected)", worker_id);
    }
    return NULL;
}

void* handle_client(void* arg) {
    client_args_t* args = (client_args_t*)arg;
    int client_id = args->client_id;
    char user[256];
    strcpy(user, args->user);
    ClientSock *cs = args->sock;
    msg_reader_t reader = args->reader;
    int conn_sock = reader.sock;
    free(args);
    char buf[MSG_MAX_LEN];
    char tmp[MSG_MAX_LEN];
    while (recv_msg(&reader, buf, sizeof(buf))) {
        strcpy(tmp, buf);
        char *sptr;
        char *tok = strtok_r(tmp, " ", &sptr);
        if (tok != NULL && !strcmp(tok, "SUBMIT")) {
            Job job;
            memset(&job, 0, sizeof(job));
            sscanf(buf, "SUBMIT %1023s %d %d %d %d %d",
                   job.bin, &job.cores, &job.ram, &job.time, &job.prio, &job.gpu);
            job.state = QUEUED;
            job.queued_at = time(NULL);
            strcpy(job.user, user);
            int job_id = -1;
            int added = submit_queued_job(&job, &job_id);
            int err = 0;
            pthread_mutex_lock(&cs->mut);
            if (cs->closed || cs->fd < 0) {
                err = 1;
            } else if (added < 0) {
                if (send_msg(cs->fd, "QUEUE_FULL") < 0) err = 1;
            } else {
                if (send_msg(cs->fd, "JOB %d", job_id) < 0) err = 1;
            }
            pthread_mutex_unlock(&cs->mut);
            if (added == 0) {
                log_line("SCHEDULER", "Job %d SUBMITTED by %s", job_id, user);
                wakeup_scheduler();
            } else {
                log_line("SCHEDULER", "Job submission by %s rejected (QUEUE_FULL)", user);
            }
            if (err) break;
        } else if (tok != NULL && !strcmp(tok, "NODES")) {
            pthread_mutex_lock(&worker_vec_mut);
            size_t count = worker_vec->size;
            Worker *snap = count > 0 ? malloc(count * sizeof(Worker)) : NULL;
            if (snap) {
                memcpy(snap, worker_vec->workers, count * sizeof(Worker));
            }
            pthread_mutex_unlock(&worker_vec_mut);
            int err = 0;
            pthread_mutex_lock(&cs->mut);
            if (cs->closed || cs->fd < 0 || (count > 0 && !snap)) {
                err = 1;
            } else if (send_msg(cs->fd, "WORKERS %d", (int)count) < 0) {
                err = 1;
            } else {
                for (size_t i = 0; i < count; i++) {
                    Worker *w = &snap[i];
                    state_to_str(w->state, buf);
                    if (send_msg(cs->fd, "%d %s %d %d %d %d %d %d %d",
                                 w->id, buf, w->free_cores, w->cores,
                                 w->free_ram, w->ram, w->free_gpu, w->gpu, w->jobs) < 0) {
                        err = 1;
                        break;
                    }
                }
            }
            pthread_mutex_unlock(&cs->mut);
            free(snap);
            if (err) break;
        } else if (tok != NULL && !strcmp(tok, "STATUS")) {
            int job_id;
            if (sscanf(buf, "STATUS %d", &job_id) == 1) {
                JobStatus st;
                int found = (job_table_get_status(job_id, &st) == 0);
                int err = 0;
                pthread_mutex_lock(&cs->mut);
                if (cs->closed || cs->fd < 0) {
                    err = 1;
                } else if (!found) {
                    if (send_msg(cs->fd, "ERROR Job %d not found", job_id) < 0) err = 1;
                } else {
                    char state_str[32];
                    job_state_to_str(st.state, state_str);
                    if (st.state == FAILED && st.fail_reason[0] != '\0') {
                        if (send_msg(cs->fd, "STATUS %d %s %d %s %s",
                                     st.job_id, state_str, st.worker_id, st.user, st.fail_reason) < 0) err = 1;
                    } else {
                        if (send_msg(cs->fd, "STATUS %d %s %d %s",
                                     st.job_id, state_str, st.worker_id, st.user) < 0) err = 1;
                    }
                }
                pthread_mutex_unlock(&cs->mut);
                if (err) break;
            }
        } else if (tok != NULL && !strcmp(tok, "LOGS")) {
            int job_id;
            if (sscanf(buf, "LOGS %d", &job_id) == 1) {
                char *out_buf = NULL;
                size_t out_len = 0;
                int found = (job_table_copy_output(job_id, &out_buf, &out_len) == 0);
                int err = 0;
                pthread_mutex_lock(&cs->mut);
                if (cs->closed || cs->fd < 0) {
                    err = 1;
                } else if (!found) {
                    if (send_msg(cs->fd, "ERROR Job %d not found", job_id) < 0) err = 1;
                } else {
                    if (send_msg(cs->fd, "LOGS %d %zu", job_id, out_len) < 0) {
                        err = 1;
                    } else if (out_len > 0 && send_bytes(cs->fd, out_buf, out_len) < 0) {
                        err = 1;
                    }
                }
                pthread_mutex_unlock(&cs->mut);
                free(out_buf);
                if (err) break;
            }
        }
    }
    pthread_mutex_lock(&client_vec_mut);
    ClientSock *vec_cs = client_remove_by_id(client_vec, client_id);
    pthread_mutex_unlock(&client_vec_mut);
    shutdown(conn_sock, SHUT_RDWR);
    client_sock_close(cs);
    client_sock_release(vec_cs);
    client_sock_release(cs);
    log_line("SCHEDULER", "Client '%s' disconnected.", user);
    return NULL;
}

void send_to_user(const char *user, const char *fmt, ...) {
    char msg[MSG_MAX_LEN];
    va_list ap;
    va_start(ap, fmt);
    int len = vsnprintf(msg, sizeof(msg), fmt, ap);
    va_end(ap);
    if (len < 0) return;
    size_t count = 0;
    pthread_mutex_lock(&client_vec_mut);
    ClientSock **socks = client_get_user_socks(client_vec, user, &count);
    pthread_mutex_unlock(&client_vec_mut);
    if (!socks) return;
    for (size_t i = 0; i < count; i++) {
        ClientSock *cs = socks[i];
        pthread_mutex_lock(&cs->mut);
        if (!cs->closed && cs->fd >= 0) {
            if (send_msg(cs->fd, "%s", msg) < 0) {
                shutdown(cs->fd, SHUT_RDWR);
            }
        }
        pthread_mutex_unlock(&cs->mut);
        client_sock_release(cs);
    }
    free(socks);
}

void wakeup_scheduler(void) {
    pthread_mutex_lock(&sched_mut);
    pthread_cond_signal(&sched_cond);
    pthread_mutex_unlock(&sched_mut);
}

void* scheduler_thread(void* arg) {
    (void)arg;
    while (1) {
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
        pthread_mutex_lock(&job_table->mut);
        Job *job = job_table_get_locked(queue->job_ids[0]);
        if (!job) {
            remove_job_id_at(0);
            pthread_mutex_unlock(&job_table->mut);
            pthread_mutex_unlock(&queue->mut);
            continue;
        }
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
            pthread_mutex_unlock(&job_table->mut);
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
        remove_job_id_at(0);
        job->state = RUNNING;
        job->worker_id = worker_id;
        job->running_notified = 0;
        job->pending_finish = 0;
        JobDispatch dispatch = job_make_dispatch(job);
        pthread_mutex_unlock(&worker_vec_mut);
        pthread_mutex_unlock(&job_table->mut);
        pthread_mutex_unlock(&queue->mut);
        log_line("SCHEDULER", "Job %d -> Worker %d (FIFO)", dispatch.job_id, worker_id);
        log_line("SCHEDULER", "Job %d QUEUED -> RUNNING (Worker %d)", dispatch.job_id, worker_id);
        send_job_to_worker(ws, worker_id, dispatch);
    }
}

void run_prio(void) {
    while (1) {
        pthread_mutex_lock(&queue->mut);
        if (queue->size == 0) {
            pthread_mutex_unlock(&queue->mut);
            break;
        }
        pthread_mutex_lock(&job_table->mut);
        pthread_mutex_lock(&worker_vec_mut);
        time_t now = time(NULL);
        int best_prio = 4;
        time_t best_queued_at = 0;
        int best_job_id = 0;
        int best_job_ind = -1, best_worker_ind = -1;
        for (int i = 0; i < queue->size; i++) {
            Job *job = job_table_get_locked(queue->job_ids[i]);
            if (!job) continue;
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
            pthread_mutex_unlock(&job_table->mut);
            pthread_mutex_unlock(&queue->mut);
            break;
        }
        Worker *w = &worker_vec->workers[best_worker_ind];
        int job_id = remove_job_id_at(best_job_ind);
        Job *job = job_table_get_locked(job_id);
        w->free_cores -= job->cores;
        w->free_ram -= job->ram;
        w->free_gpu -= job->gpu;
        w->jobs++;
        WorkerSock *ws = w->sock;
        worker_sock_retain(ws);
        int worker_id = w->id;
        job->state = RUNNING;
        job->worker_id = worker_id;
        job->running_notified = 0;
        job->pending_finish = 0;
        JobDispatch dispatch = job_make_dispatch(job);
        pthread_mutex_unlock(&worker_vec_mut);
        pthread_mutex_unlock(&job_table->mut);
        pthread_mutex_unlock(&queue->mut);
        log_line("SCHEDULER", "Job %d -> Worker %d (PRIORITY, effective prio %d)", dispatch.job_id, worker_id, best_prio);
        log_line("SCHEDULER", "Job %d QUEUED -> RUNNING (Worker %d)", dispatch.job_id, worker_id);
        send_job_to_worker(ws, worker_id, dispatch);
    }
}

void worker_send_failure(int worker_id, JobDispatch job) {
    int became_dead = 0;
    pthread_mutex_lock(&worker_vec_mut);
    for (size_t i = 0; i < worker_vec->size; i++) {
        if (worker_vec->workers[i].id == worker_id) {
            if (worker_vec->workers[i].state != DEAD) {
                worker_vec->workers[i].state = DEAD;
                became_dead = 1;
            }
            worker_vec->workers[i].jobs--;
            worker_vec->workers[i].free_cores += job.cores;
            worker_vec->workers[i].free_ram += job.ram;
            worker_vec->workers[i].free_gpu += job.gpu;
            break;
        }
    }
    pthread_mutex_unlock(&worker_vec_mut);
    if (became_dead) {
        log_line("SCHEDULER", "Worker %d -> DEAD (send failed)", worker_id);
    }
    requeue_job_id(job.job_id);
    log_line("SCHEDULER", "Job %d RUNNING -> QUEUED (requeued after Worker %d send failure)", job.job_id, worker_id);
    wakeup_scheduler();
}

void send_job_to_worker(WorkerSock *ws, int worker_id, JobDispatch job) {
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
    } else {
        send_to_user(job.user, "EVENT Job %d RUNNING on Worker %d.", job.job_id, worker_id);
        JobState final_state;
        char reason[256];
        if (job_table_mark_running_notified(job.job_id, worker_id, &final_state, reason, sizeof(reason))) {
            if (final_state == COMPLETED) {
                send_to_user(job.user, "EVENT Job %d COMPLETED successfully.", job.job_id);
            } else if (final_state == FAILED) {
                send_to_user(job.user, "EVENT Job %d FAILED. Reason: %s", job.job_id, reason);
            }
        }
    }
}

void release_worker_resources(int worker_id, JobDispatch job) {
    pthread_mutex_lock(&worker_vec_mut);
    for (size_t i = 0; i < worker_vec->size; i++) {
        if (worker_vec->workers[i].id == worker_id) {
            worker_vec->workers[i].jobs--;
            worker_vec->workers[i].free_cores += job.cores;
            worker_vec->workers[i].free_ram += job.ram;
            worker_vec->workers[i].free_gpu += job.gpu;
            break;
        }
    }
    pthread_mutex_unlock(&worker_vec_mut);
}