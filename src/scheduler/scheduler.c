#define _POSIX_C_SOURCE 200809L
#include "msg.h"
#include <string.h>
#include <stdarg.h>
#include <pthread.h>
#include <errno.h>
#include <time.h>
#include <signal.h>
#include <sys/stat.h>
#include <math.h>
#include "utils.h"
#include "./udp.h"
#include "./tcp.h"
#include "./worker.h"
#include "./worker_vector.h"
#include "./client.h"
#include "./client_vector.h"
#include "./job_table.h"
#include "./job_queue.h"

// lock order: {queue->mut | cs->mut | ws->mut} -> job_table->mut -> worker_vec_mut -> {cs->ref_mut | ws->ref_mut}
// client_vec_mut and sched_mut are never held together with the above (client_vec_mut -> cs->ref_mut only)

#define HEARTBEAT_INTERVAL_SEC 2.0
#define HEARTBEAT_GRACE_SEC    0.5
#define HEARTBEAT_SUSPECT_SEC  (HEARTBEAT_INTERVAL_SEC + HEARTBEAT_GRACE_SEC)
#define HEARTBEAT_DEAD_MISSES  3
#define HEARTBEAT_DEAD_SEC     (HEARTBEAT_INTERVAL_SEC * HEARTBEAT_DEAD_MISSES + HEARTBEAT_GRACE_SEC)

int disc_port = 9999;
int port;
int algo; // 0 = fifo, 1 = priority
int disc_sock;
int sock;
pthread_t disc_thr, sched_thr, hb_thr;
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

typedef struct {
    int job_id;
    int attempts;
    int perm_failed;
    char user[256];
    ClientSock **log_subs;
    size_t log_sub_count;
} RescuedJob;

void* discovery_thread(void* arg);
void* handle_connection(void* arg);
void* handle_worker(void* arg);
void* handle_client(void* arg);
void* scheduler_thread(void* arg);
void* heartbeat_thread(void* arg);
void wakeup_scheduler(void);
void run_fifo(void);
void run_prio(void);
void send_job_to_worker(WorkerSock *ws, int worker_id, JobDispatch job);
void send_to_user(const char *user, const char *fmt, ...);
void send_log_chunk_to_subs(ClientSock **subs, size_t count, int job_id, const char *data, size_t len);
void send_log_end_to_subs(ClientSock **subs, size_t count, int job_id, JobState state);
int handle_follow_request(ClientSock *cs, int client_id, const char *user, int job_id);
void release_worker_resources(int worker_id, JobDispatch job);
void check_worker_heartbeats(void);
void rescue_worker_jobs(int worker_id);
void notify_users_on_worker(int worker_id, const char *fmt, ...);

static double monotonic_now(void) {
    struct timespec ts;
    clock_gettime(CLOCK_MONOTONIC, &ts);
    return (double)ts.tv_sec + (double)ts.tv_nsec / 1e9;
}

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
    pthread_create(&hb_thr, NULL, heartbeat_thread, NULL);
    pthread_detach(disc_thr);
    pthread_detach(sched_thr);
    pthread_detach(hb_thr);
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
            char ip[INET_ADDRSTRLEN + 1];
            get_local_ip(ip, &saddr, sizeof(ip));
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
                            .cpu_load = 0.0,
                            .missed_heartbeats = 0,
                            .last_heartbeat = monotonic_now(),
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
        if (tok != NULL && !strcmp(tok, "HEARTBEAT")) {
            double cpu_load = 0.0;
            int reported_jobs = 0;
            int offset = 0;
            int parsed = sscanf(buf, "HEARTBEAT %lf %d%n", &cpu_load, &reported_jobs, &offset);
            if (parsed >= 1) {
                if (cpu_load < 0.0) cpu_load = 0.0;
                if (cpu_load > 100.0) cpu_load = 100.0;
                int recovered = 0;
                int worker_active = 0;
                pthread_mutex_lock(&worker_vec_mut);
                for (size_t i = 0; i < worker_vec->size; i++) {
                    if (worker_vec->workers[i].id == worker_id) {
                        Worker *w = &worker_vec->workers[i];
                        if (w->state != DEAD) {
                            worker_active = 1;
                            w->last_heartbeat = monotonic_now();
                            w->missed_heartbeats = 0;
                            w->cpu_load = cpu_load;
                            if (w->state == SUSPECTED) {
                                w->state = ALIVE;
                                recovered = 1;
                            }
                        }
                        break;
                    }
                }
                pthread_mutex_unlock(&worker_vec_mut);
                if (worker_active && parsed == 2 && reported_jobs > 0) {
                    const char *p = buf + offset;
                    pthread_mutex_lock(&job_table->mut);
                    for (int k = 0; k < reported_jobs; k++) {
                        int jid = 0, cur_ram = 0, consumed = 0;
                        long page_faults = 0;
                        double cpu_time = 0.0;
                        if (sscanf(p, " %d %d %ld %lf%n", &jid, &cur_ram, &page_faults, &cpu_time, &consumed) != 4) {
                            break;
                        }
                        job_table_update_telemetry_locked(jid, worker_id, cur_ram, page_faults, cpu_time);
                        p += consumed;
                    }
                    pthread_mutex_unlock(&job_table->mut);
                }
                if (recovered) {
                    log_line("SCHEDULER", "Worker %d SUSPECTED -> ALIVE (heartbeat received)", worker_id);
                }
                wakeup_scheduler();
            }
        } else if (tok != NULL && !strcmp(tok, "OUTPUT")) {
            int job_id = 0;
            size_t nbytes = 0;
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
                    ClientSock **subs = NULL;
                    size_t sub_count = 0;
                    if (job_table_append_output_for_worker(job_id, worker_id, chunk, to_read,
                                                           &subs, &sub_count) == 0 && sub_count > 0) {
                        send_log_chunk_to_subs(subs, sub_count, job_id, chunk, to_read);
                    }
                    rem -= to_read;
                }
                if (disc) break;
            }
        } else if (tok != NULL && !strcmp(tok, "DONE")) {
            int job_id = 0, peak_ram = 0;
            int parsed = sscanf(buf, "DONE %d %d", &job_id, &peak_ram);
            if (parsed >= 1) {
                if (parsed < 2 || peak_ram < 0) peak_ram = 0;
                JobDispatch info;
                int defer = 0;
                ClientSock **subs = NULL;
                size_t sub_count = 0;
                if (job_table_finish_job(job_id, worker_id, COMPLETED, 0, NULL, peak_ram,
                                         &info, &defer, &subs, &sub_count) == 0) {
                    release_worker_resources(worker_id, info);
                    log_line("SCHEDULER", "Job %d RUNNING -> COMPLETED (Worker %d)", job_id, worker_id);
                    send_log_end_to_subs(subs, sub_count, job_id, COMPLETED);
                    if (!defer) {
                        send_to_user(info.user, "EVENT Job %d COMPLETED successfully.", job_id);
                    }
                    wakeup_scheduler();
                }
            }
        } else if (tok != NULL && !strcmp(tok, "FAIL")) {
            int job_id = 0, exit_code = 0, peak_ram = 0, offset = 0;
            if (sscanf(buf, "FAIL %d %d %d%n", &job_id, &exit_code, &peak_ram, &offset) == 3) {
                if (peak_ram < 0) peak_ram = 0;
                const char *reason = buf + offset;
                while (*reason == ' ') reason++;
                if (*reason == '\0') reason = "Unknown error";
                JobDispatch info;
                int defer = 0;
                ClientSock **subs = NULL;
                size_t sub_count = 0;
                if (job_table_finish_job(job_id, worker_id, FAILED, exit_code, reason, peak_ram,
                                         &info, &defer, &subs, &sub_count) == 0) {
                    release_worker_resources(worker_id, info);
                    log_line("SCHEDULER", "Job %d RUNNING -> FAILED (Worker %d, %s)", job_id, worker_id, reason);
                    send_log_end_to_subs(subs, sub_count, job_id, FAILED);
                    if (!defer) {
                        send_to_user(info.user, "EVENT Job %d FAILED. Reason: %s", job_id, reason);
                    }
                    wakeup_scheduler();
                }
            }
        } else if (tok != NULL && !strcmp(tok, "DRAIN")) {
            int changed = 0;
            char prev_state[32];
            pthread_mutex_lock(&worker_vec_mut);
            for (size_t i = 0; i < worker_vec->size; i++) {
                if (worker_vec->workers[i].id == worker_id) {
                    Worker *w = &worker_vec->workers[i];
                    if (w->state != DEAD && w->state != DRAINING) {
                        state_to_str(w->state, prev_state);
                        w->state = DRAINING;
                        w->last_heartbeat = monotonic_now();
                        w->missed_heartbeats = 0;
                        changed = 1;
                    }
                    break;
                }
            }
            pthread_mutex_unlock(&worker_vec_mut);
            if (changed) {
                log_line("SCHEDULER", "Worker %d %s -> DRAINING (drain requested)", worker_id, prev_state);
            }
        }
    }
    WorkerSock *vec_ws = NULL;
    int became_dead = 0;
    int drained_cleanly = 0;
    pthread_mutex_lock(&worker_vec_mut);
    for (size_t i = 0; i < worker_vec->size; i++) {
        if (worker_vec->workers[i].id == worker_id) {
            Worker *w = &worker_vec->workers[i];
            if (w->state == DRAINING && w->jobs == 0) {
                drained_cleanly = 1;
            } else if (w->state != DEAD) {
                w->state = DEAD;
                w->jobs = 0;
                w->free_cores = w->cores;
                w->free_ram = w->ram;
                w->free_gpu = w->gpu;
                became_dead = 1;
            }
            vec_ws = w->sock;
            w->sock = NULL;
            break;
        }
    }
    pthread_mutex_unlock(&worker_vec_mut);
    shutdown(conn_sock, SHUT_RDWR);
    worker_sock_close(ws);
    worker_sock_release(vec_ws);
    worker_sock_release(ws);
    if (drained_cleanly) {
        log_line("SCHEDULER", "Worker %d DRAINING -> exited gracefully (drain complete)", worker_id);
    } else if (became_dead) {
        log_line("SCHEDULER", "Worker %d -> DEAD (disconnected)", worker_id);
        rescue_worker_jobs(worker_id);
    }
    return NULL;
}

int handle_follow_request(ClientSock *cs, int client_id, const char *user, int job_id) {
    char *out_buf = NULL;
    size_t out_len = 0;
    int is_terminal = 0;
    JobState state = INVALID;
    int err = 0;
    int found = 0;
    pthread_mutex_lock(&cs->mut);
    if (cs->closed || cs->fd < 0) {
        pthread_mutex_unlock(&cs->mut);
        return -1;
    }
    if (job_table_follow_job(job_id, client_id, cs, &out_buf, &out_len, &is_terminal, &state) == 0) {
        found = 1;
        if (send_msg(cs->fd, "FOLLOW %d %zu", job_id, out_len) < 0) {
            err = 1;
        } else if (out_len > 0 && send_bytes(cs->fd, out_buf, out_len) < 0) {
            err = 1;
        } else if (is_terminal) {
            char state_str[32];
            job_state_to_str(state, state_str);
            if (send_msg(cs->fd, "LOG_END %d %s", job_id, state_str) < 0) {
                err = 1;
            }
        }
    } else {
        if (send_msg(cs->fd, "ERROR Job %d not found", job_id) < 0) {
            err = 1;
        }
    }
    pthread_mutex_unlock(&cs->mut);
    free(out_buf);
    if (found && !err) {
        log_line("SCHEDULER", "Client '%s' following Job %d logs", user, job_id);
    }
    return err ? -1 : 0;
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
            if (sscanf(buf, "SUBMIT %1023s %d %d %d %d %d",
                       job.bin, &job.cores, &job.ram, &job.time, &job.prio, &job.gpu) == 6) {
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
            }
        } else if (tok != NULL && !strcmp(tok, "NODES")) {
            pthread_mutex_lock(&worker_vec_mut);
            size_t total = worker_vec->size;
            Worker *snap = total > 0 ? malloc(total * sizeof(Worker)) : NULL;
            size_t count = 0;
            if (snap) {
                for (size_t i = 0; i < total; i++) {
                    Worker *w = &worker_vec->workers[i];
                    if (w->state == DRAINING && w->sock == NULL) continue;
                    snap[count++] = *w;
                }
            }
            pthread_mutex_unlock(&worker_vec_mut);
            int err = 0;
            pthread_mutex_lock(&cs->mut);
            if (cs->closed || cs->fd < 0 || (total > 0 && !snap)) {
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
            int job_id = 0;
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
                    if ((st.state == FAILED || st.state == FAILED_PERMANENT) && st.fail_reason[0] != '\0') {
                        if (send_msg(cs->fd, "STATUS %d %s %d %s %d %d %d %ld %.2f %s",
                                     st.job_id, state_str, st.worker_id, st.user,
                                     st.cur_ram, st.peak_ram, st.ram,
                                     st.page_faults, st.cpu_time, st.fail_reason) < 0) err = 1;
                    } else {
                        if (send_msg(cs->fd, "STATUS %d %s %d %s %d %d %d %ld %.2f",
                                     st.job_id, state_str, st.worker_id, st.user,
                                     st.cur_ram, st.peak_ram, st.ram,
                                     st.page_faults, st.cpu_time) < 0) err = 1;
                    }
                }
                pthread_mutex_unlock(&cs->mut);
                if (err) break;
            }
        } else if (tok != NULL && !strcmp(tok, "LOGS")) {
            int job_id = 0;
            char flag[16] = {0};
            int parsed = sscanf(buf, "LOGS %d %15s", &job_id, flag);
            if (parsed == 2 && !strcmp(flag, "-f")) {
                if (handle_follow_request(cs, client_id, user, job_id) < 0) break;
            } else if (parsed == 1) {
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
        } else if (tok != NULL && !strcmp(tok, "FOLLOW")) {
            int job_id = 0;
            if (sscanf(buf, "FOLLOW %d", &job_id) == 1) {
                if (handle_follow_request(cs, client_id, user, job_id) < 0) break;
            }
        } else if (tok != NULL && !strcmp(tok, "UNFOLLOW")) {
            int job_id = 0;
            if (sscanf(buf, "UNFOLLOW %d", &job_id) == 1) {
                job_table_unfollow_job(job_id, client_id);
            }
        } else if (tok != NULL && !strcmp(tok, "CANCEL")) {
            int job_id = 0;
            if (sscanf(buf, "CANCEL %d", &job_id) == 1) {
                JobState old_state = INVALID;
                int target_worker_id = -1;
                WorkerSock *target_ws = NULL;
                ClientSock **log_subs = NULL;
                size_t log_sub_count = 0;
                char owner[256] = {0};
                int cancelled = 0;
                int found = 0;
                pthread_mutex_lock(&queue->mut);
                pthread_mutex_lock(&job_table->mut);
                Job *job = job_table_get_locked(job_id);
                if (job) {
                    found = 1;
                    old_state = job->state;
                    snprintf(owner, sizeof(owner), "%s", job->user);
                    if (job->state == QUEUED) {
                        int ind = -1;
                        for (int j = 0; j < queue->size; j++) {
                            if (queue->job_ids[j] == job_id) {
                                ind = j;
                                break;
                            }
                        }
                        if (ind != -1) {
                            remove_job_id_at(ind);
                        }
                        job->state = CANCELLED;
                        job->worker_id = -1;
                        job_detach_subscribers_locked(job, &log_subs, &log_sub_count);
                        cancelled = 1;
                    } else if (job->state == WAITING) {
                        job->state = CANCELLED;
                        job->worker_id = -1;
                        job_detach_subscribers_locked(job, &log_subs, &log_sub_count);
                        cancelled = 1;
                    } else if (job->state == RUNNING) {
                        target_worker_id = job->worker_id;
                        job->state = CANCELLED;
                        job->worker_id = -1;
                        job->cur_ram = 0;
                        job->running_notified = 0;
                        job->pending_finish = 0;
                        job_detach_subscribers_locked(job, &log_subs, &log_sub_count);
                        cancelled = 1;
                        pthread_mutex_lock(&worker_vec_mut);
                        for (size_t i = 0; i < worker_vec->size; i++) {
                            if (worker_vec->workers[i].id == target_worker_id) {
                                Worker *w = &worker_vec->workers[i];
                                if (w->state != DEAD) {
                                    w->jobs--;
                                    w->free_cores += job->cores;
                                    w->free_ram += job->ram;
                                    w->free_gpu += job->gpu;
                                }
                                if (w->sock) {
                                    target_ws = w->sock;
                                    worker_sock_retain(target_ws);
                                }
                                break;
                            }
                        }
                        pthread_mutex_unlock(&worker_vec_mut);
                    }
                }
                pthread_mutex_unlock(&job_table->mut);
                pthread_mutex_unlock(&queue->mut);
                int err = 0;
                if (cancelled) {
                    if (old_state == RUNNING && target_ws) {
                        pthread_mutex_lock(&target_ws->mut);
                        if (!target_ws->closed && target_ws->fd >= 0) {
                            if (send_msg(target_ws->fd, "CANCEL %d", job_id) < 0) {
                                shutdown(target_ws->fd, SHUT_RDWR);
                            }
                        }
                        pthread_mutex_unlock(&target_ws->mut);
                        worker_sock_release(target_ws);
                    }
                    pthread_mutex_lock(&cs->mut);
                    if (cs->closed || cs->fd < 0) {
                        err = 1;
                    } else if (send_msg(cs->fd, "CANCELLED %d", job_id) < 0) {
                        err = 1;
                    }
                    pthread_mutex_unlock(&cs->mut);
                    send_log_end_to_subs(log_subs, log_sub_count, job_id, CANCELLED);
                    if (old_state == RUNNING) {
                        log_line("SCHEDULER", "Job %d RUNNING -> CANCELLED (kill sent, requested by %s)",
                                 job_id, user);
                        send_to_user(owner, "EVENT Job %d RUNNING -> CANCELLED (requested by %s).",
                                     job_id, user);
                        wakeup_scheduler();
                    } else {
                        char old_str[32];
                        job_state_to_str(old_state, old_str);
                        log_line("SCHEDULER", "Job %d %s -> CANCELLED (requested by %s)",
                                 job_id, old_str, user);
                        send_to_user(owner, "EVENT Job %d %s -> CANCELLED (requested by %s).",
                                     job_id, old_str, user);
                    }
                } else {
                    pthread_mutex_lock(&cs->mut);
                    if (cs->closed || cs->fd < 0) {
                        err = 1;
                    } else if (!found) {
                        if (send_msg(cs->fd, "ERROR Job %d not found", job_id) < 0) err = 1;
                    } else {
                        char old_str[32];
                        job_state_to_str(old_state, old_str);
                        if (send_msg(cs->fd, "ERROR Job %d cannot be cancelled (state: %s)",
                                     job_id, old_str) < 0) err = 1;
                    }
                    pthread_mutex_unlock(&cs->mut);
                }
                if (err) break;
            }
        }
    }
    job_table_unfollow_all(client_id);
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

void send_log_chunk_to_subs(ClientSock **subs, size_t count, int job_id,
                            const char *data, size_t len) {
    if (!subs) return;
    for (size_t i = 0; i < count; i++) {
        ClientSock *cs = subs[i];
        pthread_mutex_lock(&cs->mut);
        if (!cs->closed && cs->fd >= 0) {
            if (send_msg(cs->fd, "LOG_CHUNK %d %zu", job_id, len) < 0 ||
                (len > 0 && send_bytes(cs->fd, data, len) < 0)) {
                shutdown(cs->fd, SHUT_RDWR);
            }
        }
        pthread_mutex_unlock(&cs->mut);
        client_sock_release(cs);
    }
    free(subs);
}

void send_log_end_to_subs(ClientSock **subs, size_t count, int job_id, JobState state) {
    if (!subs) return;
    char state_str[32];
    job_state_to_str(state, state_str);
    for (size_t i = 0; i < count; i++) {
        ClientSock *cs = subs[i];
        pthread_mutex_lock(&cs->mut);
        if (!cs->closed && cs->fd >= 0) {
            if (send_msg(cs->fd, "LOG_END %d %s", job_id, state_str) < 0) {
                shutdown(cs->fd, SHUT_RDWR);
            }
        }
        pthread_mutex_unlock(&cs->mut);
        client_sock_release(cs);
    }
    free(subs);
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

void* heartbeat_thread(void* arg) {
    (void)arg;
    struct timespec ts = { .tv_sec = 0, .tv_nsec = 500000000L }; // check every 500ms
    while (1) {
        nanosleep(&ts, NULL);
        check_worker_heartbeats();
    }
    return NULL;
}

static int add_unique_user(char (*users)[256], size_t *count, const char *user) {
    for (size_t i = 0; i < *count; i++) {
        if (!strcmp(users[i], user)) return 0;
    }
    snprintf(users[*count], 256, "%s", user);
    (*count)++;
    return 1;
}

void notify_users_on_worker(int worker_id, const char *fmt, ...) {
    char msg[MSG_MAX_LEN];
    va_list ap;
    va_start(ap, fmt);
    int len = vsnprintf(msg, sizeof(msg), fmt, ap);
    va_end(ap);
    if (len < 0) return;

    pthread_mutex_lock(&job_table->mut);
    size_t max_u = job_table->size;
    char (*users)[256] = max_u > 0 ? malloc(max_u * sizeof(*users)) : NULL;
    size_t user_count = 0;
    if (users) {
        for (size_t i = 0; i < job_table->size; i++) {
            Job *j = job_table->entries[i];
            if (j->state == RUNNING && j->worker_id == worker_id) {
                add_unique_user(users, &user_count, j->user);
            }
        }
    }
    pthread_mutex_unlock(&job_table->mut);

    for (size_t i = 0; i < user_count; i++) {
        send_to_user(users[i], "%s", msg);
    }
    free(users);
}

void rescue_worker_jobs(int worker_id) {
    pthread_mutex_lock(&queue->mut);
    pthread_mutex_lock(&job_table->mut);
    size_t max_n = job_table->size;
    RescuedJob *rescued = max_n > 0 ? malloc(max_n * sizeof(RescuedJob)) : NULL;
    char (*users)[256] = max_n > 0 ? malloc(max_n * sizeof(*users)) : NULL;
    size_t rescued_count = 0;
    size_t user_count = 0;
    int requeued_any = 0;
    if (rescued && users) {
        time_t now = time(NULL);
        for (size_t i = 0; i < job_table->size; i++) {
            Job *j = job_table->entries[i];
            if (j->state != RUNNING || j->worker_id != worker_id) continue;
            add_unique_user(users, &user_count, j->user);
            j->state = LOST;
            j->worker_id = -1;
            j->cur_ram = 0;
            j->running_notified = 0;
            j->pending_finish = 0;
            RescuedJob *r = &rescued[rescued_count++];
            r->job_id = j->job_id;
            r->attempts = j->attempts;
            r->log_subs = NULL;
            r->log_sub_count = 0;
            snprintf(r->user, sizeof(r->user), "%s", j->user);
            if (j->attempts >= MAX_JOB_ATTEMPTS) {
                j->state = FAILED_PERMANENT;
                snprintf(j->fail_reason, sizeof(j->fail_reason),
                         "Worker %d died; exceeded retry limit (%d attempts)",
                         worker_id, MAX_JOB_ATTEMPTS);
                job_detach_subscribers_locked(j, &r->log_subs, &r->log_sub_count);
                r->perm_failed = 1;
            } else {
                j->state = QUEUED;
                j->queued_at = now;
                j->peak_ram = 0;
                j->page_faults = 0;
                j->cpu_time = 0.0;
                requeue_job_id_locked(j->job_id);
                r->perm_failed = 0;
                requeued_any = 1;
            }
        }
    }
    pthread_mutex_unlock(&job_table->mut);
    pthread_mutex_unlock(&queue->mut);
    for (size_t i = 0; i < user_count; i++) {
        send_to_user(users[i], "EVENT WARNING: Worker %d DEAD.", worker_id);
    }
    for (size_t i = 0; i < rescued_count; i++) {
        if (rescued[i].perm_failed) {
            log_line("SCHEDULER", "Job %d RUNNING -> LOST -> FAILED_PERMANENT (exceeded %d attempts)",
                     rescued[i].job_id, MAX_JOB_ATTEMPTS);
            send_log_end_to_subs(rescued[i].log_subs, rescued[i].log_sub_count,
                                 rescued[i].job_id, FAILED_PERMANENT);
            send_to_user(rescued[i].user,
                         "EVENT Job %d FAILED_PERMANENT (exceeded %d retry attempts).",
                         rescued[i].job_id, MAX_JOB_ATTEMPTS);
        } else {
            log_line("SCHEDULER", "Job %d RUNNING -> LOST -> QUEUED (attempt %d)",
                     rescued[i].job_id, rescued[i].attempts);
            send_to_user(rescued[i].user,
                         "EVENT Job %d (attempt %d) moved back to QUEUED.",
                         rescued[i].job_id, rescued[i].attempts);
        }
    }

    free(rescued);
    free(users);

    if (requeued_any) {
        wakeup_scheduler();
    }
}

void check_worker_heartbeats(void) {
    pthread_mutex_lock(&worker_vec_mut);
    size_t n = worker_vec->size;
    if (n == 0) {
        pthread_mutex_unlock(&worker_vec_mut);
        return;
    }
    int *suspected_ids = malloc(n * sizeof(int));
    int *dead_ids = malloc(n * sizeof(int));
    WorkerSock **dead_socks = malloc(n * sizeof(WorkerSock *));
    size_t suspected_count = 0;
    size_t dead_count = 0;
    if (suspected_ids && dead_ids && dead_socks) {
        double now = monotonic_now();
        for (size_t i = 0; i < n; i++) {
            Worker *w = &worker_vec->workers[i];
            if (w->state == DEAD || w->sock == NULL) continue;
            double elapsed = now - w->last_heartbeat;
            if (elapsed >= HEARTBEAT_DEAD_SEC) {
                w->state = DEAD;
                w->missed_heartbeats = HEARTBEAT_DEAD_MISSES;
                w->jobs = 0;
                w->free_cores = w->cores;
                w->free_ram = w->ram;
                w->free_gpu = w->gpu;
                dead_ids[dead_count] = w->id;
                dead_socks[dead_count] = w->sock;
                if (w->sock) worker_sock_retain(w->sock);
                dead_count++;
            } else if (elapsed >= HEARTBEAT_SUSPECT_SEC) {
                w->missed_heartbeats = 1 + (int)((elapsed - HEARTBEAT_SUSPECT_SEC) / HEARTBEAT_INTERVAL_SEC);
                if (w->state == ALIVE) {
                    w->state = SUSPECTED;
                    suspected_ids[suspected_count++] = w->id;
                }
            }
        }
    }
    pthread_mutex_unlock(&worker_vec_mut);
    for (size_t i = 0; i < suspected_count; i++) {
        int wid = suspected_ids[i];
        log_line("SCHEDULER", "Worker %d ALIVE -> SUSPECTED (missed heartbeat)", wid);
        notify_users_on_worker(wid, "EVENT WARNING: Worker %d SUSPECTED (missed heartbeat).", wid);
    }
    for (size_t i = 0; i < dead_count; i++) {
        int wid = dead_ids[i];
        worker_sock_shutdown(dead_socks[i]);
        worker_sock_release(dead_socks[i]);
        log_line("SCHEDULER", "Worker %d -> DEAD (3 missed heartbeats)", wid);
        rescue_worker_jobs(wid);
    }
    free(suspected_ids);
    free(dead_ids);
    free(dead_socks);
}

// 0 for a, 1 for b
int choose_worker(Worker* a, Worker* b) {
    if (fabs(a->cpu_load - b->cpu_load) < 1e-6) {
        return !(a->jobs < b->jobs);
    }
    return !(a->cpu_load < b->cpu_load);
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
        Worker *chosen = NULL;
        Worker *second = NULL;
        int worker_ind = -1;
        pthread_mutex_lock(&worker_vec_mut);
        for (size_t i = 0; i < worker_vec->size; i++) {
            Worker *w = &worker_vec->workers[i];
            if (w->state == ALIVE && w->sock != NULL &&
                w->free_cores >= job->cores && w->free_ram >= job->ram && w->free_gpu >= job->gpu) {
                if (worker_ind == -1) {
                    worker_ind = (int)i;
                    chosen = w;
                } else if (choose_worker(w, chosen) == 0) {
                    worker_ind = (int)i;
                    second = chosen;
                    chosen = w;
                } else if (second == NULL || choose_worker(w, second) == 0) {
                    second = w;
                }
            }
        }
        if (worker_ind == -1) {
            pthread_mutex_unlock(&worker_vec_mut);
            pthread_mutex_unlock(&job_table->mut);
            pthread_mutex_unlock(&queue->mut);
            break;
        }
        char reason[256];
        if (second) {
            if (fabs(chosen->cpu_load - second->cpu_load) < 1e-6) {
                snprintf(reason, sizeof(reason), "chosen over %d: CPU %.1f%% vs %.1f%%, jobs %d vs %d",
                         second->id, chosen->cpu_load, second->cpu_load, chosen->jobs, second->jobs);
            } else {
                snprintf(reason, sizeof(reason), "chosen over %d: CPU %.1f%% vs %.1f%%",
                         second->id, chosen->cpu_load, second->cpu_load);
            }
        } else {
            snprintf(reason, sizeof(reason), "only qualifying worker: CPU %.1f%%, jobs %d",
                     chosen->cpu_load, chosen->jobs);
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
        job->attempts++;
        job->running_notified = 0;
        job->pending_finish = 0;
        JobDispatch dispatch = job_make_dispatch(job);
        pthread_mutex_unlock(&worker_vec_mut);
        pthread_mutex_unlock(&job_table->mut);
        pthread_mutex_unlock(&queue->mut);
        log_line("SCHEDULER", "Job %d -> Worker %d (FIFO, %s)", dispatch.job_id, worker_id, reason);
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
        int best_job_id = 0;
        int best_job_ind = -1, best_worker_ind = -1;
        Worker *best_second = NULL;
        for (int i = 0; i < queue->size; i++) {
            Job *job = job_table_get_locked(queue->job_ids[i]);
            if (!job) continue;
            int prio = get_priority(job, now);
            if (best_job_ind != -1) {
                if (prio > best_prio) continue;
                if (prio == best_prio && job->job_id >= best_job_id) {
                    continue;
                }
            }
            Worker *chosen = NULL;
            Worker *second = NULL;
            int worker_ind = -1;
            for (size_t j = 0; j < worker_vec->size; j++) {
                Worker *w = &worker_vec->workers[j];
                if (w->state == ALIVE && w->sock != NULL &&
                    w->free_cores >= job->cores && w->free_ram >= job->ram && w->free_gpu >= job->gpu) {
                    if (worker_ind == -1) {
                        worker_ind = (int)j;
                        chosen = w;
                    } else if (choose_worker(w, chosen) == 0) {
                        worker_ind = (int)j;
                        second = chosen;
                        chosen = w;
                    } else if (second == NULL || choose_worker(w, second) == 0) {
                        second = w;
                    }
                }
            }
            if (worker_ind != -1) {
                best_job_ind = i;
                best_worker_ind = worker_ind;
                best_second = second;
                best_prio = prio;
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
        char reason[256];
        if (best_second) {
            if (fabs(w->cpu_load - best_second->cpu_load) < 1e-6) {
                snprintf(reason, sizeof(reason), "chosen over %d: CPU %.1f%% vs %.1f%%, jobs %d vs %d",
                         best_second->id, w->cpu_load, best_second->cpu_load, w->jobs, best_second->jobs);
            } else {
                snprintf(reason, sizeof(reason), "chosen over %d: CPU %.1f%% vs %.1f%%",
                         best_second->id, w->cpu_load, best_second->cpu_load);
            }
        } else {
            snprintf(reason, sizeof(reason), "only qualifying worker: CPU %.1f%%, jobs %d",
                     w->cpu_load, w->jobs);
        }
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
        job->attempts++;
        job->running_notified = 0;
        job->pending_finish = 0;
        JobDispatch dispatch = job_make_dispatch(job);
        pthread_mutex_unlock(&worker_vec_mut);
        pthread_mutex_unlock(&job_table->mut);
        pthread_mutex_unlock(&queue->mut);
        log_line("SCHEDULER", "Job %d -> Worker %d (PRIORITY, effective prio %d, %s)",
                 dispatch.job_id, worker_id, best_prio, reason);
        log_line("SCHEDULER", "Job %d QUEUED -> RUNNING (Worker %d)", dispatch.job_id, worker_id);
        send_job_to_worker(ws, worker_id, dispatch);
    }
}

void worker_send_failure(int worker_id, JobDispatch job) {
    (void)job;
    int became_dead = 0;
    WorkerSock *ws = NULL;
    pthread_mutex_lock(&worker_vec_mut);
    for (size_t i = 0; i < worker_vec->size; i++) {
        if (worker_vec->workers[i].id == worker_id) {
            Worker *w = &worker_vec->workers[i];
            if (w->state != DEAD) {
                w->state = DEAD;
                w->jobs = 0;
                w->free_cores = w->cores;
                w->free_ram = w->ram;
                w->free_gpu = w->gpu;
                ws = w->sock;
                if (ws) worker_sock_retain(ws);
                became_dead = 1;
            }
            break;
        }
    }
    pthread_mutex_unlock(&worker_vec_mut);
    if (became_dead) {
        worker_sock_shutdown(ws);
        worker_sock_release(ws);
        log_line("SCHEDULER", "Worker %d -> DEAD (send failed)", worker_id);
        rescue_worker_jobs(worker_id);
    }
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
    int aborted = 0;
    pthread_mutex_lock(&ws->mut);
    if (!job_table_is_dispatch_active(job.job_id, worker_id, job.attempt)) {
        aborted = 1;
    } else if (ws->closed || ws->fd < 0) {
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
    if (aborted) return;
    if (failed) {
        worker_send_failure(worker_id, job);
    } else if (job_table_should_notify_running(job.job_id, worker_id, job.attempt)) {
        if (job.attempt > 1) {
            send_to_user(job.user, "EVENT Job %d (attempt %d) RUNNING on Worker %d.",
                         job.job_id, job.attempt, worker_id);
        } else {
            send_to_user(job.user, "EVENT Job %d RUNNING on Worker %d.",
                         job.job_id, worker_id);
        }
        JobState final_state;
        char reason[256];
        if (job_table_mark_running_notified(job.job_id, worker_id, job.attempt,
                                            &final_state, reason, sizeof(reason))) {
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
            Worker *w = &worker_vec->workers[i];
            if (w->state != DEAD) {
                w->jobs--;
                w->free_cores += job.cores;
                w->free_ram += job.ram;
                w->free_gpu += job.gpu;
            }
            break;
        }
    }
    pthread_mutex_unlock(&worker_vec_mut);
}