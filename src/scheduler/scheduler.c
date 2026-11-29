#include <string.h>
#include <pthread.h>
#include <errno.h>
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
pthread_t disc_thr;
WorkerVector *worker_vec;
pthread_mutex_t worker_vec_mut;

typedef struct {
    int conn_sock;
    Worker worker;
} worker_args_t;

typedef struct {
    int conn_sock;
    char user[256];
} client_args_t;

void* discovery_thread();
void* handle_connection(void* arg);
void* handle_worker(void* arg);
void* handle_client(void* arg);

int main(int argc, char** argv) {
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
    pthread_create(&disc_thr, NULL, discovery_thread, NULL);
    pthread_detach(disc_thr);
    printf("[SCHEDULER] Started on port %d. Algorithm: %s\n", port, algo == 0 ? "FIFO" : "PRIORITY");
    printf("[SCHEDULER] Discovery responder listening on UDP port %d.\n", disc_port);
    printf("[SCHEDULER] Listening for incoming connections...");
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
    pthread_mutex_destroy(&worker_vec_mut);
    return 0;
}

void get_local_ip(char* buf, struct sockaddr_in* addr) {
    sprintf(buf, "127.0.0.1");
    int tmp = socket(AF_INET, SOCK_DGRAM, 0);
    if (tmp < 0) return;
    if (connect(tmp, (const struct sockaddr *)addr, sizeof(*addr)) == 0) {
        struct sockaddr_in local_addr;
        socklen_t len = sizeof(local_addr);
        if (getsockname(tmp, (struct sockaddr *)&local_addr, &len) == 0) {
            inet_ntop(AF_INET, &local_addr.sin_addr, buf, sizeof(buf));
        }
    }
    close(tmp);
}

void* discovery_thread() {
    char buf[256];
    while (1) {
        struct sockaddr_in saddr;
        socklen_t slen = sizeof(saddr);
        memset(&saddr, 0, slen);
        ssize_t n = recvfrom(disc_sock, buf, sizeof(buf) - 1, 0, (struct sockaddr*)&saddr, &slen);
        if (n < 0) {
            if (errno == EINTR) continue;
            error("scheduler: recv error");
        }
        buf[n] = '\0';
        if (!strcmp(buf, "WORKER CON")) {
            char ip[INET_ADDRSTRLEN];
            get_local_ip(ip, &saddr);
            char reply[256];
            sprintf(reply, "SCHEDULER %s %d", ip, port);
            sendto(disc_sock, reply, strlen(reply), 0, (struct sockaddr*)&saddr, slen);
        }
    }
    return NULL;
}

void* handle_connection(void* arg) {
    int conn_sock = *(int*)arg;
    free(arg);
    char buf[256];
    int n = recv(conn_sock, buf, sizeof(buf) - 1, 0);
    if (n <= 0) {
        error("scheduler: recv error");
    }
    buf[n] = '\0';
    char *tok = strtok(buf, " ");
    if (!strcmp(tok, "WORKER")) {
        tok = strtok(NULL, " ");
        if (tok != NULL && !strcmp(tok, "SETUP")) {
            tok = strtok(NULL, " ");
            int cores, ram, gpu;
            if (tok != NULL) {
                sscanf(tok, "%d", &cores);
                tok = strtok(NULL, " ");
                if (tok != NULL) {
                    sscanf(tok, "%d", &ram);
                    tok = strtok(NULL, " ");
                    if (tok != NULL) {
                        sscanf(tok, "%d", &gpu);
                        pthread_mutex_lock(&worker_vec_mut);
                        Worker worker = {
                            .id = worker_vec->size + 1,
                            .cores = cores,
                            .ram = ram,
                            .gpu = gpu,
                            .state = ALIVE
                        };
                        push_back(worker_vec, worker);
                        pthread_mutex_unlock(&worker_vec_mut);
                        printf("[SCHEDULER] Worker %d connected. Cores: %d, RAM: %dMB, GPU: %d\n",
                                    worker.id, worker.cores, worker.ram, worker.gpu);
                        worker_args_t* args = malloc(sizeof(worker_args_t));
                        args->conn_sock = conn_sock;
                        args->worker = worker;
                        pthread_t thr;
                        pthread_create(&thr, NULL, handle_worker, args);
                        pthread_detach(thr);
                        return NULL;
                    }
                }
            }
        }
    } else if (!strcmp(tok, "CLIENT")) {
        tok = strtok(NULL, " ");
        if (tok != NULL && !strcmp(tok, "USER")) {
            tok = strtok(NULL, " ");
            if (tok != NULL) {
                printf("[SCHEDULER] Client '%s' connnected.\n", tok);
                client_args_t* args = malloc(sizeof(client_args_t));
                args->conn_sock = conn_sock;
                strcpy(args->user, tok);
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
    int conn_sock = args->conn_sock;
    Worker worker = args->worker;
    free(args);
    char buf[1024];
    sprintf(buf, "SCHEDULER %d", worker.id);
    if (send(conn_sock, buf, strlen(buf), 0) < 0) {
        close(conn_sock);
        error("scheduler: send error");
    }
    return NULL;
}

void* handle_client(void* arg) {
    client_args_t* args = (client_args_t*)arg;
    int conn_sock = args->conn_sock;
    char user[256];
    strcpy(user, args->user);
    free(args);
    char buf[1024];
    char tmp[1024];
    sprintf(buf, "SCHEDULER LOGIN");
    if (send(conn_sock, buf, strlen(buf), 0) < 0) {
        close(conn_sock);
        error("scheduler: send error");
    }
    while (1) {
        int n = recv(conn_sock, buf, sizeof(buf), 0);
        if (n <= 0) {
            if (n < 0 && errno == EINTR) continue;
            error("scheduler: recv error");
        }
        strcpy(tmp,buf);
        char *tok = strtok(tmp, " ");
        if (!strcmp(tok, "SUBMIT")) {
            Job job;
            sscanf(buf, "SUBMIT %s %d %d %d %d %d", job.bin, &job.cores, &job.ram, &job.time, &job.prio, &job.gpu);
            job.id = get_next_job_id();
            job.state = QUEUED;
            add_job(job);
        }
    }
    return NULL;
}