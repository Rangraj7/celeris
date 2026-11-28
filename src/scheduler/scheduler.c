#include <string.h>
#include <pthread.h>
#include <errno.h>
#include "utils.h"
#include "./udp.h"
#include "./tcp.h"

int disc_port = 9999;
int port;
int algo; // 0 = fifo, 1 = priority
int disc_sock;
int sock;
pthread_t disc_thr;

void* discovery_thread();
void* handle_connection(void* arg);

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
    // TODO: read first message to identify
    close(conn_sock);
    return NULL;
}