#define _POSIX_C_SOURCE 200809L
#include"../../include/msg.h"
#include <stdint.h>
#include <sys/socket.h>
#include <arpa/inet.h>
#include <poll.h>
#include <signal.h>
#include"worker.h"
#include "../../include/utils.h"
#include <unistd.h>
#include <stdio.h>
#include <string.h>

int discover_scheduler(WorkerContext *ctx,char *scheduler_ip,int *scheduler_port) {
    int sock = socket(AF_INET, SOCK_DGRAM, 0);
    if (sock < 0) {
        log_line("WORKER", "Could not create discovery socket.");
        return -1;
    }

    //allow this socket to broadcast
    int enabled = 1;
    if (setsockopt(sock, SOL_SOCKET, SO_BROADCAST,&enabled, sizeof(enabled)) < 0) {
        close(sock);
        return -1;
    }

    struct sockaddr_in address;
    memset(&address, 0, sizeof(address));
    address.sin_family = AF_INET;
    address.sin_port = htons(ctx->discovery_port);
    address.sin_addr.s_addr = htonl(INADDR_BROADCAST);

    for (int attempt = 1; attempt <= 3; attempt++) {
        log_line("WORKER", "Looking for scheduler: attempt %d/3.",attempt);
        if (send_udp_msg(sock, &address, sizeof(address),"WORKER CON") < 0) {
            continue;
        }

        //wait up to 2 seconds for a reply
        struct pollfd pfd;
        pfd.fd = sock;
        pfd.events = POLLIN;
        pfd.revents = 0;
        int result = poll(&pfd, 1, 2000);
        if (result <= 0 || !(pfd.revents & POLLIN)) {
            continue;
        }

        char reply[256];
        if (recv_udp_msg(sock, reply, sizeof(reply),NULL, NULL) < 0) {
            continue;
        }
        char ip[64];
        int port;
        char extra;
        if (sscanf(reply, "SCHEDULER %63s %d %c",ip, &port, &extra) != 2) {
            continue;
        }

        if (port < 1 || port > 65535) {
            continue;
        }
        struct in_addr checked_ip;
        if (inet_pton(AF_INET, ip, &checked_ip) != 1) {
            continue;
        }
        strcpy(scheduler_ip, ip);
        *scheduler_port = port;
        log_line("WORKER", "Scheduler found at %s:%d.", ip, port);
        close(sock);
        return 0;
    }
    close(sock);
    return -1;
}

int connect_and_register(WorkerContext *ctx,char *ip,int port,msg_reader_t *reader) {
    int sock = socket(AF_INET, SOCK_STREAM, 0);
    if (sock < 0) {
        return -1;
    }

    struct sockaddr_in address;
    memset(&address, 0, sizeof(address));
    address.sin_family = AF_INET;
    address.sin_port = htons(port);
    if (inet_pton(AF_INET, ip, &address.sin_addr) != 1) {
        close(sock);
        return -1;
    }

    if (connect(sock, (struct sockaddr *)&address,sizeof(address)) < 0) {
        close(sock);
        return -1;
    }
    //keep this reader for the entire TCP connection active
    msg_reader_init(reader, sock);
    if (send_msg(sock, "WORKER SETUP %d %d %d",ctx->cores, ctx->ram_mb, ctx->gpu) < 0) {
        close(sock);
        return -1;
    }

    char reply[MSG_MAX_LEN];
    if (recv_msg(reader, reply, sizeof(reply)) == 0) {
        close(sock);
        return -1;
    }

    int worker_id;
    char extra;
    if (sscanf(reply, "SCHEDULER %d %c",&worker_id, &extra) != 1 || worker_id <= 0) {
        close(sock);
        return -1;
    }
    ctx->sched_fd = sock;
    ctx->worker_id = worker_id;
    return 0;
}

//completed till m2 and testing also