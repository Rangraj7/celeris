#pragma once

#include <sys/socket.h>
#include <unistd.h>
#include <arpa/inet.h>
#include <string.h>
#include "utils.h"

static inline int get_tcp_socket(int port) {
    int sock = socket(AF_INET, SOCK_STREAM, 0);
    if (sock == -1) {
        error("scheduler: socket error");
    }
    int opt = 1;
    if (setsockopt(sock, SOL_SOCKET, SO_REUSEADDR, &opt, sizeof(opt)) == -1) {
        error("scheduler: setsockopt error");
        exit(1);
    }
    struct sockaddr_in saddr;
    memset(&saddr, 0, sizeof(saddr));
    saddr.sin_family = AF_INET;
    saddr.sin_addr.s_addr = htonl(INADDR_ANY);
    saddr.sin_port = htons(port);
    if (bind(sock, (struct sockaddr*)&saddr, sizeof(saddr)) < 0) {
        close(sock);
        error("scheduler: bind error");
    }
    if (listen(sock, 128) < 0) {
        close(sock);
        error("scheduler: listen error");
    }
    return sock;
}