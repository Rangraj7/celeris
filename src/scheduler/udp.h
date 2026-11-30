#pragma once

#include <sys/socket.h>
#include <unistd.h>
#include <arpa/inet.h>
#include <string.h>
#include "utils.h"

static inline int get_discovery_socket(int port) {
    int sock = socket(AF_INET, SOCK_DGRAM, 0);
    if (sock == -1) {
        error("scheduler: socket error");
    }
    int opt = 1;
    if (setsockopt(sock, SOL_SOCKET, SO_REUSEADDR, &opt, sizeof(opt)) == -1) {
        error("scheduler: setsockopt error");
        exit(1);
    }
    #ifdef SO_REUSEPORT
    if (setsockopt(sock, SOL_SOCKET, SO_REUSEPORT, &opt, sizeof(opt)) == -1) {
        close(sock);
        error("scheduler: setsockopt SO_REUSEPORT error");
    }
    #endif
    struct sockaddr_in saddr;
    memset(&saddr, 0, sizeof(saddr));
    saddr.sin_family = AF_INET;
    saddr.sin_addr.s_addr = htonl(INADDR_ANY);
    saddr.sin_port = htons(port);
    if (bind(sock, (struct sockaddr*)&saddr, sizeof(saddr)) < 0) {
        close(sock);
        error("scheduler: bind error");
    }
    return sock;
}