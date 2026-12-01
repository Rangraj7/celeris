#define _POSIX_C_SOURCE 200809L
#include "../../include/msg.h"
#include "client.h"

#include <pthread.h>
#include <time.h>
#include <stdarg.h>
#include "../../include/utils.h"

#include <arpa/inet.h>
#include <errno.h>
#include <poll.h>
#include <stdio.h>
#include <string.h>
#include <sys/socket.h>
#include <unistd.h>

static int _parse_ipv4_and_port(const char *reply, char *out_ip, size_t ip_cap, int *out_port) {
    char ip_buf[INET_ADDRSTRLEN];
    int port = 0;
    char extra = '\0';

    if (sscanf(reply, "SCHEDULER %15s %d %c", ip_buf, &port, &extra) != 2) {
        return -1;
    }

    if (port < 1 || port > 65535) {
        return -1;
    }

    struct in_addr addr;
    if (inet_pton(AF_INET, ip_buf, &addr) != 1) {
        return -1;
    }

    if (strlen(ip_buf) >= ip_cap) {
        return -1;
    }

    strcpy(out_ip, ip_buf);
    *out_port = port;
    return 0;
}

int client__discover_scheduler(const ClientContext *ctx, char *out_ip, size_t ip_cap, int *out_port) {
    int sock = socket(AF_INET, SOCK_DGRAM, 0);
    if (sock < 0) {
        log_line("CLIENT", "Failed to create UDP discovery socket: %s", strerror(errno));
        return -1;
    }

    int broadcast = 1;
    if (setsockopt(sock, SOL_SOCKET, SO_BROADCAST, &broadcast, sizeof(broadcast)) < 0) {
        log_line("CLIENT", "Failed to enable SO_BROADCAST: %s", strerror(errno));
        close(sock);
        return -1;
    }

    struct sockaddr_in dest;
    memset(&dest, 0, sizeof(dest));
    dest.sin_family = AF_INET;
    dest.sin_port = htons((uint16_t)ctx->discovery_port);
    dest.sin_addr.s_addr = htonl(INADDR_BROADCAST);

    for (int attempt = 1; attempt <= CLIENT_DISCOVERY_RETRIES; attempt++) {
        log_line("CLIENT", "Discovering scheduler via UDP port %d (attempt %d/%d)...",
                 ctx->discovery_port, attempt, CLIENT_DISCOVERY_RETRIES);

        if (send_udp_msg(sock, &dest, sizeof(dest), "CLIENT CON") < 0) {
            log_line("CLIENT", "Discovery broadcast failed: %s", strerror(errno));
            continue;
        }

        struct pollfd pfd;
        memset(&pfd, 0, sizeof(pfd));
        pfd.fd = sock;
        pfd.events = POLLIN;

        int ready;
        do {
            ready = poll(&pfd, 1, CLIENT_DISCOVERY_TIMEOUT_MS);
        } while (ready < 0 && errno == EINTR);

        if (ready <= 0 || !(pfd.revents & POLLIN)) {
            continue;
        }

        char reply[MSG_MAX_LEN];
        ssize_t n = recv_udp_msg(sock, reply, sizeof(reply), NULL, NULL);
        if (n <= 0) {
            continue;
        }

        char found_ip[CLIENT_IP_MAX_LEN];
        int found_port = 0;
        if (_parse_ipv4_and_port(reply, found_ip, sizeof(found_ip), &found_port) == 0) {
            strncpy(out_ip, found_ip, ip_cap - 1);
            out_ip[ip_cap - 1] = '\0';
            *out_port = found_port;
            log_line("CLIENT", "Scheduler discovered at %s:%d.", out_ip, *out_port);
            close(sock);
            return 0;
        }
    }

    close(sock);
    return -1;
}

int client__connect_and_login(ClientContext *ctx, const char *ip, int port) {
    int sock = socket(AF_INET, SOCK_STREAM, 0);
    if (sock < 0) {
        log_line("CLIENT", "Failed to create TCP socket: %s", strerror(errno));
        return -1;
    }

    struct sockaddr_in addr;
    memset(&addr, 0, sizeof(addr));
    addr.sin_family = AF_INET;
    addr.sin_port = htons((uint16_t)port);
    if (inet_pton(AF_INET, ip, &addr.sin_addr) != 1) {
        log_line("CLIENT", "Invalid scheduler IPv4 address: %s", ip);
        close(sock);
        return -1;
    }

    if (connect(sock, (struct sockaddr *)&addr, sizeof(addr)) < 0) {
        log_line("CLIENT", "Failed to connect to %s:%d: %s", ip, port, strerror(errno));
        close(sock);
        return -1;
    }

    msg_reader_init(&ctx->reader, sock);

    if (send_msg(sock, "CLIENT USER %s", ctx->username) < 0) {
        log_line("CLIENT", "Failed to send login handshake.");
        close(sock);
        return -1;
    }

    char reply[MSG_MAX_LEN];
    if (recv_msg(&ctx->reader, reply, sizeof(reply)) != 1) {
        log_line("CLIENT", "Failed to receive login response from scheduler.");
        close(sock);
        return -1;
    }

    if (strcmp(reply, "SCHEDULER LOGIN") != 0) {
        log_line("CLIENT", "Unexpected login reply from scheduler: %s", reply);
        close(sock);
        return -1;
    }

    ctx->sock_fd = sock;
    return 0;
}

void client__close_connection(ClientContext *ctx) {
    if (!ctx) {
        return;
    }
    if (ctx->sock_fd >= 0) {
        close(ctx->sock_fd);
        ctx->sock_fd = -1;
    }
    msg_reader_init(&ctx->reader, -1);
}