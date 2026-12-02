#define _POSIX_C_SOURCE 200809L
#include "../../include/msg.h"
#include "client.h"

#include <time.h>
#include <stdarg.h>
#include "../../include/utils.h"

#include <arpa/inet.h>
#include <errno.h>
#include <poll.h>
#include <signal.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/socket.h>
#include <unistd.h>

extern volatile sig_atomic_t g_running;
extern volatile sig_atomic_t g_follow_interrupted;

void client__stream_item_free(ClientStreamItem *item) {
    if (!item) {
        return;
    }
    free(item->data);
    free(item);
}

static void _clear_follow_queue_locked(ClientContext *ctx) {
    ClientStreamItem *cur = ctx->follow_head;
    while (cur) {
        ClientStreamItem *nxt = cur->next;
        client__stream_item_free(cur);
        cur = nxt;
    }
    ctx->follow_head = NULL;
    ctx->follow_tail = NULL;
}

static void _push_follow_item_locked(ClientContext *ctx, ClientStreamItemKind kind,
                                    char *data, size_t len, const char *text) {
    if (!ctx->follow_active) {
        free(data);
        return;
    }

    ClientStreamItem *item = (ClientStreamItem *)calloc(1, sizeof(*item));
    if (!item) {
        free(data);
        return;
    }

    item->kind = kind;
    item->data = data;
    item->len = len;
    if (text) {
        snprintf(item->text, sizeof(item->text), "%s", text);
    }

    if (!ctx->follow_tail) {
        ctx->follow_head = item;
        ctx->follow_tail = item;
    } else {
        ctx->follow_tail->next = item;
        ctx->follow_tail = item;
    }
    pthread_cond_signal(&ctx->follow_cond);
}

void client__follow_begin(ClientContext *ctx, int job_id) {
    pthread_mutex_lock(&ctx->follow_mut);
    _clear_follow_queue_locked(ctx);
    ctx->follow_active = true;
    ctx->follow_job_id = job_id;
    pthread_mutex_unlock(&ctx->follow_mut);
}

void client__follow_end(ClientContext *ctx) {
    pthread_mutex_lock(&ctx->follow_mut);
    ctx->follow_active = false;
    ctx->follow_job_id = 0;
    _clear_follow_queue_locked(ctx);
    pthread_cond_broadcast(&ctx->follow_cond);
    pthread_mutex_unlock(&ctx->follow_mut);
}

ClientStreamItem *client__follow_pop(ClientContext *ctx, bool *out_interrupted) {
    if (out_interrupted) {
        *out_interrupted = false;
    }

    pthread_mutex_lock(&ctx->follow_mut);
    while (!ctx->follow_head && ctx->follow_active && g_running && !g_follow_interrupted) {
        struct timespec ts;
        clock_gettime(CLOCK_REALTIME, &ts);
        ts.tv_nsec += 100000000L;
        if (ts.tv_nsec >= 1000000000L) {
            ts.tv_sec += 1;
            ts.tv_nsec -= 1000000000L;
        }
        pthread_cond_timedwait(&ctx->follow_cond, &ctx->follow_mut, &ts);
    }

    if (g_follow_interrupted || !g_running) {
        if (out_interrupted) {
            *out_interrupted = true;
        }
        pthread_mutex_unlock(&ctx->follow_mut);
        return NULL;
    }

    ClientStreamItem *item = ctx->follow_head;
    if (item) {
        ctx->follow_head = item->next;
        if (!ctx->follow_head) {
            ctx->follow_tail = NULL;
        }
        item->next = NULL;
    }
    pthread_mutex_unlock(&ctx->follow_mut);
    return item;
}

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

static void _reset_reply_state_locked(ClientContext *ctx) {
    ctx->has_reply = false;
    ctx->reply_failed = false;
    ctx->reply_is_nodes = false;
    ctx->nodes_expected = 0;
    ctx->nodes_received = 0;
    ctx->reply_is_crons = false;
    ctx->crons_expected = 0;
    ctx->crons_received = 0;
    ctx->reply_is_logs = false;
    ctx->logs_job_id = 0;
    ctx->logs_nbytes = 0;
    free(ctx->logs_data);
    ctx->logs_data = NULL;
    ctx->reply_line[0] = '\0';
}

/* Lock hierarchy: proto_mut -> follow_mut. Never lock proto_mut while holding follow_mut. */
static void _mark_disconnect_locked(ClientContext *ctx) {
    ctx->connected = false;
    ctx->reply_failed = true;
    ctx->has_reply = true;
    pthread_cond_broadcast(&ctx->reply_cond);

    pthread_mutex_lock(&ctx->follow_mut);
    if (ctx->follow_active) {
        _push_follow_item_locked(ctx, CLIENT_STREAM_DISCONNECT, NULL, 0, "Connection lost");
    }
    pthread_mutex_unlock(&ctx->follow_mut);
}

static int _read_raw_payload(ClientContext *ctx, size_t nbytes, char **out_payload) {
    *out_payload = NULL;
    if (nbytes == 0) {
        return 0;
    }
    char *payload = (char *)malloc(nbytes + 1);
    if (!payload) {
        return -1;
    }
    if (recv_bytes(&ctx->reader, payload, nbytes) != 1) {
        free(payload);
        return -1;
    }
    payload[nbytes] = '\0';
    *out_payload = payload;
    return 0;
}

static void _route_follow_payload_frame(ClientContext *ctx, int jid, unsigned long long nbytes_ull,
                                       bool initial_follow) {
    size_t nbytes = (size_t)nbytes_ull;
    char *payload = NULL;
    if (_read_raw_payload(ctx, nbytes, &payload) != 0) {
        pthread_mutex_lock(&ctx->proto_mut);
        _mark_disconnect_locked(ctx);
        pthread_mutex_unlock(&ctx->proto_mut);
        return;
    }

    pthread_mutex_lock(&ctx->follow_mut);
    bool matches_follow = ctx->follow_active && (ctx->follow_job_id == jid);
    if (matches_follow) {
        _push_follow_item_locked(ctx, CLIENT_STREAM_CHUNK, payload, nbytes, NULL);
        payload = NULL;
    }
    pthread_mutex_unlock(&ctx->follow_mut);
    free(payload);

    if (initial_follow) {
        pthread_mutex_lock(&ctx->proto_mut);
        if (ctx->awaiting_reply) {
            ctx->reply_is_logs = true;
            ctx->logs_job_id = jid;
            ctx->logs_nbytes = 0;
            ctx->logs_data = NULL;
            ctx->has_reply = true;
            pthread_cond_signal(&ctx->reply_cond);
        }
        pthread_mutex_unlock(&ctx->proto_mut);
    }
}

static void _route_incoming_line(ClientContext *ctx, const char *line) {
    if (strncmp(line, "EVENT ", 6) == 0) {
        pthread_mutex_lock(&ctx->proto_mut);
        printf("\r\033[K[Event] %s\n", line + 6);
        fflush(stdout);
        pthread_mutex_unlock(&ctx->proto_mut);
        return;
    }

    int jid = 0;
    unsigned long long nbytes_ull = 0;

    if (sscanf(line, "LOGS %d %llu", &jid, &nbytes_ull) == 2) {
        size_t nbytes = (size_t)nbytes_ull;
        char *payload = NULL;
        if (_read_raw_payload(ctx, nbytes, &payload) != 0) {
            pthread_mutex_lock(&ctx->proto_mut);
            _mark_disconnect_locked(ctx);
            pthread_mutex_unlock(&ctx->proto_mut);
            return;
        }

        pthread_mutex_lock(&ctx->proto_mut);
        free(ctx->logs_data);
        ctx->logs_data = NULL;
        ctx->logs_nbytes = 0;

        if (ctx->awaiting_reply) {
            ctx->reply_is_logs = true;
            ctx->logs_job_id = jid;
            ctx->logs_nbytes = nbytes;
            ctx->logs_data = payload;
            ctx->has_reply = true;
            pthread_cond_signal(&ctx->reply_cond);
        } else {
            free(payload);
        }
        pthread_mutex_unlock(&ctx->proto_mut);
        return;
    }

    if (sscanf(line, "FOLLOW %d %llu", &jid, &nbytes_ull) == 2) {
        _route_follow_payload_frame(ctx, jid, nbytes_ull, true);
        return;
    }

    if (sscanf(line, "LOG_CHUNK %d %llu", &jid, &nbytes_ull) == 2) {
        _route_follow_payload_frame(ctx, jid, nbytes_ull, false);
        return;
    }

    char end_state[64] = {0};
    if (sscanf(line, "LOG_END %d %63s", &jid, end_state) == 2) {
        pthread_mutex_lock(&ctx->follow_mut);
        if (ctx->follow_active && ctx->follow_job_id == jid) {
            _push_follow_item_locked(ctx, CLIENT_STREAM_END, NULL, 0, end_state);
        }
        pthread_mutex_unlock(&ctx->follow_mut);
        return;
    }

    if (strncmp(line, "ERROR ", 6) == 0) {
        pthread_mutex_lock(&ctx->follow_mut);
        bool in_follow = ctx->follow_active;
        if (in_follow) {
            _push_follow_item_locked(ctx, CLIENT_STREAM_ERROR, NULL, 0, line + 6);
        }
        pthread_mutex_unlock(&ctx->follow_mut);

        pthread_mutex_lock(&ctx->proto_mut);
        if (ctx->awaiting_reply) {
            snprintf(ctx->reply_line, sizeof(ctx->reply_line), "%s", line);
            ctx->has_reply = true;
            pthread_cond_signal(&ctx->reply_cond);
        } else if (!in_follow) {
            printf("\r\033[K[Client] %s\n", line + 6);
            fflush(stdout);
        }
        pthread_mutex_unlock(&ctx->proto_mut);
        return;
    }

    pthread_mutex_lock(&ctx->proto_mut);
    if (ctx->awaiting_reply) {
        if (ctx->reply_is_nodes) {
            if (ctx->nodes_received < ctx->nodes_expected && ctx->nodes_received < CLIENT_MAX_NODES_ROWS) {
                snprintf(ctx->nodes_lines[ctx->nodes_received], MSG_MAX_LEN, "%s", line);
                ctx->nodes_received++;
            }
            if (ctx->nodes_received >= ctx->nodes_expected || ctx->nodes_received >= CLIENT_MAX_NODES_ROWS) {
                ctx->has_reply = true;
                pthread_cond_signal(&ctx->reply_cond);
            }
        } else if (ctx->reply_is_crons) {
            if (ctx->crons_received < ctx->crons_expected && ctx->crons_received < CLIENT_MAX_CRONS_ROWS) {
                snprintf(ctx->crons_lines[ctx->crons_received], MSG_MAX_LEN, "%s", line);
                ctx->crons_received++;
            }
            if (ctx->crons_received >= ctx->crons_expected || ctx->crons_received >= CLIENT_MAX_CRONS_ROWS) {
                ctx->has_reply = true;
                pthread_cond_signal(&ctx->reply_cond);
            }
        } else {
            int expected_rows = 0;
            if (sscanf(line, "WORKERS %d", &expected_rows) == 1 && expected_rows >= 0) {
                ctx->reply_is_nodes = true;
                ctx->nodes_expected = expected_rows;
                ctx->nodes_received = 0;
                if (expected_rows == 0) {
                    ctx->has_reply = true;
                    pthread_cond_signal(&ctx->reply_cond);
                }
            } else if (sscanf(line, "CRONS %d", &expected_rows) == 1 && expected_rows >= 0) {
                ctx->reply_is_crons = true;
                ctx->crons_expected = expected_rows;
                ctx->crons_received = 0;
                if (expected_rows == 0) {
                    ctx->has_reply = true;
                    pthread_cond_signal(&ctx->reply_cond);
                }
            } else {
                snprintf(ctx->reply_line, MSG_MAX_LEN, "%s", line);
                ctx->has_reply = true;
                pthread_cond_signal(&ctx->reply_cond);
            }
        }
    }
    pthread_mutex_unlock(&ctx->proto_mut);
}

static void *_reader_thread_fn(void *arg) {
    ClientContext *ctx = (ClientContext *)arg;
    char line[MSG_MAX_LEN];

    while (1) {
        pthread_mutex_lock(&ctx->proto_mut);
        bool active = ctx->connected;
        pthread_mutex_unlock(&ctx->proto_mut);
        if (!active) {
            break;
        }

        int rc = recv_msg(&ctx->reader, line, sizeof(line));
        if (rc != 1) {
            pthread_mutex_lock(&ctx->proto_mut);
            _mark_disconnect_locked(ctx);
            pthread_mutex_unlock(&ctx->proto_mut);
            break;
        }

        _route_incoming_line(ctx, line);
    }

    return NULL;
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
    client__follow_end(ctx);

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
        msg_reader_init(&ctx->reader, -1);
        return -1;
    }

    char reply[MSG_MAX_LEN];
    if (recv_msg(&ctx->reader, reply, sizeof(reply)) != 1) {
        log_line("CLIENT", "Failed to receive login response from scheduler.");
        close(sock);
        msg_reader_init(&ctx->reader, -1);
        return -1;
    }

    if (strcmp(reply, "SCHEDULER LOGIN") != 0) {
        log_line("CLIENT", "Unexpected login reply from scheduler: %s", reply);
        close(sock);
        msg_reader_init(&ctx->reader, -1);
        return -1;
    }

    pthread_mutex_lock(&ctx->send_mut);
    ctx->sock_fd = sock;
    pthread_mutex_unlock(&ctx->send_mut);

    pthread_mutex_lock(&ctx->proto_mut);
    ctx->connected = true;
    ctx->awaiting_reply = false;
    _reset_reply_state_locked(ctx);
    pthread_mutex_unlock(&ctx->proto_mut);

    printf("[Client] Connected to Scheduler.\n");
    printf("Logged in as %s.\n", ctx->username);
    fflush(stdout);
    return 0;
}

int client__start_reader(ClientContext *ctx, pthread_t *out_thread) {
    if (pthread_create(out_thread, NULL, _reader_thread_fn, ctx) != 0) {
        log_line("CLIENT", "Failed to start reader thread: %s", strerror(errno));
        return -1;
    }
    return 0;
}

void client__stop_reader(ClientContext *ctx, pthread_t thread) {
    pthread_mutex_lock(&ctx->proto_mut);
    _mark_disconnect_locked(ctx);
    pthread_mutex_unlock(&ctx->proto_mut);

    pthread_mutex_lock(&ctx->send_mut);
    if (ctx->sock_fd >= 0) {
        shutdown(ctx->sock_fd, SHUT_RD);
    }
    pthread_mutex_unlock(&ctx->send_mut);

    pthread_join(thread, NULL);
}

void client__close_connection(ClientContext *ctx) {
    if (!ctx) {
        return;
    }
    client__follow_end(ctx);

    pthread_mutex_lock(&ctx->proto_mut);
    ctx->connected = false;
    ctx->awaiting_reply = false;
    ctx->has_reply = false;
    ctx->reply_failed = false;
    free(ctx->logs_data);
    ctx->logs_data = NULL;
    ctx->logs_nbytes = 0;
    pthread_mutex_unlock(&ctx->proto_mut);

    pthread_mutex_lock(&ctx->send_mut);
    if (ctx->sock_fd >= 0) {
        close(ctx->sock_fd);
        ctx->sock_fd = -1;
    }
    pthread_mutex_unlock(&ctx->send_mut);

    msg_reader_init(&ctx->reader, -1);
}