#define _POSIX_C_SOURCE 200809L
#include "../../include/msg.h"
#include "client.h"

#include <errno.h>
#include <limits.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

static int _parse_int_range(const char *s, int min_val, int max_val, int *out) {
    if (!s || *s == '\0') {
        return -1;
    }
    errno = 0;
    char *end = NULL;
    long val = strtol(s, &end, 10);
    if (errno != 0 || end == s || *end != '\0' || val < min_val || val > max_val) {
        return -1;
    }
    *out = (int)val;
    return 0;
}

int client__parse_submit_args(int argc, char **argv, ClientSubmitReq *out_req) {
    if (argc < 2 || !argv[1] || argv[1][0] == '\0') {
        return -1;
    }

    memset(out_req, 0, sizeof(*out_req));
    if (strlen(argv[1]) >= sizeof(out_req->bin)) {
        return -1;
    }
    strcpy(out_req->bin, argv[1]);
    out_req->gpu = 0;

    bool has_cores = false;
    bool has_ram = false;
    bool has_time = false;
    bool has_prio = false;

    int i = 2;
    while (i < argc) {
        const char *flag = argv[i++];
        if (i >= argc) {
            return -1;
        }
        const char *val = argv[i++];

        if (strcmp(flag, "-cores") == 0) {
            if (_parse_int_range(val, 1, INT_MAX, &out_req->cores) != 0) {
                return -1;
            }
            has_cores = true;
        } else if (strcmp(flag, "-ram") == 0) {
            if (_parse_int_range(val, 1, INT_MAX, &out_req->ram) != 0) {
                return -1;
            }
            has_ram = true;
        } else if (strcmp(flag, "-time") == 0) {
            if (_parse_int_range(val, 1, INT_MAX, &out_req->time) != 0) {
                return -1;
            }
            has_time = true;
        } else if (strcmp(flag, "-prio") == 0) {
            if (_parse_int_range(val, 1, 3, &out_req->prio) != 0) {
                return -1;
            }
            has_prio = true;
        } else if (strcmp(flag, "-gpu") == 0) {
            if (_parse_int_range(val, 0, INT_MAX, &out_req->gpu) != 0) {
                return -1;
            }
        } else {
            return -1;
        }
    }

    if (!has_cores || !has_ram || !has_time || !has_prio) {
        return -1;
    }
    return 0;
}

static int _send_and_wait_reply(ClientContext *ctx, const char *wire_cmd) {
    pthread_mutex_lock(&ctx->proto_mut);
    if (!ctx->connected) {
        pthread_mutex_unlock(&ctx->proto_mut);
        return -1;
    }
    ctx->awaiting_reply = true;
    ctx->has_reply = false;
    ctx->reply_is_nodes = false;
    ctx->nodes_expected = 0;
    ctx->nodes_received = 0;
    ctx->reply_line[0] = '\0';
    pthread_mutex_unlock(&ctx->proto_mut);

    pthread_mutex_lock(&ctx->send_mut);
    int rc = send_msg(ctx->sock_fd, "%s", wire_cmd);
    pthread_mutex_unlock(&ctx->send_mut);

    if (rc < 0) {
        pthread_mutex_lock(&ctx->proto_mut);
        ctx->awaiting_reply = false;
        ctx->connected = false;
        pthread_mutex_unlock(&ctx->proto_mut);
        return -1;
    }

    pthread_mutex_lock(&ctx->proto_mut);
    while (!ctx->has_reply && ctx->connected) {
        pthread_cond_wait(&ctx->reply_cond, &ctx->proto_mut);
    }
    bool still_connected = ctx->connected;
    ctx->awaiting_reply = false;
    pthread_mutex_unlock(&ctx->proto_mut);

    return still_connected ? 0 : -1;
}

static void _handle_nodes(ClientContext *ctx) {
    if (_send_and_wait_reply(ctx, "NODES") != 0) {
        printf("[Client] Connection lost while fetching nodes.\n");
        fflush(stdout);
        return;
    }

    pthread_mutex_lock(&ctx->proto_mut);
    int count = ctx->nodes_received;
    char rows[256][MSG_MAX_LEN];
    for (int i = 0; i < count; i++) {
        snprintf(rows[i], MSG_MAX_LEN, "%s", ctx->nodes_lines[i]);
    }
    pthread_mutex_unlock(&ctx->proto_mut);

    printf("Cluster Status\n");
    printf("ID   Status     Cores (Free/Total)  RAM (Free/Total)  GPU (Free/Total)  Jobs\n");
    for (int i = 0; i < count; i++) {
        int id = 0, free_c = 0, tot_c = 0, free_r = 0, tot_r = 0, free_g = 0, tot_g = 0, jobs = 0;
        char status[32] = {0};
        if (sscanf(rows[i], "%d %31s %d %d %d %d %d %d %d",
                   &id, status, &free_c, &tot_c, &free_r, &tot_r, &free_g, &tot_g, &jobs) == 9) {
            printf("%-4d %-10s %-17s %-17s %-17s %d\n",
                   id, status,
                   (char[32]){0}, (char[32]){0}, (char[32]){0}, jobs);
            (void)free_c; (void)tot_c; (void)free_r; (void)tot_r; (void)free_g; (void)tot_g;
        }
    }
    fflush(stdout);
}

static void _handle_submit(ClientContext *ctx, int argc, char **argv) {
    ClientSubmitReq req;
    if (client__parse_submit_args(argc, argv, &req) != 0) {
        printf("Usage: submit <binary> -cores <num> -ram <MB> -time <sec> -prio <1-3> [-gpu <num>]\n");
        fflush(stdout);
        return;
    }

    char wire[MSG_MAX_LEN];
    int n = snprintf(wire, sizeof(wire), "SUBMIT %s %d %d %d %d %d",
                     req.bin, req.cores, req.ram, req.time, req.prio, req.gpu);
    if (n < 0 || (size_t)n >= sizeof(wire)) {
        printf("[Client] Submit command too long.\n");
        fflush(stdout);
        return;
    }

    if (_send_and_wait_reply(ctx, wire) != 0) {
        printf("[Client] Connection lost while submitting job.\n");
        fflush(stdout);
        return;
    }

    pthread_mutex_lock(&ctx->proto_mut);
    char reply[MSG_MAX_LEN];
    snprintf(reply, sizeof(reply), "%s", ctx->reply_line);
    pthread_mutex_unlock(&ctx->proto_mut);

    int job_id = 0;
    if (sscanf(reply, "JOB %d", &job_id) == 1) {
        printf("[Client] Job submitted.\n");
        printf("[Client] Job ID assigned: %d\n", job_id);
    } else if (strcmp(reply, "QUEUE_FULL") == 0) {
        printf("[Client] Job queue is full (QUEUE_FULL).\n");
    } else {
        printf("[Client] Unexpected reply: %s\n", reply);
    }
    fflush(stdout);
}

int client__handle_command_line(ClientContext *ctx, char *line) {
    char *argv[64];
    int argc = 0;
    char *saveptr = NULL;

    char *tok = strtok_r(line, " \t\r\n", &saveptr);
    while (tok != NULL && argc < 64) {
        argv[argc++] = tok;
        tok = strtok_r(NULL, " \t\r\n", &saveptr);
    }

    if (argc == 0) {
        return 0;
    }

    if (strcmp(argv[0], "nodes") == 0) {
        if (argc != 1) {
            printf("Usage: nodes\n");
            fflush(stdout);
            return 0;
        }
        _handle_nodes(ctx);
    } else if (strcmp(argv[0], "submit") == 0) {
        _handle_submit(ctx, argc, argv);
    } else {
        printf("Unknown command '%s'. Available commands: nodes, submit\n", argv[0]);
        fflush(stdout);
    }

    pthread_mutex_lock(&ctx->proto_mut);
    bool still_connected = ctx->connected;
    pthread_mutex_unlock(&ctx->proto_mut);
    return still_connected ? 0 : -1;
}