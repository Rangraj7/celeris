#define _POSIX_C_SOURCE 200809L
#include "../../include/msg.h"
#include "client.h"

#include <errno.h>
#include <limits.h>
#include <pthread.h>
#include <signal.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>

extern volatile sig_atomic_t g_running;
extern volatile sig_atomic_t g_follow_active;
extern volatile sig_atomic_t g_follow_interrupted;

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
        if (strcmp(flag, "-preemptible") == 0) {
            out_req->preemptible = true;
            continue;
        }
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
        } else if (strcmp(flag, "-group") == 0) {
            if (_parse_int_range(val, 1, INT_MAX, &out_req->group_id) != 0) {
                return -1;
            }
            out_req->has_group = true;
        } else if (strcmp(flag, "-depends-on") == 0) {
            if (val[0] == '\0' || strlen(val) >= sizeof(out_req->depends_on)) {
                return -1;
            }
            snprintf(out_req->depends_on, sizeof(out_req->depends_on), "%s", val);
            out_req->has_depends_on = true;
        } else if (strcmp(flag, "-every") == 0) {
            if (_parse_int_range(val, 1, INT_MAX, &out_req->every_sec) != 0) {
                return -1;
            }
        } else {
            return -1;
        }
    }

    if (!has_cores || !has_ram || !has_time || !has_prio) {
        return -1;
    }
    if (out_req->every_sec > 0 && out_req->has_depends_on) {
        return -1;
    }
    return 0;
}

static int _send_wire_line(ClientContext *ctx, const char *wire_cmd) {
    pthread_mutex_lock(&ctx->send_mut);
    int fd = ctx->sock_fd;
    int rc = (fd >= 0) ? send_msg(fd, "%s", wire_cmd) : -1;
    pthread_mutex_unlock(&ctx->send_mut);

    if (rc < 0) {
        pthread_mutex_lock(&ctx->proto_mut);
        ctx->connected = false;
        pthread_cond_broadcast(&ctx->reply_cond);
        pthread_mutex_unlock(&ctx->proto_mut);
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
    pthread_mutex_unlock(&ctx->proto_mut);

    if (_send_wire_line(ctx, wire_cmd) != 0) {
        pthread_mutex_lock(&ctx->proto_mut);
        ctx->awaiting_reply = false;
        pthread_mutex_unlock(&ctx->proto_mut);
        return -1;
    }

    pthread_mutex_lock(&ctx->proto_mut);
    while (!ctx->has_reply && ctx->connected && !ctx->reply_failed) {
        pthread_cond_wait(&ctx->reply_cond, &ctx->proto_mut);
    }
    bool ok = ctx->connected && !ctx->reply_failed && ctx->has_reply;
    ctx->awaiting_reply = false;
    pthread_mutex_unlock(&ctx->proto_mut);

    return ok ? 0 : -1;
}

static void _handle_nodes(ClientContext *ctx) {
    if (_send_and_wait_reply(ctx, "NODES") != 0) {
        printf("[Client] Connection lost while fetching nodes.\n");
        fflush(stdout);
        return;
    }

    pthread_mutex_lock(&ctx->proto_mut);
    bool is_nodes = ctx->reply_is_nodes;
    int count = ctx->nodes_received;
    char fallback_reply[sizeof(ctx->reply_line)];
    snprintf(fallback_reply, sizeof(fallback_reply), "%s", ctx->reply_line);
    char rows[CLIENT_MAX_NODES_ROWS][sizeof(ctx->nodes_lines[0])];
    for (int i = 0; i < count; i++) {
        snprintf(rows[i], sizeof(rows[i]), "%s", ctx->nodes_lines[i]);
    }
    pthread_mutex_unlock(&ctx->proto_mut);

    if (!is_nodes) {
        printf("[Client] %s\n", fallback_reply);
        fflush(stdout);
        return;
    }

    printf("Cluster Status\n");
    printf("ID   Status     Cores (Free/Total)  RAM (Free/Total)  GPU (Free/Total)  Jobs\n");
    for (int i = 0; i < count; i++) {
        int id = 0, free_c = 0, tot_c = 0, free_r = 0, tot_r = 0, free_g = 0, tot_g = 0, jobs = 0;
        char status[32] = {0};
        if (sscanf(rows[i], "%d %31s %d %d %d %d %d %d %d",
                   &id, status, &free_c, &tot_c, &free_r, &tot_r, &free_g, &tot_g, &jobs) == 9) {
            char cores_buf[32], ram_buf[32], gpu_buf[32];
            snprintf(cores_buf, sizeof(cores_buf), "%d/%d", free_c, tot_c);
            snprintf(ram_buf, sizeof(ram_buf), "%d/%d", free_r, tot_r);
            snprintf(gpu_buf, sizeof(gpu_buf), "%d/%d", free_g, tot_g);
            printf("%-4d %-10s %-17s %-17s %-17s %d\n",
                   id, status, cores_buf, ram_buf, gpu_buf, jobs);
        }
    }
    fflush(stdout);
}

static void _handle_submit(ClientContext *ctx, int argc, char **argv) {
    ClientSubmitReq req;
    if (client__parse_submit_args(argc, argv, &req) != 0) {
        printf("Usage: submit <binary> -cores <num> -ram <MB> -time <sec> -prio <1-3> "
               "[-gpu <num>] [-group <id>] [-depends-on <spec>] [-preemptible] [-every <sec>]\n");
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

    if (req.has_group) {
        size_t cur = strlen(wire);
        n = snprintf(wire + cur, sizeof(wire) - cur, " -group %d", req.group_id);
        if (n < 0 || cur + (size_t)n >= sizeof(wire)) {
            printf("[Client] Submit command too long.\n");
            fflush(stdout);
            return;
        }
    }
    if (req.has_depends_on) {
        size_t cur = strlen(wire);
        n = snprintf(wire + cur, sizeof(wire) - cur, " -depends-on %s", req.depends_on);
        if (n < 0 || cur + (size_t)n >= sizeof(wire)) {
            printf("[Client] Submit command too long.\n");
            fflush(stdout);
            return;
        }
    }
    if (req.preemptible) {
        size_t cur = strlen(wire);
        n = snprintf(wire + cur, sizeof(wire) - cur, " -preemptible");
        if (n < 0 || cur + (size_t)n >= sizeof(wire)) {
            printf("[Client] Submit command too long.\n");
            fflush(stdout);
            return;
        }
    }
    if (req.every_sec > 0) {
        size_t cur = strlen(wire);
        n = snprintf(wire + cur, sizeof(wire) - cur, " -every %d", req.every_sec);
        if (n < 0 || cur + (size_t)n >= sizeof(wire)) {
            printf("[Client] Submit command too long.\n");
            fflush(stdout);
            return;
        }
    }

    if (_send_and_wait_reply(ctx, wire) != 0) {
        printf("[Client] Connection lost while submitting job.\n");
        fflush(stdout);
        return;
    }

    pthread_mutex_lock(&ctx->proto_mut);
    char reply[sizeof(ctx->reply_line)];
    snprintf(reply, sizeof(reply), "%s", ctx->reply_line);
    pthread_mutex_unlock(&ctx->proto_mut);

    int id_num = 0;
    if (sscanf(reply, "JOB %d", &id_num) == 1) {
        printf("[Client] Job submitted.\n");
        printf("[Client] Job ID assigned: %d\n", id_num);
    } else if (sscanf(reply, "CRON %d", &id_num) == 1) {
        printf("[Client] Recurring job registered.\n");
        printf("[Client] Cron ID assigned: %d\n", id_num);
    } else if (strcmp(reply, "QUEUE_FULL") == 0) {
        printf("[Client] Job queue is full (QUEUE_FULL).\n");
    } else if (strncmp(reply, "ERROR ", 6) == 0) {
        printf("[Client] %s\n", reply + 6);
    } else {
        printf("[Client] Unexpected reply: %s\n", reply);
    }
    fflush(stdout);
}

static void _print_status_reply(const char *reply) {
    if (strncmp(reply, "ERROR ", 6) == 0) {
        printf("[Client] %s\n", reply + 6);
        fflush(stdout);
        return;
    }

    int job_id = 0;
    int worker_id = -1;
    char state[64] = {0};
    char user[256] = {0};
    long cur_ram = 0;
    long peak_ram = 0;
    long ram_limit = 0;
    long page_faults = 0;
    double cpu_time = 0.0;
    int consumed = 0;

    int fields = sscanf(reply, "STATUS %d %63s %d %255s %ld %ld %ld %ld %lf%n",
                        &job_id, state, &worker_id, user,
                        &cur_ram, &peak_ram, &ram_limit, &page_faults, &cpu_time,
                        &consumed);
    if (fields < 4) {
        printf("[Client] Unexpected status reply: %s\n", reply);
        fflush(stdout);
        return;
    }

    const char *rest = (consumed > 0) ? (reply + consumed) : "";
    while (*rest == ' ') {
        rest++;
    }

    printf("[Job %d] Status: %s\n", job_id, state);
    if (worker_id < 0) {
        printf("[Job %d] Assigned to: None\n", job_id);
    } else {
        printf("[Job %d] Assigned to: Worker %d\n", job_id, worker_id);
    }
    printf("[Job %d] User: %s\n", job_id, user);

    if (fields >= 9) {
        printf("[Job %d] RAM: %ld / %ld MB (Peak: %ld MB)\n",
               job_id, cur_ram, ram_limit, peak_ram);
        printf("[Job %d] Page Faults: %ld | CPU Time: %.2fs\n",
               job_id, page_faults, cpu_time);
    }

    if (*rest != '\0') {
        printf("[Job %d] Reason: %s\n", job_id, rest);
    }
    fflush(stdout);
}

static void _handle_status(ClientContext *ctx, int argc, char **argv) {
    int job_id = 0;
    if (argc != 2 || _parse_int_range(argv[1], 1, INT_MAX, &job_id) != 0) {
        printf("Usage: status <job_id>\n");
        fflush(stdout);
        return;
    }

    char wire[64];
    snprintf(wire, sizeof(wire), "STATUS %d", job_id);
    if (_send_and_wait_reply(ctx, wire) != 0) {
        printf("[Client] Connection lost while querying status.\n");
        fflush(stdout);
        return;
    }

    pthread_mutex_lock(&ctx->proto_mut);
    char reply[sizeof(ctx->reply_line)];
    snprintf(reply, sizeof(reply), "%s", ctx->reply_line);
    pthread_mutex_unlock(&ctx->proto_mut);

    _print_status_reply(reply);
}

static void _handle_ckpt_status(ClientContext *ctx, int argc, char **argv) {
    int job_id = 0;
    if (argc != 2 || _parse_int_range(argv[1], 1, INT_MAX, &job_id) != 0) {
        printf("Usage: ckpt-status <job_id>\n");
        fflush(stdout);
        return;
    }

    char wire[64];
    snprintf(wire, sizeof(wire), "CKPT_STATUS %d", job_id);
    if (_send_and_wait_reply(ctx, wire) != 0) {
        printf("[Client] Connection lost while querying checkpoint status.\n");
        fflush(stdout);
        return;
    }

    pthread_mutex_lock(&ctx->proto_mut);
    char reply[sizeof(ctx->reply_line)];
    snprintf(reply, sizeof(reply), "%s", ctx->reply_line);
    pthread_mutex_unlock(&ctx->proto_mut);

    if (strncmp(reply, "ERROR ", 6) == 0) {
        printf("[Client] %s\n", reply + 6);
        fflush(stdout);
        return;
    }

    int resp_jid = 0;
    long ckpt_num = 0;
    long long size_bytes = 0;
    double age_sec = 0.0;
    if (sscanf(reply, "CKPT_STATUS %d %ld %lld %lf",
               &resp_jid, &ckpt_num, &size_bytes, &age_sec) == 4) {
        printf("[Job %d] Checkpoint #%ld: %lld bytes (age: %.2fs)\n",
               resp_jid, ckpt_num, size_bytes, age_sec);
    } else {
        printf("[Client] %s\n", reply);
    }
    fflush(stdout);
}

static int _fetch_logs_once(ClientContext *ctx, int job_id, bool *out_is_error,
                            char *out_err_msg, size_t err_cap,
                            char **out_data, size_t *out_len) {
    *out_is_error = false;
    *out_data = NULL;
    *out_len = 0;

    char wire[64];
    snprintf(wire, sizeof(wire), "LOGS %d", job_id);
    if (_send_and_wait_reply(ctx, wire) != 0) {
        return -1;
    }

    pthread_mutex_lock(&ctx->proto_mut);
    bool is_logs = ctx->reply_is_logs;
    size_t nbytes = ctx->logs_nbytes;
    char *data = ctx->logs_data;
    ctx->logs_data = NULL;
    ctx->logs_nbytes = 0;
    char reply_line[sizeof(ctx->reply_line)];
    snprintf(reply_line, sizeof(reply_line), "%s", ctx->reply_line);
    pthread_mutex_unlock(&ctx->proto_mut);

    if (is_logs) {
        *out_data = data;
        *out_len = nbytes;
        return 0;
    }

    free(data);
    if (strncmp(reply_line, "ERROR ", 6) == 0) {
        *out_is_error = true;
        snprintf(out_err_msg, err_cap, "%s", reply_line + 6);
        return 0;
    }

    *out_is_error = true;
    snprintf(out_err_msg, err_cap, "Unexpected logs reply: %s", reply_line);
    return 0;
}

static void _follow_logs_stream(ClientContext *ctx, int job_id) {
    char wire[64];
    snprintf(wire, sizeof(wire), "FOLLOW %d", job_id);

    g_follow_interrupted = 0;
    g_follow_active = 1;
    client__follow_begin(ctx, job_id);

    pthread_mutex_lock(&ctx->proto_mut);
    if (!ctx->connected) {
        pthread_mutex_unlock(&ctx->proto_mut);
        client__follow_end(ctx);
        g_follow_active = 0;
        g_follow_interrupted = 0;
        printf("[Client] Connection lost while following logs.\n");
        fflush(stdout);
        return;
    }
    ctx->awaiting_reply = true;
    ctx->has_reply = false;
    ctx->reply_failed = false;
    ctx->reply_line[0] = '\0';
    pthread_mutex_unlock(&ctx->proto_mut);

    if (_send_wire_line(ctx, wire) != 0) {
        pthread_mutex_lock(&ctx->proto_mut);
        ctx->awaiting_reply = false;
        pthread_mutex_unlock(&ctx->proto_mut);
        client__follow_end(ctx);
        g_follow_active = 0;
        g_follow_interrupted = 0;
        printf("[Client] Connection lost while following logs.\n");
        fflush(stdout);
        return;
    }

    pthread_mutex_lock(&ctx->proto_mut);
    while (!ctx->has_reply && ctx->connected && !ctx->reply_failed && !g_follow_interrupted) {
        pthread_cond_wait(&ctx->reply_cond, &ctx->proto_mut);
    }
    bool lost = !ctx->connected || ctx->reply_failed;
    char initial_reply[sizeof(ctx->reply_line)];
    snprintf(initial_reply, sizeof(initial_reply), "%s", ctx->reply_line);
    ctx->awaiting_reply = false;
    pthread_mutex_unlock(&ctx->proto_mut);

    if (lost) {
        client__follow_end(ctx);
        g_follow_active = 0;
        g_follow_interrupted = 0;
        printf("\n[Client] Connection lost while following logs.\n");
        fflush(stdout);
        return;
    }

    if (strncmp(initial_reply, "ERROR ", 6) == 0) {
        client__follow_end(ctx);
        g_follow_active = 0;
        g_follow_interrupted = 0;
        printf("[Client] %s\n", initial_reply + 6);
        fflush(stdout);
        return;
    }

    bool sent_unfollow = false;
    while (g_running && !g_follow_interrupted) {
        bool interrupted = false;
        ClientStreamItem *item = client__follow_pop(ctx, &interrupted);
        if (interrupted || !g_running) {
            break;
        }
        if (!item) {
            break;
        }

        if (item->kind == CLIENT_STREAM_CHUNK) {
            if (item->data && item->len > 0) {
                fwrite(item->data, 1, item->len, stdout);
                fflush(stdout);
            }
            client__stream_item_free(item);
        } else if (item->kind == CLIENT_STREAM_END) {
            printf("\nJob %d finished (%s).\n", job_id, item->text);
            fflush(stdout);
            client__stream_item_free(item);
            break;
        } else if (item->kind == CLIENT_STREAM_ERROR) {
            printf("\n[Client] %s\n", item->text);
            fflush(stdout);
            client__stream_item_free(item);
            break;
        } else if (item->kind == CLIENT_STREAM_DISCONNECT) {
            printf("\n[Client] Connection lost while following logs.\n");
            fflush(stdout);
            client__stream_item_free(item);
            break;
        } else {
            client__stream_item_free(item);
        }
    }

    bool was_interrupted = (g_follow_interrupted != 0);
    client__follow_end(ctx);
    g_follow_active = 0;
    g_follow_interrupted = 0;

    if (was_interrupted && g_running && !sent_unfollow) {
        sent_unfollow = true;
        char unfollow_wire[64];
        snprintf(unfollow_wire, sizeof(unfollow_wire), "UNFOLLOW %d", job_id);
        _send_wire_line(ctx, unfollow_wire);
        printf("\n[Client] Stopped following logs for Job %d.\n", job_id);
        fflush(stdout);
    }
}

static void _handle_logs(ClientContext *ctx, int argc, char **argv) {
    int job_id = 0;
    bool follow = false;

    if (argc == 2) {
        if (_parse_int_range(argv[1], 1, INT_MAX, &job_id) != 0) {
            printf("Usage: logs <job_id> [-f]\n");
            fflush(stdout);
            return;
        }
    } else if (argc == 3 && strcmp(argv[2], "-f") == 0) {
        if (_parse_int_range(argv[1], 1, INT_MAX, &job_id) != 0) {
            printf("Usage: logs <job_id> [-f]\n");
            fflush(stdout);
            return;
        }
        follow = true;
    } else {
        printf("Usage: logs <job_id> [-f]\n");
        fflush(stdout);
        return;
    }

    if (follow) {
        _follow_logs_stream(ctx, job_id);
        return;
    }

    bool is_err = false;
    char err_msg[sizeof(ctx->reply_line) + 64];
    char *chunk = NULL;
    size_t chunk_len = 0;

    if (_fetch_logs_once(ctx, job_id, &is_err, err_msg, sizeof(err_msg), &chunk, &chunk_len) != 0) {
        printf("[Client] Connection lost while fetching logs.\n");
        fflush(stdout);
        return;
    }
    if (is_err) {
        printf("[Client] %s\n", err_msg);
        fflush(stdout);
        return;
    }
    if (chunk && chunk_len > 0) {
        fwrite(chunk, 1, chunk_len, stdout);
        fflush(stdout);
    }
    free(chunk);
}

static void _handle_cancel(ClientContext *ctx, int argc, char **argv) {
    int job_id = 0;
    if (argc != 2 || _parse_int_range(argv[1], 1, INT_MAX, &job_id) != 0) {
        printf("Usage: cancel <job_id>\n");
        fflush(stdout);
        return;
    }

    char wire[64];
    snprintf(wire, sizeof(wire), "CANCEL %d", job_id);
    if (_send_and_wait_reply(ctx, wire) != 0) {
        printf("[Client] Connection lost while cancelling job.\n");
        fflush(stdout);
        return;
    }

    pthread_mutex_lock(&ctx->proto_mut);
    char reply[sizeof(ctx->reply_line)];
    snprintf(reply, sizeof(reply), "%s", ctx->reply_line);
    pthread_mutex_unlock(&ctx->proto_mut);

    if (strncmp(reply, "ERROR ", 6) == 0) {
        printf("[Client] %s\n", reply + 6);
    } else if (strcmp(reply, "OK") == 0 || strncmp(reply, "CANCELLED", 9) == 0) {
        printf("[Client] Cancel requested for Job %d.\n", job_id);
    } else {
        printf("[Client] %s\n", reply);
    }
    fflush(stdout);
}

static void _handle_migrate(ClientContext *ctx, int argc, char **argv) {
    int job_id = 0;
    if (argc != 2 || _parse_int_range(argv[1], 1, INT_MAX, &job_id) != 0) {
        printf("Usage: migrate <job_id>\n");
        fflush(stdout);
        return;
    }

    char wire[64];
    snprintf(wire, sizeof(wire), "MIGRATE %d", job_id);
    if (_send_and_wait_reply(ctx, wire) != 0) {
        printf("[Client] Connection lost while requesting migration.\n");
        fflush(stdout);
        return;
    }

    pthread_mutex_lock(&ctx->proto_mut);
    char reply[sizeof(ctx->reply_line)];
    snprintf(reply, sizeof(reply), "%s", ctx->reply_line);
    pthread_mutex_unlock(&ctx->proto_mut);

    printf("[Client] %s\n", strncmp(reply, "ERROR ", 6) == 0 ? reply + 6 : reply);
    fflush(stdout);
}

static void _handle_crons(ClientContext *ctx, int argc, char **argv) {
    if (argc != 1) {
        printf("Usage: crons\n");
        fflush(stdout);
        return;
    }

    if (_send_and_wait_reply(ctx, "CRONS") != 0) {
        printf("[Client] Connection lost while listing crons.\n");
        fflush(stdout);
        return;
    }

    pthread_mutex_lock(&ctx->proto_mut);
    bool is_crons = ctx->reply_is_crons;
    int count = ctx->crons_received;
    char fallback_reply[sizeof(ctx->reply_line)];
    snprintf(fallback_reply, sizeof(fallback_reply), "%s", ctx->reply_line);
    char rows[CLIENT_MAX_CRONS_ROWS][sizeof(ctx->crons_lines[0])];
    for (int i = 0; i < count; i++) {
        snprintf(rows[i], sizeof(rows[i]), "%s", ctx->crons_lines[i]);
    }
    pthread_mutex_unlock(&ctx->proto_mut);

    if (!is_crons) {
        printf("[Client] %s\n", strncmp(fallback_reply, "ERROR ", 6) == 0 ? fallback_reply + 6 : fallback_reply);
        fflush(stdout);
        return;
    }

    if (count == 0) {
        printf("[Client] No active recurring jobs.\n");
    } else {
        for (int i = 0; i < count; i++) {
            printf("%s\n", rows[i]);
        }
    }
    fflush(stdout);
}

static void _handle_cancel_cron(ClientContext *ctx, int argc, char **argv) {
    int cron_id = 0;
    if (argc != 2 || _parse_int_range(argv[1], 1, INT_MAX, &cron_id) != 0) {
        printf("Usage: cancel-cron <cron_id>\n");
        fflush(stdout);
        return;
    }

    char wire[64];
    snprintf(wire, sizeof(wire), "CANCEL_CRON %d", cron_id);
    if (_send_and_wait_reply(ctx, wire) != 0) {
        printf("[Client] Connection lost while cancelling cron.\n");
        fflush(stdout);
        return;
    }

    pthread_mutex_lock(&ctx->proto_mut);
    char reply[sizeof(ctx->reply_line)];
    snprintf(reply, sizeof(reply), "%s", ctx->reply_line);
    pthread_mutex_unlock(&ctx->proto_mut);

    printf("[Client] %s\n", strncmp(reply, "ERROR ", 6) == 0 ? reply + 6 : reply);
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
    } else if (strcmp(argv[0], "status") == 0) {
        _handle_status(ctx, argc, argv);
    } else if (strcmp(argv[0], "ckpt-status") == 0) {
        _handle_ckpt_status(ctx, argc, argv);
    } else if (strcmp(argv[0], "logs") == 0) {
        _handle_logs(ctx, argc, argv);
    } else if (strcmp(argv[0], "cancel") == 0) {
        _handle_cancel(ctx, argc, argv);
    } else if (strcmp(argv[0], "migrate") == 0) {
        _handle_migrate(ctx, argc, argv);
    } else if (strcmp(argv[0], "crons") == 0) {
        _handle_crons(ctx, argc, argv);
    } else if (strcmp(argv[0], "cancel-cron") == 0) {
        _handle_cancel_cron(ctx, argc, argv);
    } else {
        printf("Unknown command '%s'. Available commands: nodes, submit, status, ckpt-status, logs, cancel, migrate, crons, cancel-cron\n",
               argv[0]);
        fflush(stdout);
    }

    pthread_mutex_lock(&ctx->proto_mut);
    bool still_connected = ctx->connected;
    pthread_mutex_unlock(&ctx->proto_mut);
    return still_connected ? 0 : -1;
}