#define _POSIX_C_SOURCE 200809L
#include "../../include/msg.h"
#include "client.h"

#include <time.h>
#include <stdarg.h>
#include "../../include/utils.h"

#include <ctype.h>
#include <errno.h>
#include <poll.h>
#include <signal.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>

#define MAX_LINE_LEN 256

volatile sig_atomic_t g_running = 1;
volatile sig_atomic_t g_follow_active = 0;
volatile sig_atomic_t g_follow_interrupted = 0;

static void _handle_sigint(int sig) {
    (void)sig;
    if (g_follow_active) {
        g_follow_interrupted = 1;
        return;
    }
    g_running = 0;
}

bool client__is_valid_username(const char *name) {
    if (!name) {
        return false;
    }
    size_t len = strlen(name);
    if (len < 1 || len > CLIENT_USERNAME_MAX_LEN) {
        return false;
    }
    for (size_t i = 0; i < len; i++) {
        unsigned char c = (unsigned char)name[i];
        if (!isalnum(c) && c != '_' && c != '.' && c != '-') {
            return false;
        }
    }
    return true;
}

static int _parse_port_str(const char *text, int *out_port) {
    if (!text || *text == '\0') {
        return -1;
    }
    errno = 0;
    char *end = NULL;
    long val = strtol(text, &end, 10);
    if (errno != 0 || end == text || *end != '\0' || val < 1 || val > 65535) {
        return -1;
    }
    *out_port = (int)val;
    return 0;
}

static void _trim_line_endings(char *line) {
    size_t len = strlen(line);
    while (len > 0 && (line[len - 1] == '\n' || line[len - 1] == '\r')) {
        line[len - 1] = '\0';
        len--;
    }
}

int client__prompt_username(char *out, size_t out_cap) {
    char line[MAX_LINE_LEN];
    while (1) {
        printf("Username: ");
        fflush(stdout);

        if (!fgets(line, sizeof(line), stdin)) {
            if (feof(stdin)) {
                return -1;
            }
            if (errno == EINTR) {
                clearerr(stdin);
                continue;
            }
            return -1;
        }

        _trim_line_endings(line);
        if (client__is_valid_username(line)) {
            size_t len = strlen(line);
            if (len >= out_cap) {
                return -1;
            }
            memcpy(out, line, len + 1);
            return 0;
        }

        printf("Invalid username. Use 1-31 ASCII letters, digits, '_', '.' or '-'.\n");
    }
}

int client__parse_client_args(int argc, char **argv, ClientContext *ctx) {
    memset(ctx, 0, sizeof(*ctx));
    ctx->discovery_port = CLIENT_DEFAULT_DISCOVERY_PORT;
    ctx->sock_fd = -1;
    msg_reader_init(&ctx->reader, -1);
    pthread_mutex_init(&ctx->send_mut, NULL);
    pthread_mutex_init(&ctx->proto_mut, NULL);
    pthread_cond_init(&ctx->reply_cond, NULL);
    pthread_mutex_init(&ctx->follow_mut, NULL);
    pthread_cond_init(&ctx->follow_cond, NULL);

    int idx = 1;
    if (idx < argc && argv[idx][0] != '-') {
        if (idx + 1 >= argc || argv[idx + 1][0] == '-') {
            return -1;
        }
        size_t ip_len = strlen(argv[idx]);
        if (ip_len >= sizeof(ctx->fallback_ip)) {
            return -1;
        }
        int parsed_port = 0;
        if (_parse_port_str(argv[idx + 1], &parsed_port) != 0) {
            return -1;
        }
        memcpy(ctx->fallback_ip, argv[idx], ip_len + 1);
        ctx->fallback_port = parsed_port;
        ctx->has_fallback = true;
        idx += 2;
    }

    while (idx < argc) {
        const char *flag = argv[idx++];
        if (idx >= argc) {
            return -1;
        }
        const char *val = argv[idx++];

        if (strcmp(flag, "-user") == 0) {
            size_t user_len = strlen(val);
            if (!client__is_valid_username(val) || user_len >= sizeof(ctx->username)) {
                fprintf(stderr, "Invalid username '%s'. Use 1-31 ASCII letters, digits, '_', '.' or '-'.\n", val);
                return -1;
            }
            memcpy(ctx->username, val, user_len + 1);
            ctx->has_cli_user = true;
        } else if (strcmp(flag, "-discovery-port") == 0) {
            int disc_port = 0;
            if (_parse_port_str(val, &disc_port) != 0) {
                return -1;
            }
            ctx->discovery_port = disc_port;
        } else {
            return -1;
        }
    }

    return 0;
}

static bool _resolve_target(ClientContext *ctx, char *target_ip, size_t ip_cap, int *target_port) {
    if (client__discover_scheduler(ctx, target_ip, ip_cap, target_port) == 0) {
        return true;
    }
    if (!ctx->has_fallback || ip_cap == 0) {
        log_line("CLIENT", "UDP discovery failed and no fallback scheduler address was provided.");
        return false;
    }
    size_t copy_len = strnlen(ctx->fallback_ip, ip_cap - 1);
    memcpy(target_ip, ctx->fallback_ip, copy_len);
    target_ip[copy_len] = '\0';
    *target_port = ctx->fallback_port;
    log_line("CLIENT", "No discovery reply; using fallback %s:%d.", target_ip, *target_port);
    return true;
}

static void _run_session(ClientContext *ctx) {
    pthread_t reader_tid;
    if (client__start_reader(ctx, &reader_tid) != 0) {
        client__close_connection(ctx);
        return;
    }

    char cmd_buf[MSG_MAX_LEN];
    bool need_prompt = true;

    while (g_running) {
        pthread_mutex_lock(&ctx->proto_mut);
        bool active = ctx->connected;
        pthread_mutex_unlock(&ctx->proto_mut);
        if (!active) {
            break;
        }

        if (need_prompt) {
            printf("client> ");
            fflush(stdout);
            need_prompt = false;
        }

        struct pollfd pfd;
        memset(&pfd, 0, sizeof(pfd));
        pfd.fd = STDIN_FILENO;
        pfd.events = POLLIN;

        int ready = poll(&pfd, 1, 200);
        if (ready < 0) {
            if (errno == EINTR) {
                continue;
            }
            break;
        }

        if (ready == 0 || !(pfd.revents & POLLIN)) {
            continue;
        }

        if (!fgets(cmd_buf, sizeof(cmd_buf), stdin)) {
            if (errno == EINTR) {
                clearerr(stdin);
                continue;
            }
            g_running = 0;
            break;
        }

        _trim_line_endings(cmd_buf);
        if (client__handle_command_line(ctx, cmd_buf) != 0) {
            break;
        }
        need_prompt = true;
    }

    client__stop_reader(ctx, reader_tid);
    client__close_connection(ctx);
}

int main(int argc, char **argv) {
    struct sigaction sa;
    memset(&sa, 0, sizeof(sa));
    sa.sa_handler = _handle_sigint;
    sigemptyset(&sa.sa_mask);
    sigaction(SIGINT, &sa, NULL);

    ClientContext ctx;
    if (client__parse_client_args(argc, argv, &ctx) != 0) {
        fprintf(stderr, "Usage: ./client [<scheduler_ip> <scheduler_port>] [-user <username>] [-discovery-port <port>]\n");
        return 1;
    }

    if (!ctx.has_cli_user) {
        if (client__prompt_username(ctx.username, sizeof(ctx.username)) != 0) {
            fprintf(stderr, "Failed to read username.\n");
            return 1;
        }
    }

    while (g_running) {
        char target_ip[CLIENT_IP_MAX_LEN];
        int target_port = 0;
        if (!_resolve_target(&ctx, target_ip, sizeof(target_ip), &target_port)) {
            return 1;
        }

        if (client__connect_and_login(&ctx, target_ip, target_port) != 0) {
            if (!g_running) {
                break;
            }
            sleep(1);
            continue;
        }

        _run_session(&ctx);
        if (g_running) {
            log_line("CLIENT", "Connection lost. Re-running discovery...");
        }
    }

    pthread_cond_destroy(&ctx.follow_cond);
    pthread_mutex_destroy(&ctx.follow_mut);
    pthread_cond_destroy(&ctx.reply_cond);
    pthread_mutex_destroy(&ctx.proto_mut);
    pthread_mutex_destroy(&ctx.send_mut);
    return 0;
}