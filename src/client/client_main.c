#define _POSIX_C_SOURCE 200809L
#include "../../include/msg.h"
#include "client.h"

#include <pthread.h>
#include <time.h>
#include <stdarg.h>
#include "../../include/utils.h"

#include <ctype.h>
#include <errno.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

#define MAX_LINE_LEN 256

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
        if (!isalnum(c) && c != '_' && c != '.') {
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
            if (strlen(line) >= out_cap) {
                return -1;
            }
            strcpy(out, line);
            return 0;
        }

        printf("Invalid username. Use 1-31 ASCII letters, digits, '_' or '.'.\n");
    }
}

int client__parse_client_args(int argc, char **argv, ClientContext *ctx) {
    memset(ctx, 0, sizeof(*ctx));
    ctx->discovery_port = CLIENT_DEFAULT_DISCOVERY_PORT;
    ctx->sock_fd = -1;
    msg_reader_init(&ctx->reader, -1);

    int idx = 1;
    if (idx < argc && argv[idx][0] != '-') {
        if (idx + 1 >= argc || argv[idx + 1][0] == '-') {
            return -1;
        }

        if (strlen(argv[idx]) >= sizeof(ctx->fallback_ip)) {
            return -1;
        }

        int parsed_port = 0;
        if (_parse_port_str(argv[idx + 1], &parsed_port) != 0) {
            return -1;
        }

        strcpy(ctx->fallback_ip, argv[idx]);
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
            if (!client__is_valid_username(val)) {
                fprintf(stderr, "Invalid username '%s'. Use 1-31 ASCII letters, digits, '_' or '.'.\n", val);
                return -1;
            }

            strcpy(ctx->username, val);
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

int main(int argc, char **argv) {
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

    printf("Logged in as %s.\n", ctx.username);
    fflush(stdout);

    char target_ip[CLIENT_IP_MAX_LEN];
    int target_port = 0;

    if (client__discover_scheduler(&ctx, target_ip, sizeof(target_ip), &target_port) != 0) {
        if (!ctx.has_fallback) {
            log_line("CLIENT", "UDP discovery failed and no fallback scheduler address was provided.");
            return 1;
        }
        strncpy(target_ip, ctx.fallback_ip, sizeof(target_ip) - 1);
        target_ip[sizeof(target_ip) - 1] = '\0';
        target_port = ctx.fallback_port;
        log_line("CLIENT", "No discovery reply; using fallback %s:%d.", target_ip, target_port);
    }

    if (client__connect_and_login(&ctx, target_ip, target_port) != 0) {
        return 1;
    }

    printf("[Client] Connected to Scheduler.\n");
    fflush(stdout);

    char buf[MSG_MAX_LEN];
    while (recv_msg(&ctx.reader, buf, sizeof(buf)) == 1) {
        if (strncmp(buf, "EVENT ", 6) == 0) {
            printf("[Event] %s\n", buf + 6);
            fflush(stdout);
        }
    }

    log_line("CLIENT", "Disconnected from scheduler.");
    client__close_connection(&ctx);
    return 0;
}