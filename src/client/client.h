#pragma once

#include <stdbool.h>
#include <stddef.h>
#include "../../include/msg.h"

#define CLIENT_DEFAULT_DISCOVERY_PORT 9999
#define CLIENT_USERNAME_MAX_LEN 31
#define CLIENT_IP_MAX_LEN 64
#define CLIENT_DISCOVERY_RETRIES 3
#define CLIENT_DISCOVERY_TIMEOUT_MS 2000

typedef struct {
    char username[CLIENT_USERNAME_MAX_LEN + 1];
    bool has_cli_user;
    char fallback_ip[CLIENT_IP_MAX_LEN];
    int fallback_port;
    bool has_fallback;
    int discovery_port;
    int sock_fd;
    msg_reader_t reader;
} ClientContext;

bool client__is_valid_username(const char *name);
int client__prompt_username(char *out, size_t out_cap);
int client__parse_client_args(int argc, char **argv, ClientContext *ctx);
int client__discover_scheduler(const ClientContext *ctx, char *out_ip, size_t ip_cap, int *out_port);
int client__connect_and_login(ClientContext *ctx, const char *ip, int port);
void client__close_connection(ClientContext *ctx);