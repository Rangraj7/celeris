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
    char username[CLIENT_USERNAME_MAX_LEN + 1]; // stores validated username + '\0'
    bool has_cli_user; // whether -user was passed
    char fallback_ip[CLIENT_IP_MAX_LEN]; // fallback address (if provided)
    int fallback_port; // fallback port (if provided)
    bool has_fallback; // whether fallback ip and port were provided
    int discovery_port; // defaults to 9999, or overwritten by -discovery-port
    int sock_fd; // tcp socket descripter
    msg_reader_t reader; // line reader for sock_fd
} ClientContext;

/* Username validation helper (prototype) */
bool client__is_valid_username(const char* name);

/* Username prompt (prototype) */
int client__prompt_username(char* out, size_t out_cap);

/* Parser for CLI arguments (prototype) */
int client__parse_client_args(int argc, char** argv, ClientContext *ctx);

int client__discover_scheduler(const ClientContext *ctx, char* out_ip, size_t ip_cap, int* out_port);
