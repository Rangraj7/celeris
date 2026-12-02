#pragma once

#include <pthread.h>
#include <stdbool.h>
#include <stddef.h>
#include "../../include/msg.h"

#define CLIENT_DEFAULT_DISCOVERY_PORT 9999
#define CLIENT_USERNAME_MAX_LEN 31
#define CLIENT_IP_MAX_LEN 64
#define CLIENT_DISCOVERY_RETRIES 3
#define CLIENT_DISCOVERY_TIMEOUT_MS 2000
#define CLIENT_MAX_NODES_ROWS 256
#define CLIENT_MAX_CRONS_ROWS 1024

typedef enum {
    CLIENT_STREAM_NONE = 0,
    CLIENT_STREAM_CHUNK,
    CLIENT_STREAM_END,
    CLIENT_STREAM_ERROR,
    CLIENT_STREAM_DISCONNECT
} ClientStreamItemKind;

typedef struct ClientStreamItem {
    ClientStreamItemKind kind;
    char *data;
    size_t len;
    char text[MSG_MAX_LEN];
    struct ClientStreamItem *next;
} ClientStreamItem;

typedef struct {
    int job_id;
    char bin[1024];
    int cores;
    int ram;
    int time;
    int prio;
    int gpu;
    int group_id;
    bool has_group;
    char depends_on[512];
    bool has_depends_on;
    bool preemptible;
    int every_sec;
} ClientSubmitReq;

typedef struct {
    char username[CLIENT_USERNAME_MAX_LEN + 1];
    bool has_cli_user;

    char fallback_ip[CLIENT_IP_MAX_LEN];
    int fallback_port;
    bool has_fallback;

    int discovery_port;
    int sock_fd;
    msg_reader_t reader;

    pthread_mutex_t send_mut;
    pthread_mutex_t proto_mut;
    pthread_cond_t reply_cond;

    pthread_mutex_t follow_mut;
    pthread_cond_t follow_cond;
    bool follow_active;
    int follow_job_id;
    ClientStreamItem *follow_head;
    ClientStreamItem *follow_tail;

    bool connected;
    bool awaiting_reply;
    bool has_reply;
    bool reply_failed;

    bool reply_is_nodes;
    int nodes_expected;
    int nodes_received;
    char nodes_lines[CLIENT_MAX_NODES_ROWS][MSG_MAX_LEN];

    bool reply_is_crons;
    int crons_expected;
    int crons_received;
    char crons_lines[CLIENT_MAX_CRONS_ROWS][MSG_MAX_LEN];

    bool reply_is_logs;
    int logs_job_id;
    size_t logs_nbytes;
    char *logs_data;

    char reply_line[MSG_MAX_LEN];
} ClientContext;

bool client__is_valid_username(const char *name);
int client__prompt_username(char *out, size_t out_cap);
int client__parse_client_args(int argc, char **argv, ClientContext *ctx);

int client__discover_scheduler(const ClientContext *ctx, char *out_ip, size_t ip_cap, int *out_port);
int client__connect_and_login(ClientContext *ctx, const char *ip, int port);
void client__close_connection(ClientContext *ctx);
int client__start_reader(ClientContext *ctx, pthread_t *out_thread);
void client__stop_reader(ClientContext *ctx, pthread_t thread);

void client__follow_begin(ClientContext *ctx, int job_id);
void client__follow_end(ClientContext *ctx);
ClientStreamItem *client__follow_pop(ClientContext *ctx, bool *out_interrupted);
void client__stream_item_free(ClientStreamItem *item);

int client__parse_submit_args(int argc, char **argv, ClientSubmitReq *out_req);
int client__handle_command_line(ClientContext *ctx, char *line);