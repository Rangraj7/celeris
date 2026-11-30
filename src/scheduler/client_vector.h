#pragma once

#include <stdlib.h>
#include <string.h>
#include "utils.h"
#include "./client.h"

typedef struct {
    size_t size;
    size_t capacity;
    int next_id;
    Client* clients;
} ClientVector;

static inline ClientVector* new_client_vector(void) {
    ClientVector *vec = (ClientVector*)malloc(sizeof(ClientVector));
    if (!vec) error("scheduler: malloc error");
    vec->size = 0;
    vec->capacity = 1;
    vec->next_id = 0;
    vec->clients = (Client*)malloc(sizeof(Client));
    if (!vec->clients) error("scheduler: malloc error");
    return vec;
}

static inline int client_push_back(ClientVector* vec, const char* user, ClientSock* sock) {
    if (vec->size == vec->capacity) {
        size_t new_cap = vec->capacity * 2;
        Client *temp = (Client*)realloc(vec->clients, sizeof(Client) * new_cap);
        if (!temp) error("scheduler: realloc error");
        vec->clients = temp;
        vec->capacity = new_cap;
    }
    Client c;
    c.id = ++vec->next_id;
    strncpy(c.user, user, sizeof(c.user) - 1);
    c.user[sizeof(c.user) - 1] = '\0';
    c.sock = sock;
    vec->clients[vec->size++] = c;
    return c.id;
}

static inline ClientSock* client_remove_by_id(ClientVector* vec, int id) {
    for (size_t i = 0; i < vec->size; i++) {
        if (vec->clients[i].id == id) {
            ClientSock *cs = vec->clients[i].sock;
            if (i < vec->size - 1) {
                memmove(&vec->clients[i], &vec->clients[i + 1],
                        (vec->size - i - 1) * sizeof(Client));
            }
            vec->size--;
            return cs;
        }
    }
    return NULL;
}

// Must hold client_vec_mut
static inline ClientSock** client_get_user_socks(ClientVector* vec, const char* user, size_t* out_count) {
    size_t count = 0;
    for (size_t i = 0; i < vec->size; i++) {
        if (!strcmp(vec->clients[i].user, user) && vec->clients[i].sock != NULL) {
            count++;
        }
    }
    *out_count = count;
    if (count == 0) return NULL;
    ClientSock **res = (ClientSock**)malloc(count * sizeof(ClientSock*));
    if (!res) error("scheduler: malloc error");
    size_t idx = 0;
    for (size_t i = 0; i < vec->size; i++) {
        if (!strcmp(vec->clients[i].user, user) && vec->clients[i].sock != NULL) {
            client_sock_retain(vec->clients[i].sock);
            res[idx++] = vec->clients[i].sock;
        }
    }
    return res;
}

static inline void free_client_vector(ClientVector* vec) {
    for (size_t i = 0; i < vec->size; i++) {
        if (vec->clients[i].sock) {
            client_sock_close(vec->clients[i].sock);
            client_sock_release(vec->clients[i].sock);
        }
    }
    free(vec->clients);
    free(vec);
}