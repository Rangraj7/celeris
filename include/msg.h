#pragma once

#ifndef MSG_NOSIGNAL
#define MSG_NOSIGNAL 0
#endif

// Header-only message helpers. All functions are static inline, so this header can be
// included from any number of .c files without link errors.
// The including file must make POSIX.1-2008 visible (e.g. #define _POSIX_C_SOURCE 200809L
// before any #include) for MSG_NOSIGNAL.

#include <stddef.h>
#include <string.h>
#include <errno.h>
#include <stdarg.h>
#include <stdio.h>
#include <sys/types.h>
#include <sys/socket.h>
#include <netinet/in.h>

// Maximum message length, including the terminating '\n'.
#define MSG_MAX_LEN 1024

// Per-connection receive buffer. TCP is a byte stream, so one recv() can return
// part of a message or several messages; this keeps leftover bytes between calls.
// Use exactly one reader per TCP connection, and keep it for the connection's lifetime.
typedef struct {
    int sock;
    size_t len;
    char data[MSG_MAX_LEN];
} msg_reader_t;

// Set up a reader for a newly accepted/connected TCP socket.
static inline void msg_reader_init(msg_reader_t* r, int sock) {
    r->sock = sock;
    r->len = 0;
}

// TCP: read the next message into out, without its '\n' (a trailing '\r' is also removed).
// Blocks until a full message arrives.
// Returns 1 on success, 0 if the connection closed, errored, or sent a message
// longer than MSG_MAX_LEN (treat 0 as a disconnect).
static inline int recv_msg(msg_reader_t* r, char* out, size_t out_cap) {
    while (1) {
        char* nl = memchr(r->data, '\n', r->len);
        if (nl != NULL) {
            size_t line_len = (size_t)(nl - r->data);
            size_t copy_len = line_len;
            if (copy_len > 0 && r->data[copy_len - 1] == '\r') copy_len--;
            if (copy_len >= out_cap) copy_len = out_cap - 1;
            memcpy(out, r->data, copy_len);
            out[copy_len] = '\0';
            r->len -= line_len + 1;
            memmove(r->data, nl + 1, r->len);
            return 1;
        }
        if (r->len == sizeof(r->data)) return 0; // no '\n' within buffer: message too long
        ssize_t n = recv(r->sock, r->data + r->len, sizeof(r->data) - r->len, 0);
        if (n < 0 && errno == EINTR) continue;
        if (n <= 0) return 0;
        r->len += (size_t)n;
    }
}

// Internal: formats fmt into buf and appends '\n'. Returns total length, or -1 if it doesn't fit.
static inline int msg_format_(char* buf, size_t cap, const char* fmt, va_list ap) {
    int n = vsnprintf(buf, cap, fmt, ap);
    if (n < 0 || (size_t)n + 1 > cap - 1) return -1; // need room for '\n' (and vsnprintf's '\0')
    buf[n] = '\n';
    buf[n + 1] = '\0';
    return n + 1;
}

// TCP: printf-style send. The '\n' terminator is appended for you, so don't include one.
// Handles partial sends. Returns 0 on success, -1 on error or if the message is too long.
__attribute__((format(printf, 2, 3)))
static inline int send_msg(int sock, const char* fmt, ...) {
    char buf[MSG_MAX_LEN + 1];
    va_list ap;
    va_start(ap, fmt);
    int len = msg_format_(buf, sizeof(buf), fmt, ap);
    va_end(ap);
    if (len < 0) return -1;
    const char* p = buf;
    size_t left = (size_t)len;
    while (left > 0) {
        // MSG_NOSIGNAL: a closed peer returns EPIPE instead of killing the process with SIGPIPE
        ssize_t n = send(sock, p, left, MSG_NOSIGNAL);
        if (n < 0) {
            if (errno == EINTR) continue;
            return -1;
        }
        p += n;
        left -= (size_t)n;
    }
    return 0;
}

// UDP: receive one datagram into out, with any trailing '\n' / '\r' removed.
// from / from_len may be NULL if you don't need the sender's address.
// Returns the message length (>= 0) on success, -1 on error.
static inline ssize_t recv_udp_msg(int sock, char* out, size_t out_cap,
                                   struct sockaddr_in* from, socklen_t* from_len) {
    ssize_t n;
    do {
        n = recvfrom(sock, out, out_cap - 1, 0, (struct sockaddr*)from, from_len);
    } while (n < 0 && errno == EINTR);
    if (n < 0) return -1;
    while (n > 0 && (out[n - 1] == '\n' || out[n - 1] == '\r')) n--;
    out[n] = '\0';
    return n;
}

// UDP: printf-style send to `to`. The '\n' terminator is appended for you.
// Returns 0 on success, -1 on error or if the message is too long.
__attribute__((format(printf, 4, 5)))
static inline int send_udp_msg(int sock, const struct sockaddr_in* to, socklen_t to_len,
                               const char* fmt, ...) {
    char buf[MSG_MAX_LEN + 1];
    va_list ap;
    va_start(ap, fmt);
    int len = msg_format_(buf, sizeof(buf), fmt, ap);
    va_end(ap);
    if (len < 0) return -1;
    ssize_t n;
    do {
        n = sendto(sock, buf, (size_t)len, 0, (const struct sockaddr*)to, to_len);
    } while (n < 0 && errno == EINTR);
    return n == len ? 0 : -1;
}