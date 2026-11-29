#pragma once

// Header-only message helpers. All functions are static inline, so this header can be
// included from any number of .c files without link errors.
// Portable to Linux and macOS.
//   Linux: the including file must make POSIX.1-2008 visible (e.g. #define _POSIX_C_SOURCE
//          200809L before any #include) for MSG_NOSIGNAL.
//   macOS: SO_NOSIGPIPE is used instead. Apple's headers hide it under _POSIX_C_SOURCE
//          unless _DARWIN_C_SOURCE is defined; this header defines it for you, but that only
//          takes effect if msg.h is included before any other system header (or you
//          define _DARWIN_C_SOURCE yourself).

#if defined(__APPLE__) && !defined(_DARWIN_C_SOURCE)
#define _DARWIN_C_SOURCE
#endif

#include <stddef.h>
#include <string.h>
#include <errno.h>
#include <stdarg.h>
#include <stdio.h>
#include <sys/types.h>
#include <sys/socket.h>
#include <netinet/in.h>

// Writing to a socket whose peer has closed raises SIGPIPE, which kills the process by
// default. Linux suppresses it per call (MSG_NOSIGNAL); macOS per socket (SO_NOSIGPIPE).
#if defined(__APPLE__)
#  ifndef SO_NOSIGPIPE
#    error "SO_NOSIGPIPE not visible: include msg.h first, or #define _DARWIN_C_SOURCE before any #include"
#  endif
#  define MSG_SEND_FLAGS_ 0
#else
#  ifndef MSG_NOSIGNAL
#    error "MSG_NOSIGNAL not visible: #define _POSIX_C_SOURCE 200809L before any #include"
#  endif
#  define MSG_SEND_FLAGS_ MSG_NOSIGNAL
#endif

// Internal: on macOS, mark the socket so send() returns EPIPE instead of raising SIGPIPE.
// Idempotent and cheap; called before every TCP send so no separate setup call is needed.
static inline void msg_nosigpipe_(int sock) {
#if defined(__APPLE__)
    int one = 1;
    (void)setsockopt(sock, SOL_SOCKET, SO_NOSIGPIPE, &one, sizeof(one));
#else
    (void)sock;
#endif
}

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

// ---- Raw bytes (binary payloads) over TCP ----
// Typical pattern for mixing text and binary on one connection:
//   sender:   send_msg(sock, "FILE %zu", size);  send_bytes(sock, data, size);
//   receiver: recv_msg(&r, line, sizeof line);   parse size;  recv_bytes(&r, buf, size);
// Always use recv_bytes (not plain recv) on a connection that has a msg_reader_t: recv_msg
// may already have buffered the first bytes of the payload.

// TCP: send exactly len raw bytes (no framing, no '\n' added). Handles partial sends.
// Returns 0 on success, -1 on error.
static inline int send_bytes(int sock, const void* buf, size_t len) {
    const unsigned char* p = (const unsigned char*)buf;
    msg_nosigpipe_(sock);
    while (len > 0) {
        // A closed peer returns EPIPE instead of killing the process with SIGPIPE
        ssize_t n = send(sock, p, len, MSG_SEND_FLAGS_);
        if (n < 0) {
            if (errno == EINTR) continue;
            return -1;
        }
        p += n;
        len -= (size_t)n;
    }
    return 0;
}

// TCP: read exactly len raw bytes into buf. Bytes already buffered by recv_msg are consumed
// first, so text messages and binary payloads can be interleaved on the same connection.
// Blocks until all len bytes arrive. For large transfers, call repeatedly in chunks.
// Returns 1 on success, 0 if the connection closed or errored before len bytes arrived
// (treat 0 as a disconnect; buf contents are then unspecified).
static inline int recv_bytes(msg_reader_t* r, void* buf, size_t len) {
    unsigned char* p = (unsigned char*)buf;
    size_t take = r->len < len ? r->len : len;
    if (take > 0) {
        memcpy(p, r->data, take);
        r->len -= take;
        memmove(r->data, r->data + take, r->len);
        p += take;
        len -= take;
    }
    while (len > 0) {
        ssize_t n = recv(r->sock, p, len, 0);
        if (n < 0 && errno == EINTR) continue;
        if (n <= 0) return 0;
        p += n;
        len -= (size_t)n;
    }
    return 1;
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
    return send_bytes(sock, buf, (size_t)len);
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