#define _POSIX_C_SOURCE 200809L
#include "worker.h"
#include "logger.h"

#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>
#ifdef __APPLE__
#include <sys/sysctl.h>
#endif

static int parse_args(int argc, char **argv, WorkerContext *ctx) {
    memset(ctx, 0, sizeof(*ctx));
    ctx->worker_id = -1;
    ctx->sched_fd = -1;
    ctx->state = WORKER_ALIVE;
    ctx->discovery_port = DEFAULT_DISCOVERY_PORT;
    ctx->is_root = (geteuid() == 0);

    /* TODO:
     * 1. Check if argv[1] and argv[2] are optional [<scheduler_ip> <scheduler_port>]
     *    (i.e. don't start with '-'). If so, save them and set ctx->has_fallback = true.
     * 2. Loop through remaining flags:
     *      -cores <num>          (required)
     *      -ram <MB>             (required)
     *      -gpu <num>            (optional, default 0)
     *      -discovery-port <p>   (optional, default 9999)
     * 3. Validate that -cores and -ram were provided and are > 0. Return -1 on error.
     */
    (void)argc;
    (void)argv;
    return 0;
}

static void clamp_hardware_limits(WorkerContext *ctx) {
    /* TODO:
     * 1. Get real CPU cores via sysconf(_SC_NPROCESSORS_ONLN).
     *    If ctx->cores > real_cores, clamp it and log a warning with log_line().
     * 2. Get real RAM in MB:
     *    - Linux: sysconf(_SC_PHYS_PAGES) * sysconf(_SC_PAGESIZE)
     *    - macOS (#ifdef __APPLE__): sysctlbyname("hw.memsize", ...) or sysconf
     *    If ctx->ram_mb > real_ram_mb, clamp it and log a warning with log_line().
     * 3. Leave ctx->gpu untouched.
     */
    (void)ctx;
}

int main(int argc, char **argv) {
    WorkerContext ctx;

    if (parse_args(argc, argv, &ctx) != 0) {
        fprintf(stderr,
                "Usage: ./worker [<scheduler_ip> <scheduler_port>] "
                "-cores <num> -ram <MB> [-gpu <num>] [-discovery-port <port>]\n");
        return 1;
    }

    if (!ctx.is_root) {
        log_line("WORKER", "Warning: not running as root; jobs will run without privilege-dropping.");
    }

    clamp_hardware_limits(&ctx);

    log_line("WORKER", "Initialized (Cores: %d, RAM: %dMB, GPU: %d, Discovery UDP: %d)",
             ctx.cores, ctx.ram_mb, ctx.gpu, ctx.discovery_port);

    /* Part 2 (UDP Discovery & Registration) will hook in here next */
    return 0;
}