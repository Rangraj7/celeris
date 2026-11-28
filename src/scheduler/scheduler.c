#include <string.h>
#include "utils.h"

int disc_port = 9999;
int port;
int algo; // 0 = fifo, 1 = priority

int main(int argc, char** argv) {
    if (argc != 3 && argc != 5) {
        error("scheduler: invalid arguments");
    }
    sscanf(argv[1], "%d", &port);
    if (!strcmp(argv[2], "FIFO")) algo = 0;
    else if (!strcmp(argv[2], "PRIORITY")) algo = 1;
    else error("scheduler: invalid scheduling algorithm");
    if (argc == 5) {
        if (!strcmp(argv[3], "-discovery-port")) {
            sscanf(argv[4], "%d", &disc_port);
        } else {
            error("scheduler: invalid arguments");
        }
    }
    printf("[SCHEDULER] Started on port %d. Algorithm: %s\n", port, algo == 0 ? "FIFO" : "PRIORITY");
    //TODO: setup udp
    printf("[SCHEDULER] Discovery responder listening on UDP port %d.\n", disc_port);
    printf("[SCHEDULER] Listening for incoming connections...");
    return 0;
}