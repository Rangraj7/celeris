#define _POSIX_C_SOURCE 200809L
#include <signal.h>

int main() {
    signal(SIGPIPE, SIG_IGN);
    return 0;
}