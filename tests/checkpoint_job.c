// A job can finish successfully only if another process restores its checkpoint.
#define _POSIX_C_SOURCE 200809L
#include <errno.h>
#include <stdio.h>
#include <stdlib.h>
#include <unistd.h>

int main(void) {
    const char *dir = getenv("OSN_CHECKPOINT_DIR");
    if (!dir || chdir(dir) != 0) return 2;

    FILE *file = fopen("state", "r");
    if (file) {
        int progress = 0;
        int read_ok = fscanf(file, "%d", &progress);
        fclose(file);
        if (read_ok != 1 || progress != 37) return 3;
        printf("resumed at %d\n", progress);
        return 0;
    }
    if (errno != ENOENT) return 4;

    file = fopen("next", "w");
    if (!file) return 5;
    if (fprintf(file, "37\n") < 0 || fclose(file) != 0) return 6;
    if (rename("next", "state") != 0) return 7;

    // Wait for the worker to stop this process. Bound the wait if the test fails.
    puts("saved 37");
    fflush(stdout);
    sleep(20);
    return 8;
}
