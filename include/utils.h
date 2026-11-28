#pragma once

#include <stdio.h>
#include <stdlib.h>

void error(char* e) {
    fprintf(stderr, "%s\n", e);
    exit(1);
}