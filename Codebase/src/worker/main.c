#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include "common.h"
#include "worker_ops.h"

int main(int argc, char *argv[])
{
    int req_cores = 1;
    int req_ram = 1024;
    int req_gpu = 0;

    // read -cores / -ram / -gpu, each flag takes the next arg as its value
    for (int i = 1; i < argc; i++) {
        if (strcmp(argv[i], "-cores") == 0 && i + 1 < argc) {
            req_cores = atoi(argv[i + 1]);
            i++;
        } else if (strcmp(argv[i], "-ram") == 0 && i + 1 < argc) {
            req_ram = atoi(argv[i + 1]);
            i++;
        } else if (strcmp(argv[i], "-gpu") == 0 && i + 1 < argc) {
            req_gpu = atoi(argv[i + 1]);
            i++;
        }
    }

    detect_and_clamp_resources(&req_cores, &req_ram);

    log_line("WORKER", "Booting with %d cores, %dMB RAM, %d GPU", req_cores, req_ram, req_gpu);

    return 0;
}
