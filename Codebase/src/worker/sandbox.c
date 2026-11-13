#include <unistd.h>
#include "common.h"
#include "worker_ops.h"

// clamp the requested cores / ram to what this machine really has
int detect_and_clamp_resources(int *cores, int *ram_mb)
{
    long real_cores = sysconf(_SC_NPROCESSORS_ONLN);

    // total ram = pages * page size, then bytes -> MB
    long pages = sysconf(_SC_PHYS_PAGES);
    long page_size = sysconf(_SC_PAGESIZE);
    long real_ram_mb = (pages * page_size) / (1024 * 1024);

    if (*cores > real_cores) {
        log_line("WORKER", "Warning: requested %d cores but only %ld available, clamping to %ld",
                 *cores, real_cores, real_cores);
        *cores = (int)real_cores;
    }

    if (*ram_mb > real_ram_mb) {
        log_line("WORKER", "Warning: requested %dMB RAM but only %ldMB available, clamping to %ldMB",
                 *ram_mb, real_ram_mb, real_ram_mb);
        *ram_mb = (int)real_ram_mb;
    }

    return 0;
}
