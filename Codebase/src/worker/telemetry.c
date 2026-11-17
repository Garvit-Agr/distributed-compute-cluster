#include "worker_ops.h"

// stub: hardcoded 0 load
double get_worker_cpu_load_pct(int total_cores)
{
    (void)total_cores;
    return 0.0;
}

// stub: -1 means telemetry unavailable / process gone
int get_process_telemetry(pid_t pid, uint64_t *rss_mb, uint64_t *page_faults, uint64_t *cpu_ms)
{
    (void)pid;
    (void)rss_mb;
    (void)page_faults;
    (void)cpu_ms;
    return -1;
}
