#ifndef WORKER_INFO_H
#define WORKER_INFO_H

#include <stdint.h>
#include <time.h>

// hex SHA-256 + '\0'
#define SHA_HEX_LEN 65
#define MAX_CACHED_BINARIES 64

// worker lifecycle states
typedef enum {
    WORKER_ALIVE,
    WORKER_SUSPECTED,
    WORKER_DEAD,
    WORKER_DRAINING
} worker_state_t;

// scheduler's record of one worker
struct worker_node {
    // identity and connection
    int worker_id;
    worker_state_t state;
    int socket_fd;

    // total vs free capacity
    int total_cores;
    int free_cores;
    int total_ram_mb;
    int free_ram_mb;
    int total_gpus;
    int free_gpus;

    // heartbeat telemetry
    int running_jobs_count;
    double cpu_load_pct;
    time_t last_heartbeat;

    // binaries already cached on this worker
    char cached_shas[MAX_CACHED_BINARIES][SHA_HEX_LEN];
    int cached_count;
};

#endif
