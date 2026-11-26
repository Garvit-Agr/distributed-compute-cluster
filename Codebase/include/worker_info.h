#ifndef WORKER_INFO_H
#define WORKER_INFO_H

#include <stddef.h>
#include <stdint.h>
#include <time.h>
#include "common.h"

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
    int missed_heartbeats; // in a row,MAX_MISSED_HEARTBEATS means DEAD

    // binaries already cached on this worker
    char cached_shas[MAX_CACHED_BINARIES][SHA_HEX_LEN];
    int cached_count;
};

// sets up the empty worker table
void worker_table_init(void);

// returns the new worker ID starting at 1001, -1 on error
int worker_register(int socket_fd,int cores,int ram_mb,int gpus);

// marks a worker as gone,returns 1 if its jobs must be rescued
int worker_mark_disconnected(int worker_id);

// copies a qualifying ALIVE worker into out, 0 if found, -1 if none
int worker_find_match(int cores,int ram_mb,int gpus,struct worker_node *out);

// 0 on success, -1 if not enough free or worker not found
int worker_allocate_resources(int worker_id,int cores,int ram_mb,int gpus);

// gives a job's resources back to the worker
void worker_release_resources(int worker_id,int cores,int ram_mb,int gpus);

// writes the nodes table text into buf, returns the bytes written
int worker_format_nodes_table(char *buf,size_t len);

// saves a heartbeat,SUSPECTED goes back to ALIVE, -1 if unknown worker
int worker_heartbeat(int worker_id,double cpu_load_pct,int running_jobs);

// stops giving this worker new jobs
void worker_set_draining(int worker_id);

// the only way to send to a worker,one lock per worker so bytes never mix, -1 if unknown or DEAD
int worker_send(int worker_id,uint32_t type,const void *payload,uint32_t len);

// thread that checks for missed heartbeats every second
void start_heartbeat_monitor(void);

// sends an [Event] line to the owner of every job running on this worker (job_rescue.c)
void warn_worker_jobs(int worker_id,const char *text);

// puts the jobs of a dead worker back in the queue (job_rescue.c)
void rescue_dead_worker_jobs(int worker_id);

// least busy ALIVE worker that fits, returns how many fit, runner_up is set if more than 1
int worker_choose_best(int cores,int ram_mb,int gpus,struct worker_node *best,struct worker_node *runner_up);

// same order as M3,skips exclude_worker_id (>0) unless it's the only one that fits
int worker_choose_best_ex(int cores,int ram_mb,int gpus,const char *sha256_hex,int exclude_worker_id,struct worker_node *best,struct worker_node *runner_up);

// cache_tracker.c: which binaries each worker has cached, its own table so cached_shas above stays unused
void cache_tracker_init(void);
void cache_tracker_set_worker(int worker_id,char shas[][SHA_HEX_LEN],int n); // on register, replaces the list
void cache_tracker_clear_worker(int worker_id); // worker DEAD or left
int cache_tracker_has_sha(int worker_id,const char *sha256_hex); // 1 yes, 0 no
void cache_tracker_add_sha(int worker_id,const char *sha256_hex); // after a full binary was sent
void cache_tracker_remove_sha(int worker_id,const char *sha256_hex); // evicted or reported missing

#endif
