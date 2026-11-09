#ifndef JOB_H
#define JOB_H

#include <stdint.h>
#include <time.h>

#define MAX_DEPS 64 // -depends-on 1,2,g3 after groups are expanded

typedef enum {
    ALGO_FIFO,
    ALGO_PRIORITY
} sched_algo_t;

// every state from all 4 milestones, M1 only uses queued to failed
typedef enum job_state_t {
    JOB_WAITING, // deps not done yet (M3)
    JOB_QUEUED,
    JOB_RUNNING,
    JOB_COMPLETED,
    JOB_FAILED,
    JOB_CANCELLED,
    JOB_LOST, // its worker died, only passes through on the way back to queued
    JOB_FAILED_PERMANENT // out of retries
} job_state_t;

// scheduler's copy of one submitted job, named tag so struct job_t works too
typedef struct job_t {
    uint32_t job_id;
    char owner[32]; // username, 31 chars max
    char binary_path[256];
    int is_path_cmd; // 1 for things like ls, nothing gets transferred

    // what the job asked for
    uint32_t req_cores;
    uint64_t req_ram_mb;
    uint32_t req_gpus;
    uint32_t time_limit_sec;

    uint8_t base_prio; // 1 to 3 from -prio
    uint8_t effective_prio; // after aging, never below 1
    enum job_state_t state;
    uint32_t assigned_worker_id; // 0 while not on a worker
    uint32_t retry_count; // attempts used, preemption and migrate don't count
    time_t submit_time;
    time_t queue_enter_time; // aging counts from here

    // live numbers from heartbeats (M2), peak stays after it ends
    uint64_t cur_ram_mb;
    uint64_t peak_ram_mb;
    uint64_t page_faults;
    uint64_t cpu_time_ms;
    char fail_reason[128]; // crash diagnosis text sent with the failed event

    // M3
    uint32_t deps[MAX_DEPS]; // job ids this one waits on
    int ndeps;
    uint32_t group_id; // 0 if no -group
    int preemptible;
    uint32_t held_for; // p1 job that took our resources, we wait till it starts, 0 if none

    // M4, the checkpoint bytes live with the scheduler, only their info sits here
    uint32_t migrated_from; // worker to skip on the next pick, 0 if none
    uint32_t ckpt_num; // id of the latest checkpoint, 0 if none yet
    uint32_t ckpt_len; // its size in bytes
    time_t ckpt_time; // when it came in, for its age in status
} job_t;

void queue_init(void);
int queue_push(unsigned int job_id); // 0 if added, QUEUE_FULL (-2) when full
int queue_remove(unsigned int job_id); // 0 if removed, -1 if not queued
int queue_snapshot(unsigned int *out,int max); // copies queued job ids oldest first, returns the count
void queue_requeue(unsigned int job_id); // puts a job back, never drops it even when full
void run_scheduling_pass(void);

#endif
