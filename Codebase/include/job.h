#ifndef JOB_H
#define JOB_H

#include <stddef.h>
#include <stdint.h>
#include <time.h>
#include "common.h" // SHA_HEX_LEN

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
    int32_t exit_code; // >=0 for a normal exit, -1 until then or if killed
    uint32_t retry_count; // attempts used, preemption and migrate don't count
    time_t submit_time;
    time_t queue_enter_time; // aging counts from here
    char *log_buf; // job output kept by the scheduler, up to LOG_BUFFER_SIZE bytes
    size_t log_len; // bytes used in log_buf
    size_t log_head; // ring buffer start inside log_buf
    int cancel_requested; // cancel sent to the worker, waiting for its MSG_JOB_COMPLETE
    char cancelled_by[32]; // username, for "(requested by mdot)"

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
    int deps_remaining; // parents not done yet, 0 means it can be queued
    uint32_t every_sec; // >0 only on copies made by a cron template
    int is_cron_instance; // 1 if a cron template made this job
    int cron_template_id; // which template, 0 if none
    char sha256_hex[SHA_HEX_LEN]; // hash of the binary, filled on register, "" for PATH commands

    // M4, checkpoints live in checkpoint_store.c, not here
    uint32_t migrated_from; // worker to skip on the next pick, 0 if none
    int migrate_requested; // 1 between MSG_MIGRATE and the worker's MSG_JOB_COMPLETE
} job_t;

int queue_push(unsigned int job_id); // 0 if added, QUEUE_FULL (-2) when full
int queue_remove(unsigned int job_id); // 0 if removed, -1 if not queued
int queue_snapshot(unsigned int *out,int max); // copies queued job ids oldest first, returns the count
void queue_requeue(unsigned int job_id); // puts a job back, never drops it even when full
void run_scheduling_pass(sched_algo_t algo);
int send_job_assign(job_t *job,int worker_id,int restore_checkpoint);
void handle_job_complete(int worker_id,void *payload,uint32_t len);

// global job table, keeps every job so status and logs work after it leaves the queue
job_t *job_table_register(const job_t *job); // copies the job, gives it the next id, returns the copy
job_t *job_table_lookup(unsigned int job_id); // NULL if there is no such job
int job_table_update_state(unsigned int job_id, job_state_t state); // 0 ok, -1 no such job

// client_requests.c, the scheduler side that talks to clients
void handle_client_login(int fd, void *payload, uint32_t len);
void remove_client(int fd); // drops its session when the client disconnects
void find_username(int fd, char *out); // copies the username logged in on fd, "" if none
void push_event(const char *username, const char *text); // sends an [Event] line to every session of that user
void send_to_followers(int job_id, const char *data, int len, int is_eof); // log chunk to every logs -f on this job
void handle_status(int fd, void *payload, uint32_t len);
void handle_logs(int fd, void *payload, uint32_t len);
void handle_cancel(int fd, void *payload, uint32_t len);

// log_buffer.c
int job_append_log_chunk(unsigned int job_id, const char *data, uint32_t len); // 0 ok, -1 no such job
int job_copy_log(unsigned int job_id, char *out); // copies the stored output oldest first, returns bytes copied

// defined in protocol.h
struct job_submit_payload;
struct cron_list_resp_payload;

// dependency_mgr.c
void dependency_mgr_init(void);
int dependency_register_job(job_t *job, const struct job_submit_payload *req); // 0 queued (pushed), 1 waiting, DEP_NOT_FOUND
void dependency_on_job_completed(unsigned int job_id);
void dependency_on_job_failed_or_cancelled(unsigned int job_id); // cancels every job waiting on it, all the way down the chain

// cron_manager.c
void cron_manager_init(void); // starts the 1 s timer thread
int cron_register_template(const struct job_submit_payload *req, const char *owner); // cron id, -1 if the table is full
int cron_cancel_template(int cron_id, const char *requester); // 0 ok, -1 no such cron, -2 not the owner
void cron_get_list(struct cron_list_resp_payload *resp);

// client_requests.c, crons and cancel-cron
void handle_crons(int fd);
void handle_cancel_cron(int fd, void *payload, uint32_t len);

// checkpoint_store.c, latest checkpoint of each job, kept in memory
void checkpoint_store_init(void);
int checkpoint_store_save(unsigned int job_id, const void *data, uint32_t len); // new ckpt_num (>0), -1 error
int checkpoint_store_get(unsigned int job_id, void **out_buf, uint32_t *out_len, int *out_num); // 1 found (caller frees *out_buf), 0 none
void checkpoint_store_meta(unsigned int job_id, int *out_num, uint32_t *out_size, int *out_age_sec); // 0, 0, -1 if none
void checkpoint_store_free(unsigned int job_id); // terminal state: free the bytes, keep the metadata for status

// client_requests.c, migrate
void handle_migrate(int fd, void *payload, uint32_t len);

#endif
