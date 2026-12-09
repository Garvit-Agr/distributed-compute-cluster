#ifndef PROTOCOL_H
#define PROTOCOL_H

#include "common.h"

// marks the start of every packet
#define MSG_MAGIC 0x50475054 // "PGPT"


// every message type on the wire
typedef enum {
    // discovery (UDP)
    MSG_DISCOVER_REQ,
    MSG_DISCOVER_RESP,

    // worker registration
    MSG_WORKER_REGISTER,
    MSG_WORKER_REG_ACK,

    // client login
    MSG_CLIENT_LOGIN,
    MSG_CLIENT_LOGIN_ACK,

    // job submission and running
    MSG_JOB_SUBMIT,
    MSG_JOB_SUBMIT_ACK,
    MSG_JOB_ASSIGN,
    MSG_LOG_CHUNK,
    MSG_JOB_COMPLETE,

    // scheduler -> client events
    MSG_EVENT_PUSH,

    // client queries
    MSG_NODES_REQ,
    MSG_NODES_RESP,
    MSG_STATUS_REQ,
    MSG_STATUS_RESP,
    MSG_LOGS_REQ,
    MSG_LOGS_RESP,

    // control, migration, cache, cron
    MSG_HEARTBEAT,
    MSG_CANCEL,
    MSG_DRAIN,
    MSG_MIGRATE,
    MSG_CHECKPOINT,
    MSG_CACHE_HIT,
    MSG_CACHE_REPORT,
    MSG_CRON_LIST,
    MSG_CRON_CANCEL,

    // scheduler -> client: answer to cancel
    MSG_CANCEL_RESP,

    // cron replies, preemption, cache eviction
    MSG_CRON_LIST_RESP, // scheduler -> client: answer to MSG_CRON_LIST
    MSG_CRON_CANCEL_RESP, // scheduler -> client: answer to MSG_CRON_CANCEL
    MSG_PREEMPT_KILL, // scheduler -> worker: cancel_payload,kill it to make room
    MSG_CACHE_EVICT_NOTIFY, // worker -> scheduler: cache_evict_payload

    // migration
    MSG_MIGRATE_RESP, // scheduler -> client: answer to MSG_MIGRATE
    MSG_CHECKPOINT_RESTORE // scheduler -> worker: checkpoint_payload,sent before MSG_JOB_ASSIGN
} msg_type_t;

// fixed header sent before every payload
struct msg_header {
    uint32_t magic;
    uint32_t type;
    uint32_t payload_len;
};

// worker -> scheduler: capacity on register
struct worker_register_payload {
    int32_t cores;
    int32_t ram_mb;
    int32_t gpus;
    int32_t n_cached; // binaries already in this worker's cache/
    char cached_shas[MAX_CACHED_BINARIES][SHA_HEX_LEN];
};

// scheduler -> worker: assigned id
struct worker_reg_ack_payload {
    int32_t worker_id;
};

// client -> scheduler: username
struct login_payload {
    char username[32];
};

// client -> scheduler: submit flags
struct job_submit_payload {
    char binary_path[256];
    int32_t cores;
    int32_t ram_mb;
    int32_t gpus;
    int32_t time_sec;
    int32_t prio;
    int32_t preemptible; // 1 with -preemptible
    int32_t group_id; // 0 if no -group
    int32_t every_sec; // 0 normal job,>0 cron interval
    int32_t n_deps;
    int32_t deps[MAX_SUBMIT_DEPS]; // job ids from -depends-on
    int32_t n_dep_groups;
    int32_t dep_groups[MAX_SUBMIT_GROUPS]; // group ids from -depends-on g<id>
};

// scheduler -> worker: job to run, binary bytes follow
struct job_assign_payload {
    int32_t job_id;
    char binary_name[256];
    int32_t is_path_cmd;
    int32_t ram_mb;
    int32_t time_sec;
    uint32_t binary_size; // 0 when is_cached is 1
    int32_t preemptible;
    int32_t is_cached; // 1 means no bytes follow,use the worker's cached copy
    char sha256_hex[SHA_HEX_LEN]; // "" for PATH commands
};

// worker -> scheduler: output bytes follow
struct log_chunk_payload {
    int32_t job_id;
    uint32_t len;
};

// worker -> scheduler: how the job ended
struct job_complete_payload {
    int32_t job_id;
    int32_t exit_code;
    int32_t term_signal;
    int32_t timed_out;
    int32_t was_cancelled; // 1 if the worker killed it because of MSG_CANCEL
    int32_t was_preempted; // 1 if the worker killed it to make room for a priority 1 job
    uint64_t peak_ram_mb; // final numbers,so even very short jobs have them
    uint64_t page_faults;
    uint64_t cpu_time_ms;
    char reason[128]; // plain English diagnosis,empty on success
    int32_t was_migrated; // 1 if the worker stopped it for MSG_MIGRATE
};

// client -> scheduler and scheduler -> worker: job to cancel
struct cancel_payload {
    int32_t job_id;
};

// scheduler -> client: answer to cancel
struct cancel_resp_payload {
    int32_t ok; // 1 accepted,0 error
    char message[128]; // like "Job 9 does not exist"
};

// scheduler -> client: status is 0 or QUEUE_FULL
struct submit_ack_payload {
    int32_t status; // 0,QUEUE_FULL or DEP_NOT_FOUND
    int32_t job_id;
    int32_t cron_id; // >0 for -every,else 0
    int32_t waiting_on; // 0 if queued,else the first unfinished dependency
};

// client -> scheduler: job to look up
struct status_req_payload {
    int32_t job_id;
};

// scheduler -> client: job state and worker
struct status_resp_payload {
    int32_t found;
    int32_t job_id;
    int32_t state;
    int32_t assigned_worker_id;
    int32_t exit_code;
    char owner[32];
    int32_t retry_count;
    int32_t ram_limit_mb; // for "45MB / 1024MB Limit"
    uint64_t cur_ram_mb;
    uint64_t peak_ram_mb;
    uint64_t page_faults;
    uint64_t cpu_time_ms;
    char fail_reason[128];
    int32_t ckpt_num; // 0 if no checkpoint yet
    uint32_t ckpt_size; // bytes in the latest checkpoint
    int32_t ckpt_age_sec; // seconds since it came in,-1 if none
};

// client -> scheduler: follow is 1 for logs -f
struct logs_req_payload {
    int32_t job_id;
    int32_t follow;
};

// scheduler -> client: raw log bytes follow
struct logs_resp_payload {
    int32_t is_eof;
};

// scheduler -> worker/client: TCP port to connect to
struct discover_resp_payload {
    int32_t tcp_port;
};

// most running jobs one heartbeat can report
#define MAX_JOBS_PER_HEARTBEAT 64

// one running job's live numbers,inside every heartbeat
struct job_telemetry {
    int32_t job_id;
    int32_t reserved; // keeps the uint64 fields 8-byte aligned
    uint64_t cur_ram_mb;
    uint64_t peak_ram_mb;
    uint64_t page_faults;
    uint64_t cpu_time_ms;
};

// worker -> scheduler: every HEARTBEAT_INTERVAL_SEC
struct heartbeat_payload {
    int32_t worker_id;
    int32_t running_jobs;
    double cpu_load_pct; // 0 to 100
    int32_t n_jobs; // filled entries in jobs[]
    int32_t reserved;
    struct job_telemetry jobs[MAX_JOBS_PER_HEARTBEAT];
};

// worker -> scheduler: a binary it evicted from its cache
struct cache_evict_payload {
    char sha256_hex[SHA_HEX_LEN];
};

// worker -> scheduler (MSG_CACHE_REPORT): told it had this binary,but the file is gone
struct cache_missing_payload {
    int32_t job_id;
    char sha256_hex[SHA_HEX_LEN];
};

// one cron template,for the crons command
struct cron_entry_info {
    int32_t cron_id;
    int32_t every_sec;
    int32_t run_count;
    char owner[32];
    char command[128];
};

// scheduler -> client: answer to MSG_CRON_LIST
struct cron_list_resp_payload {
    int32_t count;
    struct cron_entry_info entries[MAX_CRON_TEMPLATES];
};

// client -> scheduler: MSG_CRON_CANCEL
struct cron_cancel_req_payload {
    int32_t cron_id;
};

// scheduler -> client: answer to cancel-cron
struct cron_cancel_resp_payload {
    int32_t ok; // 1 cancelled,0 error
    char message[128];
};

// client -> scheduler and scheduler -> worker (MSG_MIGRATE): job to move
struct migrate_req_payload {
    int32_t job_id;
};

// scheduler -> client: answer to migrate
struct migrate_resp_payload {
    int32_t ok; // 1 accepted,0 error
    int32_t worker_id; // worker the job is leaving
    int32_t ckpt_num; // latest checkpoint,0 if none yet
    char message[128]; // error text when ok is 0
};

// MSG_CHECKPOINT and MSG_CHECKPOINT_RESTORE,data_len state file bytes follow
struct checkpoint_payload {
    int32_t job_id;
    int32_t ckpt_num; // 0 from the worker,the stored number on restore
    uint32_t data_len;
};

// send/recv exactly len bytes,0 on success,-1 on error
int send_all(int fd, const void *buf, size_t len);
int recv_all(int fd, void *buf, size_t len);

// header + payload,caller frees *payload
int send_packet(int fd, uint32_t type, const void *payload, uint32_t len);
int recv_packet(int fd, struct msg_header *hdr, void **payload);

// broadcast for scheduler,fills ip and port,-1 if no reply
int udp_discover_scheduler(int discovery_port, char *ip_out, int *port_out);

// scheduler side: answer discovery pings in background
int start_udp_responder_thread(int discovery_port, int tcp_port);

// reads a file into a malloc'd buffer, 0 on success, -1 on error
int read_binary_file(const char *path, char **buf_out, uint32_t *size_out);

// 1 if name is a bare command found in PATH, like ls
int is_path_command(const char *name);

#endif
