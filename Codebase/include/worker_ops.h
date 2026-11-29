#ifndef WORKER_OPS_H
#define WORKER_OPS_H
#include<sys/types.h>
#include <stdint.h>
#include <stddef.h>
#include "common.h"

// defined in protocol.h
struct job_assign_payload;

// clamp -cores / -ram to the real hardware
int detect_and_clamp_resources(int *cores, int *ram_mb);

// fork + sandbox + exec a job, returns child pid
pid_t spawn_sandboxed_job(const struct job_assign_payload *job, const char *bin_path);

// runs a job start to finish and reports the result to the scheduler
int execute_and_monitor_job(const struct job_assign_payload *job,const char *bin_path,int scheduler_fd);

// log streamer hooks 
int start_log_streamer(int job_id, int scheduler_fd, const char *log_file_path);
void stop_and_flush_log_streamer(int job_id, int scheduler_fd, const char *log_file_path);

// why the worker itself killed a job, so diagnosis can say the real reason
enum kill_reason { KILL_NONE, KILL_TIMEOUT, KILL_CANCELLED, KILL_MEMORY, KILL_PREEMPTED, KILL_MIGRATED };

// telemetry.c: worker cpu load 0-100, and a running job's ram (MB), page faults, cpu time (ms); 0 ok, -1 gone
double get_worker_cpu_load_pct(int total_cores);
int get_process_telemetry(pid_t pid, uint64_t *rss_mb, uint64_t *page_faults, uint64_t *cpu_ms);

// crash_diag.c: wait status + kill reason -> plain-English diagnosis
void format_crash_diagnosis(int wait_status, int kill_reason, int time_limit_sec, int ram_limit_mb,
                            char *out, size_t len);

// defined in protocol.h
struct job_telemetry;

// shared by main.c and process_exec.c: latest numbers of running jobs (returns count), and SIGKILL one job (-1 if not here)
int collect_job_telemetry(struct job_telemetry *out, int max);
int cancel_running_job(int job_id);

// process_exec.c: SIGKILL for MSG_PREEMPT_KILL with KILL_PREEMPTED, -1 if not running here
int preempt_running_job(int job_id);

// process_exec.c: SIGTERM now, SIGKILL after MIGRATE_GRACE_SEC, KILL_MIGRATED; -1 if not running here
int migrate_running_job(int job_id);

// checkpoint.c: restored checkpoint and the 500 ms state file poller
int checkpoint_stage_for_job(int job_id,const void *data,uint32_t len); // writes /tmp/osn_job_<id>/checkpoint/state, 0 ok
void checkpoint_discard_staged(int job_id); // job never started: delete the staged folder
int checkpoint_has_staged(int job_id); // 1 if a restored checkpoint waits for this job
void checkpoint_clear_staged_flag(int job_id); // job started, the staged mark is used up
int start_checkpoint_poller(int job_id,int sched_fd,const char *ckpt_dir);
void stop_and_flush_checkpoint_poller(int job_id,int sched_fd,const char *ckpt_dir); // final check and send before MSG_JOB_COMPLETE

// cache.c: LRU cache of binaries in OSN_CACHE_DIR (or cache/), limit OSN_CACHE_SIZE_MB
void worker_cache_init(void); // scans cache/ and hashes every file
int worker_cache_list(char shas[][SHA_HEX_LEN],int max); // for the register payload
int worker_cache_lookup(const char *sha256_hex,char *out_path,size_t len); // 0 hit, -1 miss
int worker_cache_store(const char *sha256_hex,const char *name,const char *src_path,int sched_fd); // evicts LRU, sends MSG_CACHE_EVICT_NOTIFY
void worker_cache_pin(const char *sha256_hex); // a job is using it, never evict
void worker_cache_unpin(const char *sha256_hex);

// sha256.c (src/common, scheduler uses it too): 64 hex chars + '\0', 0 ok, -1 error
int compute_file_sha256(const char *path,char *out_hex);
int compute_buffer_sha256(const void *buf,size_t len,char *out_hex);

#endif
