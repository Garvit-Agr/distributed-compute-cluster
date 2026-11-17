#ifndef WORKER_OPS_H
#define WORKER_OPS_H
#include<sys/types.h>
#include <stdint.h>
#include <stddef.h>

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
enum kill_reason { KILL_NONE, KILL_TIMEOUT, KILL_CANCELLED, KILL_MEMORY };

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

#endif
