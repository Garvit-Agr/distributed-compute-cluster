#ifndef WORKER_OPS_H
#define WORKER_OPS_H
#include<sys/types.h>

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

#endif
