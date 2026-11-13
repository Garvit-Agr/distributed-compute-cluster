#include "worker_ops.h"

// stub, the real 500 ms streamer comes later
int start_log_streamer(int job_id, int scheduler_fd, const char *log_file_path) {
    (void)job_id;
    (void)scheduler_fd;
    (void)log_file_path;
    return 0;
}

// stub, does nothing yet
void stop_and_flush_log_streamer(int job_id, int scheduler_fd, const char *log_file_path) {
    (void)job_id;
    (void)scheduler_fd;
    (void)log_file_path;
}
