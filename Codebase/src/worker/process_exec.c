#include <unistd.h>
#include <sys/types.h>
#include "common.h"
#include "protocol.h"
#include "worker_ops.h"

// from sandbox.c, 0 ok, -1 means don't run the job
int apply_sandbox(int job_id, int req_ram_mb, int req_time_sec);

// fork the job, child locks itself down then becomes the program
pid_t spawn_sandboxed_job(const struct job_assign_payload *job, const char *bin_path)
{
    pid_t pid = fork();
    if (pid < 0)
        return -1;

    if (pid == 0) {
        if (apply_sandbox(job->job_id, job->ram_mb, job->time_sec) < 0)
            _exit(1);

        char *argv[] = { (char *)bin_path, NULL };
        execvp(bin_path, argv);

        // only reached if exec failed
        _exit(127);
    }

    return pid;
}
