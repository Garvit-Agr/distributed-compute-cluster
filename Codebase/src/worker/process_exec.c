#include <unistd.h>
#include <fcntl.h>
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

        // send everything the job prints into output.log instead of the worker terminal
        char log_path[256];
        snprintf(log_path, sizeof(log_path), "/tmp/osn_job_%d/output.log", job->job_id);
        int fd = open(log_path, O_WRONLY | O_CREAT | O_TRUNC, 0644);
        if (fd < 0)
            _exit(1);

        dup2(fd, STDOUT_FILENO);
        dup2(fd, STDERR_FILENO);
        close(fd);

        char *argv[] = { (char *)bin_path, NULL };
        execvp(bin_path, argv);

        // only reached if exec failed
        _exit(127);
    }

    return pid;
}
