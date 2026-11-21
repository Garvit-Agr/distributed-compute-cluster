#include <unistd.h>
#include <pwd.h>
#include <sys/stat.h>
#include <sys/resource.h>
#include "common.h"
#include "worker_ops.h"

// clamp the requested cores / ram to what this machine really has
int detect_and_clamp_resources(int *cores, int *ram_mb)
{
    long real_cores = sysconf(_SC_NPROCESSORS_ONLN);

    // total ram = pages * page size, then bytes -> MB
    long pages = sysconf(_SC_PHYS_PAGES);
    long page_size = sysconf(_SC_PAGESIZE);
    long real_ram_mb = (pages * page_size) / (1024 * 1024);

    if (*cores > real_cores) {
        log_line("WORKER", "Warning: requested %d cores but only %ld available, clamping to %ld",
                 *cores, real_cores, real_cores);
        *cores = (int)real_cores;
    }

    if (*ram_mb > real_ram_mb) {
        log_line("WORKER", "Warning: requested %dMB RAM but only %ldMB available, clamping to %ldMB",
                 *ram_mb, real_ram_mb, real_ram_mb);
        *ram_mb = (int)real_ram_mb;
    }

    return 0;
}

// 5 step isolation, runs in the child after fork and right before execvp
// returns 0 if the sandbox is locked, -1 means don't run the job
int apply_sandbox(int job_id, int req_ram_mb, int req_time_sec)
{
    // 1. filesystem isolation
    char dir_path[256];
    snprintf(dir_path, sizeof(dir_path), "/tmp/osn_job_%d", job_id);
    mkdir(dir_path, 0777);
    if (chdir(dir_path) < 0)
        return -1;

    // look up the nobody user
    struct passwd *pwd = getpwnam("nobody");

    // 2. drop privileges only if launched with sudo
    if (geteuid() == 0) {
        if (pwd == NULL)
            return -1;
        // give folder to nobody, then group before user
        if (chown(dir_path, pwd->pw_uid, pwd->pw_gid) < 0)
            return -1;
        if (setgid(pwd->pw_gid) < 0)
            return -1;
        if (setuid(pwd->pw_uid) < 0)
            return -1;
    } else {
        log_line("WORKER", "WARNING: Not running as root. Jobs will run without privilege-dropping.");
    }

    struct rlimit rl;

    // 3. cpu time limit, kernel sends SIGXCPU past this
    rl.rlim_cur = req_time_sec;
    rl.rlim_max = req_time_sec;
    if (setrlimit(RLIMIT_CPU, &rl) < 0)
        return -1;

    // 4. memory limit, MB -> bytes
    // macOS can't run programs under RLIMIT_AS, there the RSS check in process_exec.c enforces ram
#ifndef __APPLE__
    long ram_bytes=(long)req_ram_mb*1024*1024;
    rl.rlim_cur=ram_bytes;
    rl.rlim_max=ram_bytes;
    if(setrlimit(RLIMIT_AS,&rl)<0){
        return -1;
    }
#else
    (void)req_ram_mb;
#endif

    // 5. fork bomb guard
    rl.rlim_cur = 64;
    rl.rlim_max = 64;
    if (setrlimit(RLIMIT_NPROC, &rl) < 0)
        return -1;

    return 0;
}
