#include <unistd.h>
#include <stdlib.h>
#include <errno.h>
#include <pwd.h>
#include <grp.h>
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

// nobody's ids, looked up once in the parent: the forked child must not take locks (getpwnam, log_line)
static int have_nobody=0;
static uid_t nobody_uid;
static gid_t nobody_gid;

// called once from main() before any job forks
void sandbox_init(void){
    if(geteuid()!=0){
        log_line("WORKER","WARNING: Not running as root. Jobs will run without privilege-dropping.");
        return;
    }
    struct passwd *pwd=getpwnam("nobody");
    if(pwd==NULL){
        log_line("WORKER","Error: no 'nobody' user, jobs can't be sandboxed and will not start");
        return;
    }
    nobody_uid=pwd->pw_uid;
    nobody_gid=pwd->pw_gid;
    have_nobody=1;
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

    // checkpoint folder, a restored state file may already be inside
    char ckpt_dir[64],state_path[64];
    snprintf(ckpt_dir,sizeof(ckpt_dir),"/tmp/osn_job_%d/checkpoint",job_id);
    snprintf(state_path,sizeof(state_path),"/tmp/osn_job_%d/checkpoint/state",job_id);
    if(mkdir(ckpt_dir,0755)!=0 && errno!=EEXIST){
        return -1;
    }
    // the job finds its checkpoint folder through this
    if(setenv("OSN_CHECKPOINT_DIR",ckpt_dir,1)!=0){
        return -1;
    }

    // 2. drop privileges only if launched with sudo, ids come from sandbox_init
    if (geteuid() == 0) {
        if(!have_nobody){
            return -1;
        }
        // give folder to nobody, then group before user
        if(chown(dir_path,nobody_uid,nobody_gid)<0){
            return -1;
        }
        // nobody must read the restored state and write new ones
        if(chown(ckpt_dir,nobody_uid,nobody_gid)<0){
            return -1;
        }
        if(chown(state_path,nobody_uid,nobody_gid)<0 && errno!=ENOENT){
            return -1;
        }
        // drop root's extra groups too, setgid alone keeps them
        if(setgroups(0,NULL)<0){
            return -1;
        }
        if(setgid(nobody_gid)<0){
            return -1;
        }
        if(setuid(nobody_uid)<0){
            return -1;
        }
    }

    struct rlimit rl;

    // 3. cpu time limit, hard limit 1 s higher so linux sends SIGXCPU first, not SIGKILL
    rl.rlim_cur = req_time_sec;
    rl.rlim_max = req_time_sec+1;
    if (setrlimit(RLIMIT_CPU, &rl) < 0)
        return -1;

    // 4. memory limit, MB -> bytes, twice -ram so the RSS check in process_exec.c kills at -ram instead of malloc just failing
    // macOS can't run programs under RLIMIT_AS, there the RSS check alone enforces ram
#ifndef __APPLE__
    long ram_bytes=(long)req_ram_mb*1024*1024*2;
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
