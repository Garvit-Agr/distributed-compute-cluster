#include<unistd.h>
#include<fcntl.h>
#include<signal.h>
#include<dirent.h>
#include<sys/types.h>
#include<sys/wait.h>
#include<pthread.h>
#ifdef __APPLE__
#include<libproc.h>
#endif
#include"common.h"
#include"protocol.h"
#include"worker_ops.h"

// from sandbox.c, 0 ok, -1 means don't run the job
int apply_sandbox(int job_id,int req_ram_mb,int req_time_sec);

// from main.c, "WORKER <id>" once registered
extern char worker_tag[];

// from main.c, the running pid list used to kill jobs on disconnect
void track_pid(pid_t pid);
void untrack_pid(pid_t pid);

// one running job, its latest numbers and why we killed it (if we did)
struct active_job{
    int active;
    int job_id;
    pid_t pid;
    uint64_t cur_ram_mb,peak_ram_mb,page_faults,cpu_time_ms;
    int kill_reason;
};

// jobs running right now, shared by job threads, heartbeats and cancel
static struct active_job active_jobs[MAX_JOBS_PER_HEARTBEAT];
static pthread_mutex_t active_jobs_lock=PTHREAD_MUTEX_INITIALIZER;

// right after fork: take a free slot for this job
static void active_job_add(int job_id,pid_t pid){
    pthread_mutex_lock(&active_jobs_lock);
    for(int i=0;i<MAX_JOBS_PER_HEARTBEAT;i++){
        if(active_jobs[i].active==0){
            memset(&active_jobs[i],0,sizeof(active_jobs[i]));
            active_jobs[i].active=1;
            active_jobs[i].job_id=job_id;
            active_jobs[i].pid=pid;
            active_jobs[i].kill_reason=KILL_NONE;
            break;
        }
    }
    pthread_mutex_unlock(&active_jobs_lock);
}

// right after waitpid: copy out the final entry (if out isn't NULL) and free the slot
static void active_job_remove(int job_id,struct active_job *out){
    pthread_mutex_lock(&active_jobs_lock);
    for(int i=0;i<MAX_JOBS_PER_HEARTBEAT;i++){
        if(active_jobs[i].active==1 && active_jobs[i].job_id==job_id){
            if(out!=NULL){
                *out=active_jobs[i];
            }
            active_jobs[i].active=0;
            break;
        }
    }
    pthread_mutex_unlock(&active_jobs_lock);
}

// fork the job, child locks itself down then becomes the program
pid_t spawn_sandboxed_job(const struct job_assign_payload *job,const char *bin_path){
    pid_t pid=fork();
    if(pid<0){
        return -1;
    }

    if(pid==0){
        if(apply_sandbox(job->job_id,job->ram_mb,job->time_sec)<0){
            _exit(1);
        }

        // send everything the job prints into output.log instead of the worker terminal
        char log_path[256];
        snprintf(log_path,sizeof(log_path),"/tmp/osn_job_%d/output.log",job->job_id);
        int fd=open(log_path,O_WRONLY|O_CREAT|O_TRUNC,0644);
        if(fd<0){
            _exit(1);
        }

        dup2(fd,STDOUT_FILENO);
        dup2(fd,STDERR_FILENO);
        close(fd);

        char *argv[]={(char *)bin_path,NULL};
        execvp(bin_path,argv);

        // only reached if exec failed
        _exit(127);
    }

    return pid;
}

// deletes every file in the job folder, then the folder itself
static void remove_job_dir(int job_id)
{
    char dir_path[256], file_path[512];
    snprintf(dir_path, sizeof(dir_path), "/tmp/osn_job_%d", job_id);

    DIR *d = opendir(dir_path);
    if (d) {
        struct dirent *e;
        while ((e = readdir(d)) != NULL) {
            if (strcmp(e->d_name, ".") == 0 || strcmp(e->d_name, "..") == 0)
                continue;
            snprintf(file_path, sizeof(file_path), "%s/%s", dir_path, e->d_name);
            unlink(file_path);
        }
        closedir(d);
    }
    rmdir(dir_path);
}

// parent side: start the job, babysit it, report how it ended, clean up
int execute_and_monitor_job(const struct job_assign_payload *job, const char *bin_path, int scheduler_fd)
{
    struct job_complete_payload done;
    memset(&done, 0, sizeof(done));
    done.job_id = job->job_id;
    char log_path[256];
    snprintf(log_path, sizeof(log_path), "/tmp/osn_job_%d/output.log", job->job_id);

    log_line(worker_tag, "Job %d ASSIGNED, forking...", job->job_id);
    pid_t pid = spawn_sandboxed_job(job, bin_path);
    if (pid < 0) {
        done.exit_code = -1;
        send_packet(scheduler_fd, MSG_JOB_COMPLETE, &done, sizeof(done));
        remove_job_dir(job->job_id);
        return -1;
    }

    track_pid(pid);
    active_job_add(job->job_id,pid);

    // 1. let Member C's streamer start reading output.log
    start_log_streamer(job->job_id, scheduler_fd, log_path);

    // 2. poll with WNOHANG so we can watch the clock while the job runs
    int status = 0;
    time_t start_time=time(NULL);
    while (1) {
        pid_t r=waitpid(pid, &status, WNOHANG);
        if (r == pid || r < 0)
            break;

        // 3. past the wall-clock limit, kill it, next waitpid picks it up
        if (!done.timed_out && time(NULL) - start_time > job->time_sec) {
            kill(pid, SIGKILL);
            done.timed_out = 1;
        }

#ifdef __APPLE__
        // macOS ignores RLIMIT_AS, so watch resident memory ourselves
        struct proc_taskinfo ti;
        if (proc_pidinfo(pid, PROC_PIDTASKINFO, 0, &ti, sizeof(ti)) == (int)sizeof(ti) &&
            ti.pti_resident_size > (uint64_t)job->ram_mb * 1024 * 1024)
            kill(pid, SIGKILL);
#endif

        usleep(100000);
    }

    untrack_pid(pid);
    active_job_remove(job->job_id,NULL);

    // 4. how did it die
    if (WIFEXITED(status)) {
        done.exit_code = WEXITSTATUS(status);
    } else if (WIFSIGNALED(status)) {
        done.term_signal = WTERMSIG(status);
        // hitting RLIMIT_CPU (SIGXCPU, or SIGKILL at the hard limit) is reported as a timeout too
        if (done.term_signal == SIGXCPU ||
            (done.term_signal == SIGKILL && time(NULL) - start_time >= job->time_sec))
            done.timed_out = 1;
    }

    if (done.timed_out)
        log_line(worker_tag, "Job %d FAILED. Wall-clock timeout exceeded (%ds limit).", job->job_id, job->time_sec);
    else if (done.term_signal)
        log_line(worker_tag, "Job %d FAILED. Terminated by signal %d.", job->job_id, done.term_signal);
    else
        log_line(worker_tag, "Job %d finished with exit code %d.", job->job_id, done.exit_code);

    // 5. last output out, then tell the scheduler
    stop_and_flush_log_streamer(job->job_id, scheduler_fd, log_path);
    send_packet(scheduler_fd, MSG_JOB_COMPLETE, &done, sizeof(done));

    // 6. clean up the sandbox folder
    remove_job_dir(job->job_id);
    return 0;
}

// snapshot of every running job's latest numbers for the heartbeat, returns how many
int collect_job_telemetry(struct job_telemetry *out,int max){
    if(out==NULL || max<=0){
        return 0;
    }
    int count=0;
    pthread_mutex_lock(&active_jobs_lock);
    for(int i=0;i<MAX_JOBS_PER_HEARTBEAT && count<max;i++){
        if(active_jobs[i].active==1){
            memset(&out[count],0,sizeof(out[count]));
            out[count].job_id=active_jobs[i].job_id;
            out[count].cur_ram_mb=active_jobs[i].cur_ram_mb;
            out[count].peak_ram_mb=active_jobs[i].peak_ram_mb;
            out[count].page_faults=active_jobs[i].page_faults;
            out[count].cpu_time_ms=active_jobs[i].cpu_time_ms;
            count++;
        }
    }
    pthread_mutex_unlock(&active_jobs_lock);
    return count;
}

// kill one running job for MSG_CANCEL, -1 if it isn't running here
int cancel_running_job(int job_id){
    pthread_mutex_lock(&active_jobs_lock);
    for(int i=0;i<MAX_JOBS_PER_HEARTBEAT;i++){
        if(active_jobs[i].active==1 && active_jobs[i].job_id==job_id){
            // mark first, so the job thread sees the reason even if the child dies instantly
            active_jobs[i].kill_reason=KILL_CANCELLED;
            pid_t target_pid=active_jobs[i].pid;
            kill(target_pid,SIGKILL);
            pthread_mutex_unlock(&active_jobs_lock);
            return 0;
        }
    }
    pthread_mutex_unlock(&active_jobs_lock);
    return -1;
}
