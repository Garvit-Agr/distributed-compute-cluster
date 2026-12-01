#include<unistd.h>
#include<fcntl.h>
#include<signal.h>
#include<sys/types.h>
#include<sys/wait.h>
#include<pthread.h>
#include<errno.h>
#ifdef __linux__
#include<sys/prctl.h>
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

// from main.c, held for write while a job binary is being written
extern pthread_rwlock_t spawn_lock;

// one running job, its latest numbers and why we killed it (if we did)
struct active_job{
    int active;
    int job_id;
    pid_t pid;
    uint64_t cur_ram_mb,peak_ram_mb,page_faults,cpu_time_ms;
    int kill_reason;
    struct timespec migrate_start; // when SIGTERM went out for MSG_MIGRATE
    int migrate_killed; // 1 once the grace ran out and SIGKILL was sent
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
    // read lock: forks run together, but never while a binary is open for writing
    pthread_rwlock_rdlock(&spawn_lock);
    pid_t worker_pid=getpid(); // the child checks this to know if the worker already died
    pid_t pid=fork();
    if(pid!=0){
        pthread_rwlock_unlock(&spawn_lock);
    }
    if(pid<0){
        return -1;
    }

    if(pid==0){
        // own process group, so Ctrl+C on the worker (drain) doesn't kill the job
        setpgid(0,0);

        // the job never reads the worker> prompt's input
        int null_fd=open("/dev/null",O_RDONLY);
        if(null_fd>=0){
            dup2(null_fd,STDIN_FILENO);
            close(null_fd);
        }

        if(apply_sandbox(job->job_id,job->ram_mb,job->time_sec)<0){
            _exit(1);
        }

#ifdef __linux__
        // die with the worker, set after setuid since changing user clears it
        prctl(PR_SET_PDEATHSIG,SIGKILL);
        if(getppid()!=worker_pid){
            _exit(1);
        }
#else
        (void)worker_pid;
#endif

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

    // parent sets the group too, so a kill(-pid) right after fork can't miss it
    setpgid(pid,pid);
    return pid;
}

// deletes the whole job folder, checkpoint/ included (recursive delete lives in checkpoint.c)
static void remove_job_dir(int job_id){
    checkpoint_discard_staged(job_id);
}

// seconds since start on a clock that never jumps
static double seconds_since(struct timespec *start){
    struct timespec now;
    clock_gettime(CLOCK_MONOTONIC,&now);
    return (double)(now.tv_sec-start->tv_sec)+(double)(now.tv_nsec-start->tv_nsec)/1e9;
}

// marks why we are killing a job, but never overwrites a reason that's already set (like a cancel)
static void set_kill_reason(int job_id,int reason){
    pthread_mutex_lock(&active_jobs_lock);
    for(int i=0;i<MAX_JOBS_PER_HEARTBEAT;i++){
        if(active_jobs[i].active==1 && active_jobs[i].job_id==job_id){
            if(active_jobs[i].kill_reason==KILL_NONE){
                active_jobs[i].kill_reason=reason;
            }
            break;
        }
    }
    pthread_mutex_unlock(&active_jobs_lock);
}

// 1 the first time a migrating job is past its MIGRATE_GRACE_SEC, so the caller sends SIGKILL once
static int migrate_grace_over(int job_id){
    int over=0;
    pthread_mutex_lock(&active_jobs_lock);
    for(int i=0;i<MAX_JOBS_PER_HEARTBEAT;i++){
        if(active_jobs[i].active==1 && active_jobs[i].job_id==job_id){
            if(active_jobs[i].kill_reason==KILL_MIGRATED && !active_jobs[i].migrate_killed &&
               seconds_since(&active_jobs[i].migrate_start)>=(double)MIGRATE_GRACE_SEC){
                active_jobs[i].migrate_killed=1;
                over=1;
            }
            break;
        }
    }
    pthread_mutex_unlock(&active_jobs_lock);
    return over;
}

// latest numbers for this job, peak only ever goes up
static void save_telemetry(int job_id,uint64_t rss,uint64_t faults,uint64_t cpu_ms){
    pthread_mutex_lock(&active_jobs_lock);
    for(int i=0;i<MAX_JOBS_PER_HEARTBEAT;i++){
        if(active_jobs[i].active==1 && active_jobs[i].job_id==job_id){
            active_jobs[i].cur_ram_mb=rss;
            if(rss>active_jobs[i].peak_ram_mb){
                active_jobs[i].peak_ram_mb=rss;
            }
            active_jobs[i].page_faults=faults;
            active_jobs[i].cpu_time_ms=cpu_ms;
            break;
        }
    }
    pthread_mutex_unlock(&active_jobs_lock);
}

// parent side: start the job, watch it, report how it ended, clean up
int execute_and_monitor_job(const struct job_assign_payload *job,const char *bin_path,int scheduler_fd){
    struct job_complete_payload done;
    memset(&done,0,sizeof(done));
    done.job_id=job->job_id;
    char log_path[256];
    snprintf(log_path,sizeof(log_path),"/tmp/osn_job_%d/output.log",job->job_id);

    log_line(worker_tag,"Job %d ASSIGNED, forking...",job->job_id);
    unlink(log_path); // a rescued job on the same machine left its old output here,the streamer would send that again
    pid_t pid=spawn_sandboxed_job(job,bin_path);
    if(pid<0){
        done.exit_code=-1;
        snprintf(done.reason,sizeof(done.reason),"Could not start the job (fork failed)");
        send_packet(scheduler_fd,MSG_JOB_COMPLETE,&done,sizeof(done));
        remove_job_dir(job->job_id);
        return -1;
    }

    track_pid(pid);
    active_job_add(job->job_id,pid);
    struct timespec start_ts;
    clock_gettime(CLOCK_MONOTONIC,&start_ts);

    // let Member C's streamer start reading output.log
    start_log_streamer(job->job_id,scheduler_fd,log_path);

    // watch the job's checkpoint/state every 500 ms
    char ckpt_dir[64];
    snprintf(ckpt_dir,sizeof(ckpt_dir),"/tmp/osn_job_%d/checkpoint",job->job_id);
    start_checkpoint_poller(job->job_id,scheduler_fd,ckpt_dir);

    // poll with WNOHANG so we can sample telemetry and enforce limits while it runs
    int status=0;
    while(1){
        pid_t w=waitpid(pid,&status,WNOHANG);
        if(w==pid){
            break;
        }
        if(w==-1){
            if(errno==EINTR){
                continue;
            }
            break;
        }

        // still running: sample ram, faults and cpu time
        uint64_t rss=0,faults=0,cpu_ms=0;
        int have_telemetry=get_process_telemetry(pid,&rss,&faults,&cpu_ms)==0;
        if(have_telemetry){
            save_telemetry(job->job_id,rss,faults,cpu_ms);
        }

        // migrating and SIGTERM was ignored for 2 s: SIGKILL the whole group, the next waitpid reaps it
        if(migrate_grace_over(job->job_id)){
            if(kill(-pid,SIGKILL)<0){
                kill(pid,SIGKILL);
            }
        }

        // over the wall-clock limit or the ram limit: mark why, kill, reap now
        int reason=KILL_NONE;
        if(job->time_sec>0 && seconds_since(&start_ts)>=(double)job->time_sec){
            reason=KILL_TIMEOUT;
        }else if(have_telemetry && job->ram_mb>0 && rss>(uint64_t)job->ram_mb){
            reason=KILL_MEMORY;
        }
        if(reason!=KILL_NONE){
            set_kill_reason(job->job_id,reason);
            // whole group, so anything the job forked dies too
            if(kill(-pid,SIGKILL)<0){
                kill(pid,SIGKILL);
            }
            while(waitpid(pid,&status,0)==-1 && errno==EINTR){
            }
            break;
        }

        struct timespec ts={.tv_sec=0,.tv_nsec=100000000L};
        nanosleep(&ts,NULL);
    }

    // take the job out of the table, keeping its final numbers and kill reason
    struct active_job final;
    memset(&final,0,sizeof(final));
    final.kill_reason=KILL_NONE;
    untrack_pid(pid);
    active_job_remove(job->job_id,&final);

    // the kernel's own SIGKILL at the cpu hard limit also counts as a timeout
    if(final.kill_reason==KILL_NONE && WIFSIGNALED(status) && WTERMSIG(status)==SIGKILL &&
       seconds_since(&start_ts)>=(double)job->time_sec){
        final.kill_reason=KILL_TIMEOUT;
    }

    // fill the result for the scheduler
    if(WIFEXITED(status)){
        done.exit_code=WEXITSTATUS(status);
    }else if(WIFSIGNALED(status)){
        // killed by a signal, there is no exit code
        done.exit_code=-1;
        done.term_signal=WTERMSIG(status);
    }
    done.timed_out=final.kill_reason==KILL_TIMEOUT || done.term_signal==SIGXCPU;
    done.was_cancelled=final.kill_reason==KILL_CANCELLED;
    done.was_preempted=final.kill_reason==KILL_PREEMPTED;
    done.was_migrated=final.kill_reason==KILL_MIGRATED;
    done.peak_ram_mb=final.peak_ram_mb;
    done.page_faults=final.page_faults;
    done.cpu_time_ms=final.cpu_time_ms;
    format_crash_diagnosis(status,final.kill_reason,job->time_sec,job->ram_mb,done.reason,sizeof(done.reason));

    if(done.was_preempted){
        // not a failure, the scheduler puts it back in the queue
        log_line(worker_tag,"Job %d PREEMPTED (killed to make room for a priority 1 job).",job->job_id);
    }else if(done.was_migrated){
        // not a failure either, it resumes from its checkpoint on another worker
        log_line(worker_tag,"Job %d STOPPED for live migration.",job->job_id);
    }else if(done.was_cancelled){
        // the user asked for it, not a failure
        log_line(worker_tag,"Job %d CANCELLED.",job->job_id);
    }else if(done.reason[0]!='\0'){
        log_line("ERROR","Job %d Failed. Diagnosis: %s",job->job_id,done.reason);
    }else{
        log_line(worker_tag,"Job %d COMPLETED (exit code 0).",job->job_id);
    }

    // last output and last checkpoint out first, so the scheduler has them before the result
    stop_and_flush_log_streamer(job->job_id,scheduler_fd,log_path);
    stop_and_flush_checkpoint_poller(job->job_id,scheduler_fd,ckpt_dir);

    // clean up before reporting: a migrated job may be restarted on this same worker right after
    remove_job_dir(job->job_id);
    send_packet(scheduler_fd,MSG_JOB_COMPLETE,&done,sizeof(done));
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
            // whole group, like preempt and migrate
            if(kill(-target_pid,SIGKILL)<0){
                kill(target_pid,SIGKILL);
            }
            pthread_mutex_unlock(&active_jobs_lock);
            return 0;
        }
    }
    pthread_mutex_unlock(&active_jobs_lock);
    return -1;
}

// MSG_PREEMPT_KILL: SIGKILL the job's whole process group, -1 if it isn't running here
int preempt_running_job(int job_id){
    pthread_mutex_lock(&active_jobs_lock);
    for(int i=0;i<MAX_JOBS_PER_HEARTBEAT;i++){
        if(active_jobs[i].active==1 && active_jobs[i].job_id==job_id){
            // keep a reason that's already set (timeout, cancel), otherwise mark it preempted
            if(active_jobs[i].kill_reason==KILL_NONE){
                active_jobs[i].kill_reason=KILL_PREEMPTED;
            }
            pid_t target_pid=active_jobs[i].pid;
            // negative pid = the whole group, so anything the job forked dies too
            if(kill(-target_pid,SIGKILL)<0){
                kill(target_pid,SIGKILL);
            }
            pthread_mutex_unlock(&active_jobs_lock);
            return 0;
        }
    }
    pthread_mutex_unlock(&active_jobs_lock);
    return -1;
}

// MSG_MIGRATE: SIGTERM so the job can save a last checkpoint, SIGKILL comes MIGRATE_GRACE_SEC later
// -1 if it isn't running here or is already being killed for another reason
int migrate_running_job(int job_id){
    pthread_mutex_lock(&active_jobs_lock);
    for(int i=0;i<MAX_JOBS_PER_HEARTBEAT;i++){
        if(active_jobs[i].active==1 && active_jobs[i].job_id==job_id){
            // never overwrite timeout, cancel, memory or preempt
            if(active_jobs[i].kill_reason!=KILL_NONE){
                pthread_mutex_unlock(&active_jobs_lock);
                return -1;
            }
            active_jobs[i].kill_reason=KILL_MIGRATED;
            clock_gettime(CLOCK_MONOTONIC,&active_jobs[i].migrate_start);
            pid_t target_pid=active_jobs[i].pid;
            // whole group, so anything the job forked gets it too
            if(kill(-target_pid,SIGTERM)<0){
                kill(target_pid,SIGTERM);
            }
            pthread_mutex_unlock(&active_jobs_lock);
            return 0;
        }
    }
    pthread_mutex_unlock(&active_jobs_lock);
    return -1;
}
