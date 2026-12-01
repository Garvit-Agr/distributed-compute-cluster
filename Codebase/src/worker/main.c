#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>
#include <arpa/inet.h>
#include <netinet/in.h>
#include <sys/socket.h>
#include <sys/stat.h>
#include <fcntl.h>
#include <pthread.h>
#include <signal.h>
#include <errno.h>
#include "common.h"
#include "protocol.h"
#include "worker_ops.h"

// sandbox.c: looks up nobody and prints the root warning once, before any job forks
void sandbox_init(void);

// set once the scheduler gives us an id, used as the log tag
int worker_id = 0;
char worker_tag[32] = "WORKER";

// pids of running jobs, so we can kill them all if the scheduler connection drops
#define MAX_ACTIVE_JOBS 64
pid_t active_pids[MAX_ACTIVE_JOBS];
pthread_mutex_t pid_lock = PTHREAD_MUTEX_INITIALIZER;

// writing a job binary takes it for write, fork takes it for read, so no job is forked while a binary is open (ETXTBSY)
pthread_rwlock_t spawn_lock=PTHREAD_RWLOCK_INITIALIZER;
static int running_job_threads = 0;

// called from process_exec.c right after fork / after waitpid
void track_pid(pid_t pid){
    pthread_mutex_lock(&pid_lock);
    for(int i=0;i<MAX_ACTIVE_JOBS;i++){
        if(active_pids[i]==0){
            active_pids[i]=pid;
            break;
        }
    }
    pthread_mutex_unlock(&pid_lock);
}

void untrack_pid(pid_t pid){
    pthread_mutex_lock(&pid_lock);
    for(int i=0;i<MAX_ACTIVE_JOBS;i++){
        if(active_pids[i]==pid){
            active_pids[i]=0;
        }
    }
    pthread_mutex_unlock(&pid_lock);
}

// plain TCP connect to ip:port, returns the socket or -1
static int connect_to_scheduler(const char *ip, int port)
{
    struct sockaddr_in addr;
    int fd = socket(AF_INET, SOCK_STREAM, 0);
    if (fd < 0)
        return -1;
    // jobs must not inherit the scheduler connection
    fcntl(fd,F_SETFD,FD_CLOEXEC);

    memset(&addr, 0, sizeof(addr));
    addr.sin_family = AF_INET;
    addr.sin_port = htons(port);
    if (inet_pton(AF_INET, ip, &addr.sin_addr) != 1 ||
        connect(fd, (struct sockaddr *)&addr, sizeof(addr)) < 0) {
        close(fd);
        return -1;
    }
    return fd;
}

// send our capacity, wait for the ack and keep the id it carries
static int register_with_scheduler(int fd, int cores, int ram_mb, int gpus)
{
    // zero first so fields added later are never garbage
    struct worker_register_payload reg={0};
    reg.cores=cores;
    reg.ram_mb=ram_mb;
    reg.gpus=gpus;
    // binaries already in cache/, so the scheduler won't resend them
    reg.n_cached=worker_cache_list(reg.cached_shas,MAX_CACHED_BINARIES);
    struct msg_header hdr;
    void *payload = NULL;

    if (send_packet(fd, MSG_WORKER_REGISTER, &reg, sizeof(reg)) < 0)
        return -1;

    if (recv_packet(fd, &hdr, &payload) < 0)
        return -1;
    if (hdr.type != MSG_WORKER_REG_ACK || hdr.payload_len < sizeof(struct worker_reg_ack_payload)) {
        free(payload);
        return -1;
    }

    struct worker_reg_ack_payload *ack = payload;
    worker_id = ack->worker_id;
    snprintf(worker_tag, sizeof(worker_tag), "WORKER %d", worker_id);
    free(payload);
    if(reg.n_cached>0){
        log_line(worker_tag,"Reported %d cached binaries to the scheduler.",reg.n_cached);
    }
    return 0;
}

// what one job thread needs
struct job_thread_arg {
    struct job_assign_payload job;
    char bin_path[512];
    int sched_fd;
    int pinned; // 1 if job.sha256_hex is pinned in the cache
};

static void *job_thread(void *p){
    struct job_thread_arg *a=p;
    execute_and_monitor_job(&a->job,a->bin_path,a->sched_fd);
    // every way the job ends comes back here, so the pin never leaks
    if(a->pinned){
        worker_cache_unpin(a->job.sha256_hex);
    }
    free(a);

    pthread_mutex_lock(&pid_lock);
    running_job_threads--;
    pthread_mutex_unlock(&pid_lock);
    return NULL;
}

// job never started: tell the scheduler why instead of leaving it RUNNING forever
static void report_assign_failure(int sched_fd,int job_id,const char *why){
    struct job_complete_payload done;
    memset(&done,0,sizeof(done));
    done.job_id=job_id;
    done.exit_code=-1;
    snprintf(done.reason,sizeof(done.reason),"Worker could not start the job (%s)",why);
    log_line("ERROR","Job %d Failed. Diagnosis: %s",job_id,done.reason);
    // never started: drop the folder and any staged checkpoint
    checkpoint_discard_staged(job_id);
    send_packet(sched_fd,MSG_JOB_COMPLETE,&done,sizeof(done));
}

// writes all len bytes, -1 on any error
static int write_all(int fd,const char *buf,uint32_t len){
    uint32_t done=0;
    while(done<len){
        ssize_t n=write(fd,buf+done,len-done);
        if(n<0 && errno==EINTR){
            continue;
        }
        if(n<=0){
            return -1;
        }
        done+=n;
    }
    return 0;
}

// copies the cached binary into the job folder with 0755, 0 ok, -1 error
static int copy_cached_binary(const char *src,const char *dst){
    int in=open(src,O_RDONLY);
    if(in<0){
        return -1;
    }
    // an old copy may still be running, unlink so we write a fresh file
    unlink(dst);
    int out=open(dst,O_WRONLY|O_CREAT|O_TRUNC|O_CLOEXEC,0755);
    if(out<0){
        close(in);
        return -1;
    }
    char buf[8192];
    ssize_t n;
    int ok=0;
    while((n=read(in,buf,sizeof(buf)))!=0){
        if(n<0){
            if(errno==EINTR){
                continue;
            }
            ok=-1;
            break;
        }
        if(write_all(out,buf,(uint32_t)n)<0){
            ok=-1;
            break;
        }
    }
    close(in);
    if(close(out)<0){
        ok=-1;
    }
    return ok;
}

// scheduler thought we had this binary but it's gone, it will resend the full file
static void report_cache_missing(int sched_fd,const struct job_assign_payload *job){
    struct cache_missing_payload miss;
    memset(&miss,0,sizeof(miss));
    miss.job_id=job->job_id;
    snprintf(miss.sha256_hex,sizeof(miss.sha256_hex),"%s",job->sha256_hex);
    log_line(worker_tag,"Job %d: cached binary (sha %.8s...) is missing, asking for the full file.",job->job_id,job->sha256_hex);
    send_packet(sched_fd,MSG_CACHE_REPORT,&miss,sizeof(miss));
}

// save the binary into the job folder (unless it's a PATH command) and start a job thread
static void handle_job_assign(int sched_fd,const char *payload,uint32_t len){
    if(len<sizeof(struct job_assign_payload)){
        return;
    }
    const struct job_assign_payload *head=(const struct job_assign_payload *)payload;

    struct job_thread_arg *a=malloc(sizeof(*a));
    if(a==NULL){
        report_assign_failure(sched_fd,head->job_id,"out of memory");
        return;
    }
    memcpy(&a->job,payload,sizeof(a->job));
    a->job.binary_name[sizeof(a->job.binary_name)-1]='\0';
    a->job.sha256_hex[sizeof(a->job.sha256_hex)-1]='\0';
    a->sched_fd=sched_fd;
    a->pinned=0;

    // fresh start: wipe a leftover folder from a crashed run with the same id
    if(!checkpoint_has_staged(a->job.job_id)){
        checkpoint_discard_staged(a->job.job_id);
    }

    if(a->job.is_path_cmd){
        // bare command like ls, execvp finds it in PATH, never cached
        snprintf(a->bin_path,sizeof(a->bin_path),"%s",a->job.binary_name);
    }else{
        // the job runs from /tmp/osn_job_<id>/<name>
        char dir_path[256];
        snprintf(dir_path,sizeof(dir_path),"/tmp/osn_job_%d",a->job.job_id);
        mkdir(dir_path,0777);

        const char *name=strrchr(a->job.binary_name,'/');
        name=name ? name+1 : a->job.binary_name;
        snprintf(a->bin_path,sizeof(a->bin_path),"%s/%s",dir_path,name);

        if(a->job.is_cached){
            // no bytes sent: pin first so nothing evicts it, then copy it out of cache/
            char cache_path[1024];
            worker_cache_pin(a->job.sha256_hex);
            if(worker_cache_lookup(a->job.sha256_hex,cache_path,sizeof(cache_path))!=0){
                worker_cache_unpin(a->job.sha256_hex);
                rmdir(dir_path);
                report_cache_missing(sched_fd,&a->job);
                free(a);
                return;
            }
            a->pinned=1;
            pthread_rwlock_wrlock(&spawn_lock);
            int copied=copy_cached_binary(cache_path,a->bin_path);
            pthread_rwlock_unlock(&spawn_lock);
            if(copied<0){
                char why[96];
                snprintf(why,sizeof(why),"could not copy the cached binary: %s",strerror(errno));
                worker_cache_unpin(a->job.sha256_hex);
                report_assign_failure(sched_fd,a->job.job_id,why);
                free(a);
                return;
            }
            log_line(worker_tag,"Job %d: running %s from cache (sha %.8s...).",a->job.job_id,name,a->job.sha256_hex);
        }else{
            // an empty file would run through /bin/sh and exit 0
            if(a->job.binary_size==0){
                report_assign_failure(sched_fd,a->job.job_id,"binary is empty (0 bytes)");
                free(a);
                return;
            }
            // binary bytes follow the struct, write them with 0755
            if(len-sizeof(a->job)<a->job.binary_size){
                report_assign_failure(sched_fd,a->job.job_id,"binary arrived incomplete");
                free(a);
                return;
            }

            // an old copy may still be running (rescued job, same machine), unlink so we write a fresh file
            unlink(a->bin_path);

            // no fork while the binary is open, O_CLOEXEC as a second guard
            pthread_rwlock_wrlock(&spawn_lock);
            int fd=open(a->bin_path,O_WRONLY|O_CREAT|O_TRUNC|O_CLOEXEC,0755);
            int written=(fd<0) ? -1 : write_all(fd,payload+sizeof(a->job),a->job.binary_size);
            int saved_errno=errno;
            if(fd>=0){
                close(fd);
            }
            pthread_rwlock_unlock(&spawn_lock);
            if(fd<0 || written<0){
                char why[96];
                snprintf(why,sizeof(why),"could not save the binary: %s",strerror(saved_errno));
                report_assign_failure(sched_fd,a->job.job_id,why);
                free(a);
                return;
            }

            // keep a copy in cache/ for next time (may evict old ones), then pin it while the job runs
            if(a->job.sha256_hex[0]!='\0' && worker_cache_store(a->job.sha256_hex,name,a->bin_path,sched_fd)==0){
                worker_cache_pin(a->job.sha256_hex);
                a->pinned=1;
            }
        }
    }

    pthread_mutex_lock(&pid_lock);
    running_job_threads++;
    pthread_mutex_unlock(&pid_lock);

    pthread_t tid;
    if(pthread_create(&tid,NULL,job_thread,a)!=0){
        pthread_mutex_lock(&pid_lock);
        running_job_threads--;
        pthread_mutex_unlock(&pid_lock);
        if(a->pinned){
            worker_cache_unpin(a->job.sha256_hex);
        }
        report_assign_failure(sched_fd,a->job.job_id,"could not start a job thread");
        free(a);
        return;
    }
    // the staged checkpoint is now in use
    checkpoint_clear_staged_flag(a->job.job_id);
    pthread_detach(tid);
}

// heartbeat thread runs while this is 1, main sets it to 0 when the link drops
static volatile int heartbeat_on=0;

// set by "drain" or Ctrl+C, drain_done once the last job has finished
static volatile sig_atomic_t drain_requested=0;
static volatile int drain_done=0;

// Ctrl+C: only set the flag, the heartbeat thread does the real work
static void on_sigint(int sig){
    (void)sig;
    drain_requested=1;
}

// worker> prompt, the only command is drain
static void *stdin_thread(void *p){
    (void)p;
    char line[128];
    while(1){
        printf("worker> ");
        fflush(stdout);
        if(fgets(line,sizeof(line),stdin)==NULL){
            return NULL;
        }
        line[strcspn(line,"\n")]='\0';
        if(strcmp(line,"drain")==0){
            drain_requested=1;
            return NULL;
        }
        if(line[0]!='\0'){
            printf("Unknown command. Available: drain\n");
        }
    }
}

struct heartbeat_arg{
    int sched_fd;
    int cores;
};

// every 2s: cpu load, job count and each running job's numbers
static void *heartbeat_thread(void *p){
    struct heartbeat_arg *a=p;
    struct heartbeat_payload hb;
    int drain_sent=0;
    while(heartbeat_on){
        // drain asked: tell the scheduler once so it stops sending us jobs
        if(drain_requested && !drain_sent){
            log_line(worker_tag,"Draining initiated locally.");
            if(send_packet(a->sched_fd,MSG_DRAIN,NULL,0)<0){
                break;
            }
            drain_sent=1;
        }

        memset(&hb,0,sizeof(hb));
        hb.worker_id=worker_id;
        hb.cpu_load_pct=get_worker_cpu_load_pct(a->cores);
        hb.n_jobs=collect_job_telemetry(hb.jobs,MAX_JOBS_PER_HEARTBEAT);
        pthread_mutex_lock(&pid_lock);
        hb.running_jobs=running_job_threads;
        pthread_mutex_unlock(&pid_lock);

        // send_packet holds its own lock for the whole packet, so job threads can't cut in
        if(send_packet(a->sched_fd,MSG_HEARTBEAT,&hb,sizeof(hb))<0){
            break;
        }

        // draining and no jobs left: done, shutdown wakes main out of recv
        if(drain_sent && hb.running_jobs==0){
            log_line(worker_tag,"Drain complete (0 active jobs). Exiting gracefully.");
            drain_done=1;
            shutdown(a->sched_fd,SHUT_RDWR);
            break;
        }

        // sleep in small steps so a stop or a new drain request is seen quickly
        for(int i=0;i<HEARTBEAT_INTERVAL_SEC*10 && heartbeat_on;i++){
            if(drain_requested && !drain_sent){
                break;
            }
            usleep(100000);
        }
    }
    return NULL;
}

// scheduler asked to kill a job, the job thread still sends the one final result
// the job thread may not have forked yet when a cancel, preempt or migrate arrives, so look again for up to 1 s
static int retry_job_op(int (*op)(int),int job_id){
    for(int i=0;i<20;i++){
        if(op(job_id)==0){
            return 0;
        }
        usleep(50000);
    }
    return -1;
}

static void handle_cancel(const void *payload,uint32_t len){
    if(len<sizeof(struct cancel_payload)){
        return;
    }
    const struct cancel_payload *c=payload;
    if(retry_job_op(cancel_running_job,c->job_id)==0){
        log_line(worker_tag,"Job %d cancel received, sent SIGKILL.",c->job_id);
    }else{
        log_line(worker_tag,"Job %d cancel received, but it is not running here.",c->job_id);
    }
}

// scheduler needs room for a priority 1 job, the job thread sends the result with was_preempted
static void handle_preempt(const void *payload,uint32_t len){
    if(len<sizeof(struct cancel_payload)){
        return;
    }
    const struct cancel_payload *c=payload;
    if(retry_job_op(preempt_running_job,c->job_id)==0){
        log_line(worker_tag,"Job %d preempt received, sent SIGKILL.",c->job_id);
    }else{
        log_line(worker_tag,"Job %d preempt received, but it is not running here.",c->job_id);
    }
}

// sent right before MSG_JOB_ASSIGN of a migrated job: write its last checkpoint to disk, no reply
static void handle_checkpoint_restore(const void *payload,uint32_t len){
    if(len<sizeof(struct checkpoint_payload)){
        log_line("ERROR","Bad checkpoint restore packet (%u bytes).",len);
        return;
    }
    const struct checkpoint_payload *c=payload;
    // the bytes must really be in the packet
    if((uint64_t)sizeof(*c)+c->data_len>len){
        log_line("ERROR","Job %d checkpoint restore arrived incomplete.",c->job_id);
        return;
    }
    const uint8_t *data=(const uint8_t *)payload+sizeof(*c);
    if(checkpoint_stage_for_job(c->job_id,data,c->data_len)==0){
        log_line(worker_tag,"Staged checkpoint #%d (%u bytes) for Job %d",c->ckpt_num,c->data_len,c->job_id);
    }else{
        log_line("ERROR","Job %d could not stage checkpoint #%d: %s",c->job_id,c->ckpt_num,strerror(errno));
    }
}

// scheduler is moving a job: SIGTERM now, SIGKILL after the grace, the job thread sends was_migrated
static void handle_migrate(const void *payload,uint32_t len){
    if(len<sizeof(struct migrate_req_payload)){
        return;
    }
    const struct migrate_req_payload *m=payload;
    if(retry_job_op(migrate_running_job,m->job_id)==0){
        log_line(worker_tag,"Job %d migrate received, sent SIGTERM (%d s grace).",m->job_id,MIGRATE_GRACE_SEC);
    }else{
        log_line(worker_tag,"Job %d migrate received, but it is not running here or already stopping.",m->job_id);
    }
}

int main(int argc, char *argv[])
{
    // 0 means not given, -cores and -ram are required
    int req_cores = 0;
    int req_ram = 0;
    int req_gpu = 0;
    int discovery_port = DEFAULT_DISCOVERY_PORT;
    const char *fallback_ip = NULL;
    int fallback_port = 0;

    // flags take the next arg as their value, bare args are the fallback ip and port
    for (int i = 1; i < argc; i++) {
        if (strcmp(argv[i], "-cores") == 0 && i + 1 < argc) {
            req_cores = atoi(argv[i + 1]);
            i++;
        } else if (strcmp(argv[i], "-ram") == 0 && i + 1 < argc) {
            req_ram = atoi(argv[i + 1]);
            i++;
        } else if (strcmp(argv[i], "-gpu") == 0 && i + 1 < argc) {
            req_gpu = atoi(argv[i + 1]);
            i++;
        } else if (strcmp(argv[i], "-discovery-port") == 0 && i + 1 < argc) {
            discovery_port = atoi(argv[i + 1]);
            i++;
        } else if (argv[i][0] != '-') {
            if (fallback_ip == NULL)
                fallback_ip = argv[i];
            else if (fallback_port == 0)
                fallback_port = atoi(argv[i]);
        } else {
            // unknown flag, or a flag missing its value
            req_cores=0;
            break;
        }
    }

    // missing, zero, negative or non-numeric values all end up below 1
    if(req_cores<1 || req_ram<1 || req_gpu<0){
        fprintf(stderr,"Usage: %s [<scheduler_ip> <scheduler_port>] -cores <num> -ram <MB> [-gpu <num>] [-discovery-port <port>]\n",argv[0]);
        return 1;
    }

    detect_and_clamp_resources(&req_cores, &req_ram);

    // scan cache/ once before connecting, the list goes out with every register
    worker_cache_init();

    log_line("WORKER", "Booting with %d cores, %dMB RAM, %d GPU", req_cores, req_ram, req_gpu);

    // root warning and nobody lookup once here, never in a forked child
    sandbox_init();

    // sending on a dead socket must return an error, not kill the whole worker
    signal(SIGPIPE,SIG_IGN);

    // Ctrl+C starts a drain instead of killing the worker
    struct sigaction sa;
    memset(&sa,0,sizeof(sa));
    sa.sa_handler=on_sigint;
    sa.sa_flags=SA_RESTART;
    sigaction(SIGINT,&sa,NULL);

    // worker> prompt runs on its own so recv never blocks it
    pthread_t in_tid;
    if(pthread_create(&in_tid,NULL,stdin_thread,NULL)==0){
        pthread_detach(in_tid);
    }

    // outer loop: discover, connect, register, and start over whenever the connection drops
    while (1) {
        // drain while not connected: no jobs are running, just leave
        if(drain_requested){
            log_line("WORKER","Drain complete (0 active jobs). Exiting gracefully.");
            // _exit, not return: exit() would wait on stdin held by the worker> thread
            fflush(stdout);
            _exit(0);
        }

        // try UDP discovery first, the command line address is only a fallback
        char sched_ip[64];
        int sched_port = 0;
        strcpy(worker_tag, "WORKER");

        log_line("WORKER", "Looking for scheduler via UDP discovery (port %d)...", discovery_port);
        if (udp_discover_scheduler(discovery_port, sched_ip, &sched_port) == 0) {
            log_line("WORKER", "Scheduler found at %s:%d.", sched_ip, sched_port);
        } else if (fallback_ip != NULL && fallback_port > 0) {
            snprintf(sched_ip, sizeof(sched_ip), "%s", fallback_ip);
            sched_port = fallback_port;
            log_line("WORKER", "No discovery reply, using fallback %s:%d", sched_ip, sched_port);
        } else {
            log_line("WORKER", "Error: no discovery reply and no fallback address given");
            return 1;
        }

        log_line("WORKER", "Connecting to scheduler at %s:%d...", sched_ip, sched_port);
        int sched_fd = connect_to_scheduler(sched_ip, sched_port);
        if (sched_fd < 0) {
            log_line("WORKER", "Error: could not connect to %s:%d, retrying in 2s", sched_ip, sched_port);
            sleep(2);
            continue;
        }

        if (register_with_scheduler(sched_fd, req_cores, req_ram, req_gpu) < 0) {
            log_line("WORKER", "Error: registration failed, retrying in 2s");
            close(sched_fd);
            sleep(2);
            continue;
        }

        log_line(worker_tag, "Registered successfully. ID: %d. Capacity: %d Cores, %dMB RAM, %d GPU.",
                 worker_id, req_cores, req_ram, req_gpu);
        // start heartbeats for this connection
        struct heartbeat_arg hb_arg={sched_fd,req_cores};
        pthread_t hb_tid;
        heartbeat_on=1;
        int hb_started=pthread_create(&hb_tid,NULL,heartbeat_thread,&hb_arg)==0;
        if(!hb_started){
            heartbeat_on=0;
            log_line(worker_tag,"Error: could not start the heartbeat thread");
            log_line(worker_tag,"Waiting for jobs...");
        }else{
            // same wording as the spec's example
            log_line(worker_tag,"Heartbeat active. Waiting for jobs...");
        }

        // inner loop: jobs get their own thread, cancels kill a running job, recv_packet<0 means the link is gone
        struct msg_header hdr;
        void *payload=NULL;
        while(1){
            if(recv_packet(sched_fd,&hdr,&payload)<0){
                break;
            }
            if(hdr.type==MSG_JOB_ASSIGN){
                handle_job_assign(sched_fd,payload,hdr.payload_len);
            }else if(hdr.type==MSG_CANCEL){
                handle_cancel(payload,hdr.payload_len);
            }else if(hdr.type==MSG_PREEMPT_KILL){
                handle_preempt(payload,hdr.payload_len);
            }else if(hdr.type==MSG_CHECKPOINT_RESTORE){
                handle_checkpoint_restore(payload,hdr.payload_len);
            }else if(hdr.type==MSG_MIGRATE){
                handle_migrate(payload,hdr.payload_len);
            }
            free(payload);
            payload=NULL;
        }

        // stop heartbeats first, so nothing writes to this socket after we close it
        heartbeat_on=0;
        if(hb_started){
            pthread_join(hb_tid,NULL);
        }

        // drain finished: every job already reported, so just close and exit
        if(drain_done){
            close(sched_fd);
            // same as above, the worker> thread may still be blocked reading stdin
            fflush(stdout);
            _exit(0);
        }

        // purge: kill every running job before reconnecting
        int killed=0;
        pthread_mutex_lock(&pid_lock);
        for(int i=0;i<MAX_ACTIVE_JOBS;i++){
            if(active_pids[i]>0){
                // whole group, so anything the job forked dies too
                if(kill(-active_pids[i],SIGKILL)<0){
                    kill(active_pids[i],SIGKILL);
                }
                active_pids[i]=0;
                killed++;
            }
        }
        pthread_mutex_unlock(&pid_lock);
        log_line(worker_tag,"Connection to scheduler lost, killed %d running job(s)",killed);

        // let the job threads finish before closing, so they never write to a reused fd
        while(1){
            pthread_mutex_lock(&pid_lock);
            int left=running_job_threads;
            pthread_mutex_unlock(&pid_lock);
            if(left==0){
                break;
            }
            usleep(100000);
        }
        close(sched_fd);

        // brief backoff before trying to discover the scheduler again
        sleep(2);
    }

    return 0;
}
