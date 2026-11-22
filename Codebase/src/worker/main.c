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

// set once the scheduler gives us an id, used as the log tag
int worker_id = 0;
char worker_tag[32] = "WORKER";

// pids of running jobs, so we can kill them all if the scheduler connection drops
#define MAX_ACTIVE_JOBS 64
pid_t active_pids[MAX_ACTIVE_JOBS];
pthread_mutex_t pid_lock = PTHREAD_MUTEX_INITIALIZER;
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
    return 0;
}

// what one job thread needs
struct job_thread_arg {
    struct job_assign_payload job;
    char bin_path[512];
    int sched_fd;
};

static void *job_thread(void *p){
    struct job_thread_arg *a=p;
    execute_and_monitor_job(&a->job,a->bin_path,a->sched_fd);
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
    a->sched_fd=sched_fd;

    if(a->job.is_path_cmd){
        // bare command like ls, execvp finds it in PATH
        snprintf(a->bin_path,sizeof(a->bin_path),"%s",a->job.binary_name);
    }else{
        // binary bytes follow the struct, write them as /tmp/osn_job_<id>/<name> with 0755
        if(len-sizeof(a->job)<a->job.binary_size){
            report_assign_failure(sched_fd,a->job.job_id,"binary arrived incomplete");
            free(a);
            return;
        }
        char dir_path[256];
        snprintf(dir_path,sizeof(dir_path),"/tmp/osn_job_%d",a->job.job_id);
        mkdir(dir_path,0777);

        const char *name=strrchr(a->job.binary_name,'/');
        name=name ? name+1 : a->job.binary_name;
        snprintf(a->bin_path,sizeof(a->bin_path),"%s/%s",dir_path,name);

        // an old copy may still be running (rescued job, same machine), unlink so we write a fresh file
        unlink(a->bin_path);

        int fd=open(a->bin_path,O_WRONLY|O_CREAT|O_TRUNC,0755);
        if(fd<0 || write_all(fd,payload+sizeof(a->job),a->job.binary_size)<0){
            char why[96];
            snprintf(why,sizeof(why),"could not save the binary: %s",strerror(errno));
            if(fd>=0){
                close(fd);
            }
            report_assign_failure(sched_fd,a->job.job_id,why);
            free(a);
            return;
        }
        close(fd);
    }

    pthread_mutex_lock(&pid_lock);
    running_job_threads++;
    pthread_mutex_unlock(&pid_lock);

    pthread_t tid;
    if(pthread_create(&tid,NULL,job_thread,a)!=0){
        pthread_mutex_lock(&pid_lock);
        running_job_threads--;
        pthread_mutex_unlock(&pid_lock);
        report_assign_failure(sched_fd,a->job.job_id,"could not start a job thread");
        free(a);
        return;
    }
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
static void handle_cancel(const void *payload,uint32_t len){
    if(len<sizeof(struct cancel_payload)){
        return;
    }
    const struct cancel_payload *c=payload;
    if(cancel_running_job(c->job_id)==0){
        log_line(worker_tag,"Job %d cancel received, sent SIGKILL.",c->job_id);
    }else{
        log_line(worker_tag,"Job %d cancel received, but it is not running here.",c->job_id);
    }
}

int main(int argc, char *argv[])
{
    int req_cores = 1;
    int req_ram = 1024;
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
        }
    }

    detect_and_clamp_resources(&req_cores, &req_ram);

    log_line("WORKER", "Booting with %d cores, %dMB RAM, %d GPU", req_cores, req_ram, req_gpu);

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
            return 0;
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
        log_line(worker_tag, "Waiting for jobs...");

        // start heartbeats for this connection
        struct heartbeat_arg hb_arg={sched_fd,req_cores};
        pthread_t hb_tid;
        heartbeat_on=1;
        int hb_started=pthread_create(&hb_tid,NULL,heartbeat_thread,&hb_arg)==0;
        if(!hb_started){
            heartbeat_on=0;
            log_line(worker_tag,"Error: could not start the heartbeat thread");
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
            return 0;
        }

        // purge: kill every running job before reconnecting
        int killed=0;
        pthread_mutex_lock(&pid_lock);
        for(int i=0;i<MAX_ACTIVE_JOBS;i++){
            if(active_pids[i]>0){
                kill(active_pids[i],SIGKILL);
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
