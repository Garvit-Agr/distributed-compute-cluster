#include <pthread.h>
#include <signal.h>
#include <sys/socket.h>
#include <netinet/in.h>
<<<<<<< Updated upstream
#include <sys/stat.h>
#include <sys/time.h>
=======
>>>>>>> Stashed changes
#include "common.h"
#include "protocol.h"
#include "job.h"
#include "worker_info.h"

// filled in from the command line
int tcp_port=0;
int discovery_port=DEFAULT_DISCOVERY_PORT;
sched_algo_t scheduler_algo=ALGO_FIFO;

// from client_requests.c
extern pthread_mutex_t clients_lock;
extern pthread_mutex_t job_table_lock;

// reads ./scheduler <port> <FIFO|PRIORITY> [-discovery-port <port>],0 if ok,-1 if not
int parse_args(int argc,char *argv[]){
    if(argc!=3 && argc!=5){
        return -1;
    }

    // ports go from 1 to 65535
    tcp_port=atoi(argv[1]);
    if(tcp_port<1 || tcp_port>65535){
        return -1;
    }

    if(strcmp(argv[2],"FIFO")==0){
        scheduler_algo=ALGO_FIFO;
    }
    else if(strcmp(argv[2],"PRIORITY")==0){
        scheduler_algo=ALGO_PRIORITY;
    }
    else{
        return -1;
    }

    if(argc==5){
        if(strcmp(argv[3],"-discovery-port")!=0){
            return -1;
        }
        discovery_port=atoi(argv[4]);
        if(discovery_port<1 || discovery_port>65535){
            return -1;
        }
    }
    return 0;
}

// opens the TCP socket that workers and clients connect to,-1 on error
int open_listen_socket(int port){
    int fd=socket(AF_INET,SOCK_STREAM,0);
    if(fd==-1){
        return -1;
    }

    // lets us restart the scheduler right away on the same port
    int yes=1;
    setsockopt(fd,SOL_SOCKET,SO_REUSEADDR,&yes,sizeof(yes));

    struct sockaddr_in addr={0};
    addr.sin_family=AF_INET;
    addr.sin_addr.s_addr=htonl(INADDR_ANY);
    addr.sin_port=htons(port);

    if(bind(fd,(struct sockaddr *)&addr,sizeof(addr))==-1 || listen(fd,64)==-1){
        close(fd);
        return -1;
    }
    return fd;
}

// adds a worker to the table and sends back its id,returns the id or 0 if it failed
int handle_worker_register(int fd,void *payload,uint32_t len){
    if(len<sizeof(struct worker_register_payload)){
        return 0;
    }
    struct worker_register_payload *reg=payload;
    int worker_id=worker_register(fd,reg->cores,reg->ram_mb,reg->gpus);
    if(worker_id==-1){
        return 0;
    }

    struct worker_reg_ack_payload ack;
    ack.worker_id=worker_id;
    send_packet(fd,MSG_WORKER_REG_ACK,&ack,sizeof(ack));
    log_line("SCHEDULER","Worker %d connected. Cores: %d, RAM: %dMB, GPU: %d",worker_id,reg->cores,reg->ram_mb,reg->gpus);

    // binaries it already had in its cache/ when it started
    int n=reg->n_cached;
    if(n<0 || n>MAX_CACHED_BINARIES){
        n=0;
    }
    cache_tracker_set_worker(worker_id,reg->cached_shas,n);
    return worker_id;
}

// saves a new job,queues it and tells the client its id
void handle_job_submit(int fd,void *payload,uint32_t len){
    if(len<sizeof(struct job_submit_payload)){
        return;
    }
    struct job_submit_payload *req=payload;

    // fill a new job from the request
    job_t job={0};
    struct submit_ack_payload ack={0};
    find_username(fd,job.owner);
    if(req->binary_path[0]=='\0' || memchr(req->binary_path,'\0',sizeof(req->binary_path))==NULL){
        ack.status=INVALID_BINARY_PATH;
        send_packet(fd,MSG_JOB_SUBMIT_ACK,&ack,sizeof(ack));
        return;
    }
    strcpy(job.binary_path,req->binary_path);
    job.req_cores=req->cores;
    job.req_ram_mb=req->ram_mb;
    job.req_gpus=req->gpus;
    job.time_limit_sec=req->time_sec;
    job.base_prio=req->prio;
    job.preemptible=req->preemptible;
    job.group_id=req->group_id;
    job.state=JOB_QUEUED;
    job.queue_enter_time=time(NULL);

    // -every makes a cron template,not a job
    if(req->every_sec>0){
        int cron_id=cron_register_template(req,job.owner);
        if(cron_id>0){
            ack.cron_id=cron_id;
        }
        else{
            // cron table full,-1 so the client doesn't say the job queue is full
            ack.status=-1;
        }
        send_packet(fd,MSG_JOB_SUBMIT_ACK,&ack,sizeof(ack));
        return;
    }

    // save it to get an id,then the dependency manager queues it or makes it wait
    job_t *new_job=job_table_register(&job);
    int id=new_job->job_id;
    log_line("SCHEDULER","Job %d SUBMITTED by %s",id,job.owner);
    int result=dependency_register_job(new_job,req);
    if(result==0 || result==1){
        ack.job_id=id;
    }
    else{
        ack.status=result;
    }
    // waiting: tell the client the first dependency that hasn't completed
    for(int i=0;i<new_job->ndeps && result==1 && ack.waiting_on==0;i++){
        job_t *parent=job_table_lookup(new_job->deps[i]);
        if(parent!=NULL && parent->state!=JOB_COMPLETED){
            ack.waiting_on=parent->job_id;
        }
    }
    send_packet(fd,MSG_JOB_SUBMIT_ACK,&ack,sizeof(ack));
}

// sends the worker table text for the nodes command
void handle_nodes(int fd){
    char table[8192];
    worker_format_nodes_table(table,sizeof(table));
    send_packet(fd,MSG_NODES_RESP,table,strlen(table)+1);
}

// saves output a worker sent for one of its jobs
void handle_log_chunk(void *payload,uint32_t len){
    if(len<sizeof(struct log_chunk_payload)){
        return;
    }
    struct log_chunk_payload *chunk=payload;
    if(chunk->len>len-sizeof(struct log_chunk_payload)){
        return;
    }
    char *data=(char *)payload+sizeof(struct log_chunk_payload);

    // save it and send it live under one lock,so logs -f never misses or repeats a chunk
    pthread_mutex_lock(&clients_lock);
    job_append_log_chunk(chunk->job_id,data,chunk->len);
    if(chunk->len<=LOG_BUFFER_SIZE){
        send_to_followers(chunk->job_id,data,chunk->len,0);
    }
    pthread_mutex_unlock(&clients_lock);
}

// saves a worker's heartbeat and the live numbers of its running jobs
void handle_heartbeat(int worker_id,void *payload,uint32_t len){
    if(len<sizeof(struct heartbeat_payload)){
        return;
    }
    struct heartbeat_payload *beat=payload;
    worker_heartbeat(worker_id,beat->cpu_load_pct,beat->running_jobs);

    for(int i=0;i<beat->n_jobs && i<MAX_JOBS_PER_HEARTBEAT;i++){
        struct job_telemetry *t=&beat->jobs[i];
        job_t *job=job_table_lookup(t->job_id);
        // only trust numbers for jobs this worker is really running
        if(job!=NULL && (int)job->assigned_worker_id==worker_id){
            job->cur_ram_mb=t->cur_ram_mb;
            job->peak_ram_mb=t->peak_ram_mb;
            job->page_faults=t->page_faults;
            job->cpu_time_ms=t->cpu_time_ms;
        }
    }
}

// the worker was told it had a binary but the file is gone: forget it and send the whole file
void handle_cache_missing(int worker_id,void *payload,uint32_t len){
    if(len<sizeof(struct cache_missing_payload)){
        return;
    }
    struct cache_missing_payload *miss=payload;
    cache_tracker_remove_sha(worker_id,miss->sha256_hex);
    job_t *job=job_table_lookup(miss->job_id);
    if(job!=NULL && job->state==JOB_RUNNING && (int)job->assigned_worker_id==worker_id){
        log_line("SCHEDULER","Job %u: Worker %d lost its cached copy, sending the full file",job->job_id,worker_id);
        send_job_assign(job,worker_id,0);
    }
}

// a worker sent a new checkpoint of a job running on it,keep it in the store
void handle_checkpoint(int worker_id,void *payload,uint32_t len){
    if(len<sizeof(struct checkpoint_payload)){
        return;
    }
    struct checkpoint_payload *p=payload;
    if(p->data_len>MAX_CHECKPOINT_BYTES || len<sizeof(struct checkpoint_payload)+p->data_len){
        return;
    }
    job_t *job=job_table_lookup(p->job_id);
    if(job==NULL || (int)job->assigned_worker_id!=worker_id){
        return;
    }
    int num=checkpoint_store_save(p->job_id,(char *)payload+sizeof(struct checkpoint_payload),p->data_len);
    if(num>0){
        log_line("SCHEDULER","Job %d: saved checkpoint #%d (%u bytes) from Worker %d",p->job_id,num,p->data_len,worker_id);
    }
}

// a job ended on a worker,saves how it ended and frees the worker's resources
void handle_job_complete(int worker_id,void *payload,uint32_t len){
    if(len<sizeof(struct job_complete_payload)){
        return;
    }
    struct job_complete_payload *done=payload;
    job_t *job=job_table_lookup(done->job_id);
    pthread_mutex_lock(&job_table_lock);
    // a late reply from a worker that lost this job (it was declared DEAD) is ignored
    if(job==NULL || job->state!=JOB_RUNNING || (int)job->assigned_worker_id!=worker_id){
        pthread_mutex_unlock(&job_table_lock);
        return;
    }

    // final numbers and the worker's diagnosis
    job->exit_code=done->exit_code;
    job->peak_ram_mb=done->peak_ram_mb;
    job->page_faults=done->page_faults;
    job->cpu_time_ms=done->cpu_time_ms;
    strncpy(job->fail_reason,done->reason,127);
    job->fail_reason[127]='\0';
    if(job->fail_reason[0]=='\0'){
        sprintf(job->fail_reason,"Exited with code %d",done->exit_code);
    }

    // the resources go back exactly once,here
    worker_release_resources(worker_id,job->req_cores,job->req_ram_mb,job->req_gpus);
    job->migrate_requested=0; // a job that ended on its own before the migrate is just finished

    char text[256];
    unsigned int id=job->job_id;

    // stopped for migrate: back to the queue,not a failed attempt,the pass skips the worker it left
    if(done->was_migrated==1 && job->cancel_requested==0 && done->was_cancelled==0){
        job->assigned_worker_id=0;
        job->fail_reason[0]='\0';
        job->exit_code=-1;
        job->queue_enter_time=time(NULL);
        job->state=JOB_QUEUED;
        queue_requeue(id);
        pthread_mutex_unlock(&job_table_lock);
        log_line("SCHEDULER","Job %u RUNNING -> QUEUED (migrated off Worker %d)",id,worker_id);
        int num=0;
        uint32_t size=0;
        int age=0;
        checkpoint_store_meta(id,&num,&size,&age);
        if(num>0){
            sprintf(text,"[Event] Job %u stopped on Worker %d and moved back to QUEUED; it resumes from checkpoint #%d.\n",id,worker_id,num);
        }
        else{
            sprintf(text,"[Event] Job %u stopped on Worker %d and moved back to QUEUED; no checkpoint saved.\n",id,worker_id);
        }
        push_event(job->owner,text);
        return;
    }

    // killed to make room for a priority 1 job: back to the queue,not a failed attempt
    if(done->was_preempted==1 && job->cancel_requested==0 && done->was_cancelled==0){
        job->assigned_worker_id=0;
        job->fail_reason[0]='\0';
        job->exit_code=-1;
        job->queue_enter_time=time(NULL);
        job->state=JOB_QUEUED;
        queue_requeue(id);
        pthread_mutex_unlock(&job_table_lock);
        log_line("SCHEDULER","Job %u RUNNING -> QUEUED (preempted for Job %u)",id,job->held_for);
        sprintf(text,"[Event] Job %u was preempted by Job %u and moved back to QUEUED.\n",id,job->held_for);
        push_event(job->owner,text);
        return;
    }
    if(job->cancel_requested==1 || done->was_cancelled==1){
        if(job->cancelled_by[0]=='\0'){
            strcpy(job->cancelled_by,job->owner);
        }
<<<<<<< Updated upstream
        job_table_update_state(id,JOB_CANCELLED);
        // RUNNING -> CANCELLED was already logged when the kill went out
        log_line("SCHEDULER","Job %u stopped on Worker %d (cancelled by %s)",id,worker_id,job->cancelled_by);
=======
        job->state=JOB_CANCELLED;
        pthread_mutex_unlock(&job_table_lock);
        log_line("SCHEDULER","Job %u RUNNING -> CANCELLED (requested by %s)",id,job->cancelled_by);
>>>>>>> Stashed changes
        sprintf(text,"[Event] Job %u RUNNING -> CANCELLED (requested by %s).\n",id,job->cancelled_by);
    }
    else if(done->exit_code==0 && done->term_signal==0 && done->timed_out==0){
        job->fail_reason[0]='\0';
        job->state=JOB_COMPLETED;
        pthread_mutex_unlock(&job_table_lock);
        log_line("SCHEDULER","Job %u RUNNING -> COMPLETED",id);
        sprintf(text,"[Event] Job %u COMPLETED (exit code 0)\n",id);
    }
    else{
        job->state=JOB_FAILED;
        pthread_mutex_unlock(&job_table_lock);
        log_line("SCHEDULER","Job %u RUNNING -> FAILED (%s)",id,job->fail_reason);
        sprintf(text,"[Event] Job %u FAILED. Reason: %s\n",id,job->fail_reason);
    }
    push_event(job->owner,text);
    checkpoint_store_free(id); // the job is over,its checkpoint bytes aren't needed

    // jobs waiting on this one move on,or get cancelled if it didn't complete
    if(job->state==JOB_COMPLETED){
        dependency_on_job_completed(id);
    }
    else{
        dependency_on_job_failed_or_cancelled(id);
    }

    // tell logs -f clients the output is over
    pthread_mutex_lock(&clients_lock);
    send_to_followers(done->job_id,"",0,1);
    pthread_mutex_unlock(&clients_lock);
}

// one thread per worker or client,reads messages until the other side closes
void *handle_connection(void *arg){
    int fd=*(int *)arg;
    free(arg);

    int worker_id=0;
    struct msg_header hdr;
    void *payload;
    while(recv_packet(fd,&hdr,&payload)==0){
        if(hdr.type==MSG_WORKER_REGISTER){
            worker_id=handle_worker_register(fd,payload,hdr.payload_len);
            run_scheduling_pass(scheduler_algo);
        }
        else if(hdr.type==MSG_CLIENT_LOGIN){
            handle_client_login(fd,payload,hdr.payload_len);
        }
        else if(hdr.type==MSG_JOB_SUBMIT){
            handle_job_submit(fd,payload,hdr.payload_len);
            run_scheduling_pass(scheduler_algo);
        }
        else if(hdr.type==MSG_NODES_REQ){
            handle_nodes(fd);
        }
        else if(hdr.type==MSG_STATUS_REQ){
            handle_status(fd,payload,hdr.payload_len);
        }
        else if(hdr.type==MSG_LOGS_REQ){
            handle_logs(fd,payload,hdr.payload_len);
        }
        else if(hdr.type==MSG_LOG_CHUNK){
            handle_log_chunk(payload,hdr.payload_len);
        }
        else if(hdr.type==MSG_JOB_COMPLETE){
            handle_job_complete(worker_id,payload,hdr.payload_len);
            run_scheduling_pass(scheduler_algo);
        }
        else if(hdr.type==MSG_HEARTBEAT){
            handle_heartbeat(worker_id,payload,hdr.payload_len);
            run_scheduling_pass(scheduler_algo);
        }
        else if(hdr.type==MSG_DRAIN){
            worker_set_draining(worker_id);
        }
        else if(hdr.type==MSG_CANCEL){
            handle_cancel(fd,payload,hdr.payload_len);
        }
        else if(hdr.type==MSG_CACHE_EVICT_NOTIFY && hdr.payload_len>=sizeof(struct cache_evict_payload)){
            struct cache_evict_payload *evict=payload;
            cache_tracker_remove_sha(worker_id,evict->sha256_hex);
        }
        else if(hdr.type==MSG_CACHE_REPORT){
            handle_cache_missing(worker_id,payload,hdr.payload_len);
        }
        else if(hdr.type==MSG_CRON_LIST){
            handle_crons(fd);
        }
        else if(hdr.type==MSG_CRON_CANCEL){
            handle_cancel_cron(fd,payload,hdr.payload_len);
        }
        else if(hdr.type==MSG_MIGRATE){
            handle_migrate(fd,payload,hdr.payload_len);
        }
        else if(hdr.type==MSG_CHECKPOINT){
            handle_checkpoint(worker_id,payload,hdr.payload_len);
        }
        free(payload);
    }

    // a worker that left can't get jobs anymore
    if(worker_id!=0){
        int lost=worker_mark_disconnected(worker_id);
        if(lost==1){
            char text[100];
            sprintf(text,"[Event] WARNING: Worker %d DEAD.\n",worker_id);
            warn_worker_jobs(worker_id,text);
            rescue_dead_worker_jobs(worker_id);
        }
    }
    if(worker_id!=0){
        cache_tracker_clear_worker(worker_id);
    }
    remove_client(fd);
    close(fd);
    return NULL;
}

// runs the pass every second too,so no waiting job gets missed
void *tick_thread(void *arg){
    while(1){
        run_scheduling_pass(scheduler_algo);
        sleep(1);
    }
    return arg;
}

int main(int argc,char *argv[]){
    if(parse_args(argc,argv)==-1){
        printf("Usage: ./scheduler <port> <FIFO|PRIORITY> [-discovery-port <port>]\n");
        return 1;
    }

    // a client leaving mid-send should not kill the scheduler
    signal(SIGPIPE,SIG_IGN);
    worker_table_init();
    cache_tracker_init();
    dependency_mgr_init();
    cron_manager_init();
    checkpoint_store_init();
    start_heartbeat_monitor();

    int listen_fd=open_listen_socket(tcp_port);
    if(listen_fd==-1){
        printf("Could not listen on port %d\n",tcp_port);
        return 1;
    }

    // which algorithm we run,for the start log
    char *algo_name="FIFO";
    if(scheduler_algo==ALGO_PRIORITY){
        algo_name="PRIORITY";
    }
    log_line("SCHEDULER","Started on port %d. Algorithm: %s",tcp_port,algo_name);

    // answers workers and clients looking for us on UDP
    if(start_udp_responder_thread(discovery_port,tcp_port)==-1){
        log_line("SCHEDULER","Could not start discovery on UDP port %d",discovery_port);
    }
    else{
        log_line("SCHEDULER","Discovery responder listening on UDP port %d.",discovery_port);
    }
    log_line("SCHEDULER","Listening for incoming connections...");

    pthread_t tick;
    pthread_create(&tick,NULL,tick_thread,NULL);

    while(1){
        int fd=accept(listen_fd,NULL,NULL);
        if(fd==-1){
            continue;
        }
        struct timeval tv={3,0}; // a send that can't move for 3 s fails,instead of waiting on a stuck peer forever
        setsockopt(fd,SOL_SOCKET,SO_SNDTIMEO,&tv,sizeof(tv));
        int *fd_copy=malloc(sizeof(int));
        *fd_copy=fd;
        pthread_t thread;
        pthread_create(&thread,NULL,handle_connection,fd_copy);
        pthread_detach(thread);
    }
    return 0;
}
