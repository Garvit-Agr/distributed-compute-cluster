#include <pthread.h>
#include "common.h"
#include "protocol.h"
#include "job.h"
#include "worker_info.h"

// from queue.c
extern job_t **job_table;
extern unsigned int job_count;
extern pthread_mutex_t job_table_lock;

// from scheduler_pass.c,held while a pass hands out jobs
extern pthread_mutex_t pass_lock;

// logs reply,is_eof followed by the output bytes
struct logs_reply {
    struct logs_resp_payload head;
    char data[LOG_BUFFER_SIZE];
};

// logged in clients,so [Event] lines reach the right user
#define MAX_CLIENTS 64
struct client_session {
    int fd;
    char username[32];
    int follow_job; // job this client runs logs -f on,0 if none
};
struct client_session clients[MAX_CLIENTS];
int client_count=0;
pthread_mutex_t clients_lock=PTHREAD_MUTEX_INITIALIZER;

// sends output to clients following this job,caller holds clients_lock. the last packet carries the job id so the client can print the footer
void send_to_followers(int job_id,const char *data,int len,int is_eof){
    static struct logs_reply reply; // 64 KB,static so it's not on the thread's stack,clients_lock keeps it to one thread at a time
    reply.head.is_eof=is_eof==1 ? job_id : 0;
    memcpy(reply.data,data,len);
    for(int i=0;i<client_count;i++){
        if(clients[i].follow_job==job_id){
            send_packet(clients[i].fd,MSG_LOGS_RESP,&reply,sizeof(reply.head)+len);
            if(is_eof==1){
                clients[i].follow_job=0;
            }
        }
    }
}

// remembers which user is on this socket and sends the ack
void handle_client_login(int fd,void *payload,uint32_t len){
    if(len<sizeof(struct login_payload)){
        return;
    }
    struct login_payload *login=payload;
    login->username[31]='\0';

    int saved=0;
    pthread_mutex_lock(&clients_lock);
    if(client_count<MAX_CLIENTS){
        clients[client_count].fd=fd;
        strcpy(clients[client_count].username,login->username);
        clients[client_count].follow_job=0;
        client_count++;
        saved=1;
    }
    pthread_mutex_unlock(&clients_lock);
    send_packet(fd,MSG_CLIENT_LOGIN_ACK,NULL,0);

    // logged after the lock is let go
    if(saved) log_line("SCHEDULER","Client '%s' logged in",login->username);
    else log_line("SCHEDULER","Client '%s' logged in,but the client table is full so it gets no events",login->username);
}

// forgets the client on this socket,the last one moves into its place
void remove_client(int fd){
    char name[32]="";
    pthread_mutex_lock(&clients_lock);
    for(int i=0;i<client_count;i++){
        if(clients[i].fd==fd){
            strcpy(name,clients[i].username);
            clients[i]=clients[client_count-1];
            client_count--;
            break;
        }
    }
    pthread_mutex_unlock(&clients_lock);
    
    // workers are never in this list,so only clients get this line
    if(name[0]!='\0') log_line("SCHEDULER","Client '%s' disconnected",name);
}

// copies the username logged in on this socket,empty if none
void find_username(int fd,char *out){
    out[0]='\0';
    pthread_mutex_lock(&clients_lock);
    for(int i=0;i<client_count;i++){
        if(clients[i].fd==fd){
            strcpy(out,clients[i].username);
            break;
        }
    }
    pthread_mutex_unlock(&clients_lock);
}

// sends the job's state,worker,exit code and live numbers,found is 0 if there is no such job
void handle_status(int fd,void *payload,uint32_t len){
    if(len<sizeof(struct status_req_payload)){
        return;
    }
    struct status_req_payload *req=payload;

    struct status_resp_payload resp={0};
    resp.job_id=req->job_id;

    // copy under the lock,heartbeats update the live numbers from another thread
    pthread_mutex_lock(&job_table_lock);
    if(req->job_id >= 1 && (unsigned int)req->job_id <= job_count){
        job_t *job=job_table[req->job_id-1];
        resp.found=1;
        resp.state=job->state;
        resp.assigned_worker_id=job->assigned_worker_id;
        resp.exit_code=job->exit_code;
        strcpy(resp.owner,job->owner);
        resp.retry_count=job->retry_count;
        resp.ram_limit_mb=job->req_ram_mb;
        resp.cur_ram_mb=job->cur_ram_mb;
        resp.peak_ram_mb=job->peak_ram_mb;
        resp.page_faults=job->page_faults;
        resp.cpu_time_ms=job->cpu_time_ms;
        strcpy(resp.fail_reason,job->fail_reason);
    }
    pthread_mutex_unlock(&job_table_lock);
    if(resp.found==1){
        // 0,0,-1 when there's no checkpoint,the client leaves the line out then
        checkpoint_store_meta(resp.job_id,&resp.ckpt_num,&resp.ckpt_size,&resp.ckpt_age_sec);
    }
    send_packet(fd,MSG_STATUS_RESP,&resp,sizeof(resp));
}

// sends the job's saved output,with -f the client keeps getting output until the job ends
void handle_logs(int fd,void *payload,uint32_t len){
    if(len<sizeof(struct logs_req_payload)){
        return;
    }
    struct logs_req_payload *req=payload;

    static struct logs_reply reply; // 64 KB,static so it's not on the thread's stack,only used under clients_lock
    reply.head.is_eof=req->follow==1 ? req->job_id : -1; // job id = footer after it,-1 = plain logs,0 = more is coming
    pthread_mutex_lock(&clients_lock);
    job_t *job=job_table_lookup(req->job_id);
    pthread_mutex_lock(&job_table_lock); // other threads change the state,read it under the lock
    int ended=job==NULL || job->state==JOB_COMPLETED || job->state==JOB_FAILED || job->state==JOB_CANCELLED || job->state==JOB_FAILED_PERMANENT;
    pthread_mutex_unlock(&job_table_lock);
    // -f on a job that hasn't ended (waiting,queued,running or lost on its way back),this client keeps getting its output
    int follow=req->follow==1 && !ended;
    if(follow){
        reply.head.is_eof=0;
    }
    for(int i=0;i<client_count;i++){
        if(clients[i].fd==fd){
            clients[i].follow_job=follow ? req->job_id : 0; // any new logs ends an older follow
            if(follow){
                log_line("SCHEDULER","Client '%s' following Job %d logs",clients[i].username,req->job_id);
            }
        }
    }
    int log_len=job_copy_log(req->job_id,reply.data);
    if(job==NULL){
        reply.head.is_eof=-1;
        log_len=sprintf(reply.data,"[Client] Error: Job %d does not exist.\n",req->job_id);
    }
    send_packet(fd,MSG_LOGS_RESP,&reply,sizeof(reply.head)+log_len);
    pthread_mutex_unlock(&clients_lock);
}

// sends an [Event] line to every client logged in as this user
void push_event(const char *username,const char *text){
    pthread_mutex_lock(&clients_lock);
    for(int i=0;i<client_count;i++){
        if(strcmp(clients[i].username,username)==0){
            send_packet(clients[i].fd,MSG_EVENT_PUSH,text,strlen(text)+1);
        }
    }
    pthread_mutex_unlock(&clients_lock);
}

// cancel <id>: a queued job is cancelled right away,a running one gets a kill sent to its worker
void handle_cancel(int fd,void *payload,uint32_t len){
    if(len<sizeof(struct cancel_payload)) return;
    
    struct cancel_payload *req=payload;
    int id=req->job_id;
    char user[32];
    find_username(fd,user);

    struct cancel_resp_payload resp={0};
    char owner[32];
    char event[200];

    // no pass can be halfway through starting this job while we hold this
    pthread_mutex_lock(&pass_lock);
    pthread_mutex_lock(&job_table_lock);
    job_t *job=NULL;
    if(id >= 1 && (unsigned int)id <= job_count) job=job_table[id-1];

    if(job==NULL){
        pthread_mutex_unlock(&job_table_lock);
        pthread_mutex_unlock(&pass_lock);
        snprintf(resp.message,sizeof(resp.message),"Job %d does not exist",id);
    }
    else if(job->state==JOB_QUEUED || job->state==JOB_WAITING){
        const char *from=job->state==JOB_QUEUED ? "QUEUED" : "WAITING";
        queue_remove(id); // -1 just means it wasn't in the queue,a waiting job isn't
        job->state=JOB_CANCELLED;
        strcpy(job->cancelled_by,user);
        strcpy(owner,job->owner);
        pthread_mutex_unlock(&job_table_lock);
        pthread_mutex_unlock(&pass_lock);

        log_line("SCHEDULER","Job %d %s -> CANCELLED (requested by %s)",id,from,user);
        snprintf(event,sizeof(event),"[Event] Job %d %s -> CANCELLED (requested by %s).\n",id,from,user);
        push_event(owner,event);
        checkpoint_store_free(id); // a requeued job can still hold bytes from a migrate or preempt
        dependency_on_job_failed_or_cancelled(id); // jobs waiting on it get cancelled too,needs both locks let go first
        resp.ok=1;
        snprintf(resp.message,sizeof(resp.message),"Job %d cancelled",id);
    }
    else if((job->state==JOB_RUNNING || job->state==JOB_LOST) && job->cancel_requested==0){
        // the worker kills it,the job turns CANCELLED and frees its resources when MSG_JOB_COMPLETE comes back
        job->cancel_requested=1;
        strcpy(job->cancelled_by,user);
        int worker_id=job->assigned_worker_id;
        pthread_mutex_unlock(&job_table_lock);

        struct cancel_payload kill={0};
        kill.job_id=id;
        int sent=worker_send(worker_id,MSG_CANCEL,&kill,sizeof(kill)); // -1 if that worker is gone,its rescue sees cancel_requested instead
        pthread_mutex_unlock(&pass_lock);

        if(sent<0) log_line("SCHEDULER","Job %d cancel requested by %s,worker %d unreachable",id,user,worker_id);
        else log_line("SCHEDULER","Job %d RUNNING -> CANCELLED (kill sent, requested by %s)",id,user); // the spec's line,the state itself changes once the worker reports back

        resp.ok=1;
        snprintf(resp.message,sizeof(resp.message),"Cancel sent for job %d",id);
    }
    else if(job->state==JOB_RUNNING || job->state==JOB_LOST){
        pthread_mutex_unlock(&job_table_lock);
        pthread_mutex_unlock(&pass_lock);
        snprintf(resp.message,sizeof(resp.message),"Job %d is already being cancelled",id);
    }
    else{
        pthread_mutex_unlock(&job_table_lock);
        pthread_mutex_unlock(&pass_lock);
        snprintf(resp.message,sizeof(resp.message),"Job %d already finished",id);
    }
    send_packet(fd,MSG_CANCEL_RESP,&resp,sizeof(resp));
}

// crons: sends every active template,from every user
void handle_crons(int fd){
    struct cron_list_resp_payload resp; // about 11 KB,fine on a thread's 512 KB stack
    cron_get_list(&resp); // zeroes it and fills it under cron_lock
    send_packet(fd,MSG_CRON_LIST_RESP,&resp,sizeof(resp));
}

// cancel-cron <id>: only its owner can stop it,copies already made are left alone
void handle_cancel_cron(int fd,void *payload,uint32_t len){
    if(len<sizeof(struct cron_cancel_req_payload)) return;

    struct cron_cancel_req_payload *req=payload;
    int id=req->cron_id;
    char user[32];
    find_username(fd,user);

    struct cron_cancel_resp_payload resp={0}; // ok stays 0 unless it worked
    int rc=cron_cancel_template(id,user);
    if(rc==0){
        resp.ok=1;
        snprintf(resp.message,sizeof(resp.message),"Cron %d cancelled",id);
    }
    else if(rc==-2){
        snprintf(resp.message,sizeof(resp.message),"Permission denied: cron %d belongs to another user",id);
    }
    else{
        snprintf(resp.message,sizeof(resp.message),"Cron %d does not exist or is already cancelled",id);
    }
    send_packet(fd,MSG_CRON_CANCEL_RESP,&resp,sizeof(resp));
}

// migrate <id>: stops a running job on its worker so it goes back to QUEUED and resumes from its checkpoint elsewhere
void handle_migrate(int fd,void *payload,uint32_t len){
    struct migrate_resp_payload resp={0}; // worker_id,ckpt_num and the rest of message stay 0 unless set
    if(payload==NULL || len<sizeof(struct migrate_req_payload)){
        snprintf(resp.message,sizeof(resp.message),"Invalid migrate request payload.");
        send_packet(fd,MSG_MIGRATE_RESP,&resp,sizeof(resp));
        return;
    }
    int id=((struct migrate_req_payload *)payload)->job_id;
    char user[32];
    find_username(fd,user);

    // same order as handle_cancel,no pass can be halfway through starting this job
    pthread_mutex_lock(&pass_lock);
    pthread_mutex_lock(&job_table_lock);
    job_t *job=NULL;
    if(id >= 1 && (unsigned int)id <= job_count) job=job_table[id-1];

    const char *why=NULL; // %d gets the id below
    if(job==NULL) why="Job %d does not exist.";
    else if(job->state!=JOB_RUNNING) why="Job %d is not RUNNING (cannot migrate).";
    else if(job->migrate_requested!=0) why="Job %d is already being migrated.";
    else if(job->cancel_requested!=0) why="Job %d is being cancelled.";
    if(why!=NULL){
        pthread_mutex_unlock(&job_table_lock);
        pthread_mutex_unlock(&pass_lock);
        snprintf(resp.message,sizeof(resp.message),why,id);
        send_packet(fd,MSG_MIGRATE_RESP,&resp,sizeof(resp));
        return;
    }

    // the worker stops it,MSG_JOB_COMPLETE with was_migrated puts it back in the queue,skipping this worker once
    job->migrate_requested=1;
    job->migrated_from=job->assigned_worker_id;
    int worker_id=job->assigned_worker_id;
    pthread_mutex_unlock(&job_table_lock);

    struct migrate_req_payload stop={0};
    stop.job_id=id;
    int sent=worker_send(worker_id,MSG_MIGRATE,&stop,sizeof(stop)); // -1 if the worker is gone,its rescue requeues the job anyway
    pthread_mutex_unlock(&pass_lock); // kept till after the send,like handle_cancel

    int num,age;
    uint32_t size;
    checkpoint_store_meta(id,&num,&size,&age); // 0 if the job hasn't checkpointed yet
    if(sent<0) log_line("SCHEDULER","Job %d migration requested by %s,worker %d unreachable",id,user,worker_id);
    else log_line("SCHEDULER","Job %d migration requested by %s (from Worker %d)",id,user,worker_id);

    resp.ok=1;
    resp.worker_id=worker_id;
    resp.ckpt_num=num;
    send_packet(fd,MSG_MIGRATE_RESP,&resp,sizeof(resp));
}
