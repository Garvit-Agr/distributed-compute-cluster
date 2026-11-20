#include <pthread.h>
#include "common.h"
#include "protocol.h"
#include "job.h"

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

// sends output to clients following this job,caller holds clients_lock
void send_to_followers(int job_id,const char *data,int len,int is_eof){
    struct logs_reply reply;
    reply.head.is_eof=is_eof;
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

    pthread_mutex_lock(&clients_lock);
    if(client_count<MAX_CLIENTS){
        clients[client_count].fd=fd;
        strcpy(clients[client_count].username,login->username);
        clients[client_count].follow_job=0;
        client_count++;
    }
    pthread_mutex_unlock(&clients_lock);
    send_packet(fd,MSG_CLIENT_LOGIN_ACK,NULL,0);
}

// forgets the client on this socket,the last one moves into its place
void remove_client(int fd){
    pthread_mutex_lock(&clients_lock);
    for(int i=0;i<client_count;i++){
        if(clients[i].fd==fd){
            clients[i]=clients[client_count-1];
            client_count--;
            break;
        }
    }
    pthread_mutex_unlock(&clients_lock);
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

// sends the job's state,worker and exit code,found is 0 if there is no such job
void handle_status(int fd,void *payload,uint32_t len){
    if(len<sizeof(struct status_req_payload)){
        return;
    }
    struct status_req_payload *req=payload;

    struct status_resp_payload resp={0};
    resp.job_id=req->job_id;
    job_t *job=job_table_lookup(req->job_id);
    if(job!=NULL){
        resp.found=1;
        resp.state=job->state;
        resp.assigned_worker_id=job->assigned_worker_id;
        resp.exit_code=job->exit_code;
        strcpy(resp.owner,job->owner);
    }
    send_packet(fd,MSG_STATUS_RESP,&resp,sizeof(resp));
}

// sends the job's saved output,with -f the client keeps getting output until the job ends
void handle_logs(int fd,void *payload,uint32_t len){
    if(len<sizeof(struct logs_req_payload)){
        return;
    }
    struct logs_req_payload *req=payload;

    struct logs_reply reply;
    reply.head.is_eof=1;
    pthread_mutex_lock(&clients_lock);
    job_t *job=job_table_lookup(req->job_id);
    // -f on a job that hasn't ended,this client keeps getting its output
    if(req->follow==1 && job!=NULL && (job->state==JOB_QUEUED || job->state==JOB_RUNNING)){
        reply.head.is_eof=0;
        for(int i=0;i<client_count;i++){
            if(clients[i].fd==fd){
                clients[i].follow_job=req->job_id;
            }
        }
    }
    int log_len=job_copy_log(req->job_id,reply.data);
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

// stub,the real cancel comes in Milestone 2
void handle_cancel(int fd,void *payload,uint32_t len){
    (void)payload;
    (void)len;
    struct cancel_resp_payload resp={0};
    strcpy(resp.message,"cancel is not ready yet");
    send_packet(fd,MSG_CANCEL_RESP,&resp,sizeof(resp));
}
