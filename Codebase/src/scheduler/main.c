#include <pthread.h>
#include <signal.h>
#include <sys/socket.h>
#include <netinet/in.h>
#include "common.h"
#include "protocol.h"
#include "job.h"
#include "worker_info.h"

// filled in from the command line
int tcp_port=0;
int discovery_port=DEFAULT_DISCOVERY_PORT;
sched_algo_t scheduler_algo=ALGO_FIFO;

// from queue.c
int job_copy_log(unsigned int job_id,char *out);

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

// true if the port is a number from 1 to 65535
int valid_port(int port){
    if(port>=1 && port<=65535){
        return 1;
    }
    return 0;
}

// reads ./scheduler <port> <FIFO|PRIORITY> [-discovery-port <port>],0 if ok,-1 if not
int parse_args(int argc,char *argv[]){
    if(argc!=3 && argc!=5){
        return -1;
    }

    tcp_port=atoi(argv[1]);
    if(!valid_port(tcp_port)){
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
        if(!valid_port(discovery_port)){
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

    struct sockaddr_in addr;
    memset(&addr,0,sizeof(addr));
    addr.sin_family=AF_INET;
    addr.sin_addr.s_addr=htonl(INADDR_ANY);
    addr.sin_port=htons(port);

    if(bind(fd,(struct sockaddr *)&addr,sizeof(addr))==-1){
        close(fd);
        return -1;
    }
    if(listen(fd,64)==-1){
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
    return worker_id;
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

// saves a new job,queues it and tells the client its id
void handle_job_submit(int fd,void *payload,uint32_t len){
    if(len<sizeof(struct job_submit_payload)){
        return;
    }
    struct job_submit_payload *req=payload;

    // fill a new job from the request
    job_t job;
    memset(&job,0,sizeof(job));
    find_username(fd,job.owner);
    strncpy(job.binary_path,req->binary_path,255);
    job.req_cores=req->cores;
    job.req_ram_mb=req->ram_mb;
    job.req_gpus=req->gpus;
    job.time_limit_sec=req->time_sec;
    job.base_prio=req->prio;
    job.state=JOB_QUEUED;
    job.queue_enter_time=time(NULL);

    // save it to get an id,then put it in the queue
    job_t *new_job=job_table_register(&job);
    int id=new_job->job_id;
    struct submit_ack_payload ack;
    if(queue_push(id)==0){
        ack.status=0;
        ack.job_id=id;
        log_line("SCHEDULER","Job %d SUBMITTED by %s",id,job.owner);
    }
    else{
        ack.status=QUEUE_FULL;
        ack.job_id=0;
        job_table_update_state(id,JOB_FAILED);
    }
    send_packet(fd,MSG_JOB_SUBMIT_ACK,&ack,sizeof(ack));
}

// sends the worker table text for the nodes command
void handle_nodes(int fd){
    char table[8192];
    worker_format_nodes_table(table,sizeof(table));
    send_packet(fd,MSG_NODES_RESP,table,strlen(table)+1);
}

// sends the job's state,worker and exit code,found is 0 if there is no such job
void handle_status(int fd,void *payload,uint32_t len){
    if(len<sizeof(struct status_req_payload)){
        return;
    }
    struct status_req_payload *req=payload;

    struct status_resp_payload resp;
    memset(&resp,0,sizeof(resp));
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

// a job ended on a worker,saves how it ended and frees the worker's resources
void handle_job_complete(void *payload,uint32_t len){
    if(len<sizeof(struct job_complete_payload)){
        return;
    }
    struct job_complete_payload *done=payload;
    job_t *job=job_table_lookup(done->job_id);
    if(job==NULL){
        return;
    }

    char text[128];
    job->exit_code=done->exit_code;
    if(done->exit_code==0 && done->term_signal==0 && done->timed_out==0){
        job_table_update_state(done->job_id,JOB_COMPLETED);
        snprintf(text,sizeof(text),"[Event] Job %d COMPLETED (exit code %d)\n",done->job_id,done->exit_code);
    }
    else{
        job_table_update_state(done->job_id,JOB_FAILED);
        snprintf(text,sizeof(text),"[Event] Job %d FAILED (exit code %d)\n",done->job_id,done->exit_code);
    }
    worker_release_resources(job->assigned_worker_id,job->req_cores,job->req_ram_mb,job->req_gpus);
    push_event(job->owner,text);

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
            handle_job_complete(payload,hdr.payload_len);
            run_scheduling_pass(scheduler_algo);
        }
        free(payload);
    }

    // a worker that left can't get jobs anymore
    if(worker_id!=0){
        worker_mark_disconnected(worker_id);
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
        int *fd_copy=malloc(sizeof(int));
        *fd_copy=fd;
        pthread_t thread;
        pthread_create(&thread,NULL,handle_connection,fd_copy);
        pthread_detach(thread);
    }
    return 0;
}
