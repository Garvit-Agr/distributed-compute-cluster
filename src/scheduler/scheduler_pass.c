#include <pthread.h>
#include "common.h"
#include "protocol.h"
#include "job.h"
#include "worker_info.h"
#include "worker_ops.h"

// only one pass runs at a time,so a job never gets two workers
pthread_mutex_t pass_lock=PTHREAD_MUTEX_INITIALIZER;

// status reads job fields under this same lock
extern pthread_mutex_t job_table_lock;

// from worker_table.c
int worker_total_cores(void);
int worker_get_alive(int worker_id,struct worker_node *out);

// from queue.c
int record_quota_skip(job_t *job,unsigned int favored);

// cores held by this user's RUNNING jobs
int user_cores(const char *owner){
    int cores=0;
    unsigned int id=1;
    job_t *job=job_table_lookup(id);
    while(job!=NULL){
        if(job->state==JOB_RUNNING && strcmp(job->owner,owner)==0){
            cores=cores+job->req_cores;
        }
        id++;
        job=job_table_lookup(id);
    }
    return cores;
}

// a QUEUED job of another user who isn't over half the cores,0 if none
unsigned int other_user_job(unsigned int *ids,int count,const char *owner,int total){
    for(int i=0;i<count;i++){
        job_t *job=job_table_lookup(ids[i]);
        if(job->state==JOB_QUEUED && strcmp(job->owner,owner)!=0 && user_cores(job->owner)*2<=total){
            return job->job_id;
        }
    }
    return 0;
}

static void send_checkpoint(job_t *job,int worker_id);

// finish a failed dispatch through the same path as a worker's failed job
static int fail_assignment(job_t *job,int worker_id,const char *reason){
    struct job_complete_payload done={.job_id=job->job_id,.exit_code=-1};
    snprintf(done.reason,sizeof(done.reason),"%s",reason);
    handle_job_complete(worker_id,&done,sizeof(done));
    return -1;
}

// reuse the file hasher on a private snapshot of the transfer bytes
static void hash_assignment(const char *bin,uint32_t size,char *sha){
    char path[]="/tmp/osn_dispatch_XXXXXX";
    int fd=mkstemp(path);
    if(fd<0){
        return;
    }
    FILE *file=fdopen(fd,"wb");
    if(file!=NULL){
        size_t written=fwrite(bin,1,size,file);
        if(fclose(file)==0 && written==size){
            compute_file_sha256(path,sha);
        }
    }
    else{
        close(fd);
    }
    unlink(path);
}

// hash the same bytes we will send, even if the file changed while queued
static char *prepare_assignment(job_t *job,struct job_assign_payload *head){
    head->job_id=job->job_id;
    head->preemptible=job->preemptible;
    strcpy(head->binary_name,job->binary_path);
    head->ram_mb=job->req_ram_mb;
    head->time_sec=job->time_limit_sec;
    head->is_path_cmd=1;

    char *bin=NULL;
    uint32_t size=0;
    if(!is_path_command(job->binary_path) &&
       read_binary_file(job->binary_path,&bin,&size)==0 &&
       size>0 && size<=UINT32_MAX-sizeof(*head)){
        head->is_path_cmd=0;
        head->binary_size=size;
        hash_assignment(bin,size,head->sha256_hex);
        return bin;
    }
    free(bin);
    return NULL;
}

// the binary bytes go right after the header unless the worker has them
static int send_prepared_assignment(job_t *job,int worker_id,struct job_assign_payload head,
                           const char *bin,int restore_checkpoint){
    if(restore_checkpoint && cache_tracker_has_sha(worker_id,head.sha256_hex)){
        head.is_cached=1;
        head.binary_size=0;
    }
    uint32_t size=head.binary_size;
    char *packet=malloc(sizeof(head)+size);
    if(packet==NULL){
        return fail_assignment(job,worker_id,"Could not allocate the job assignment");
    }
    memcpy(packet,&head,sizeof(head));
    if(size>0){
        memcpy(packet+sizeof(head),bin,size);
    }
    if(restore_checkpoint){
        send_checkpoint(job,worker_id);
    }
    int sent=worker_send(worker_id,MSG_JOB_ASSIGN,packet,sizeof(head)+size);
    free(packet);
    if(sent<0){
        return -1; // a disconnected worker's jobs are requeued by worker rescue
    }
    if(head.is_cached){
        log_line("SCHEDULER","Job %u: %s already cached (sha %.8s...) on Worker %d, not sending",job->job_id,job->binary_path,head.sha256_hex,worker_id);
    }
    else if(size>0){
        log_line("SCHEDULER","Job %u: sent %s (%u bytes, sha %.8s...) -> Worker %d",job->job_id,job->binary_path,size,head.sha256_hex,worker_id);
        cache_tracker_add_sha(worker_id,head.sha256_hex);
    }
    return 0;
}

int send_job_assign(job_t *job,int worker_id,int restore_checkpoint){
    struct job_assign_payload head={0};
    char *bin=prepare_assignment(job,&head);
    int result=send_prepared_assignment(job,worker_id,head,bin,restore_checkpoint);
    free(bin);
    return result;
}

// sends the job's latest checkpoint to its new worker,nothing if it has none
static void send_checkpoint(job_t *job,int worker_id){
    void *data=NULL;
    uint32_t len=0;
    int num=0;
    if(checkpoint_store_get(job->job_id,&data,&len,&num)==0){
        return;
    }
    struct checkpoint_payload head={0};
    head.job_id=job->job_id;
    head.ckpt_num=num;
    head.data_len=len;

    // header first,then the state file bytes
    char *packet=malloc(sizeof(head)+len);
    memcpy(packet,&head,sizeof(head));
    memcpy(packet+sizeof(head),data,len);
    worker_send(worker_id,MSG_CHECKPOINT_RESTORE,packet,sizeof(head)+len);
    log_line("SCHEDULER","Job %u: sent checkpoint #%d (%u bytes) -> Worker %d",job->job_id,num,len,worker_id);
    free(packet);
    free(data);
}

// priority after aging,goes 1 better every AGING_INTERVAL_SEC queued,never below 1
int effective_priority(job_t *job,time_t now){
    int waited=(now-job->queue_enter_time)/AGING_INTERVAL_SEC;
    int prio=job->base_prio-waited;
    if(prio<1){
        prio=1;
    }
    return prio;
}

// fills out with queued job ids in the order the pass tries them,returns the count
int order_queued_jobs(sched_algo_t algo,unsigned int *out,int max){
    int count=queue_snapshot(out,max);
    if(algo==ALGO_FIFO){
        return count;
    }
    time_t now=time(NULL);
    for(int i=0;i<count;i++){
        job_t *job=job_table_lookup(out[i]);
        pthread_mutex_lock(&job_table_lock);
        int previous=job->effective_prio;
        int priority=effective_priority(job,now);
        long waited=(long)(now-job->queue_enter_time);
        job->effective_prio=priority;
        pthread_mutex_unlock(&job_table_lock);
        if(priority<previous){
            log_line("SCHEDULER","Job %u aged: priority %d -> %d (waited %lds)",out[i],previous,priority,waited);
        }
    }
    for(int i=1;i<count;i++){
        unsigned int id=out[i];
        int prio=effective_priority(job_table_lookup(id),now);
        int j=i;
        while(j > 0 && effective_priority(job_table_lookup(out[j-1]),now) > prio){
            out[j]=out[j-1];
            j--;
        }
        out[j]=id;
    }
    return count;
}

// 1 if job a should be killed before job b: lower priority first,then the newer one
int kill_first(job_t *a,job_t *b){
    if(a->base_prio>b->base_prio){
        return 1;
    }
    if(a->base_prio==b->base_prio && a->job_id>b->job_id){
        return 1;
    }
    return 0;
}

// lists preemptible jobs on one worker in kill order,returns how many must die to fit p1 (0 if it can't fit)
int pick_victims(job_t *p1,int worker_id,job_t **victims){
    struct worker_node w;
    if(worker_get_alive(worker_id,&w)!=0){
        return 0;
    }
    int n=0;
    unsigned int id=1;
    job_t *job=job_table_lookup(id);
    while(job!=NULL){
        if(job->state==JOB_RUNNING && (int)job->assigned_worker_id==worker_id && job->preemptible==1 && job->base_prio>1 && job->held_for==0 &&
           job->cancel_requested==0 && job->migrate_requested==0 && n<64){
            int j=n;
            while(j>0 && kill_first(job,victims[j-1])==1){
                victims[j]=victims[j-1];
                j--;
            }
            victims[j]=job;
            n++;
        }
        id++;
        job=job_table_lookup(id);
    }

    // take victims in that order until there is enough room
    int cores=w.free_cores;
    int ram=w.free_ram_mb;
    int gpus=w.free_gpus;
    for(int i=0;i<n;i++){
        cores=cores+victims[i]->req_cores;
        ram=ram+victims[i]->req_ram_mb;
        gpus=gpus+victims[i]->req_gpus;
        if(cores>=(int)p1->req_cores && ram>=(int)p1->req_ram_mb && gpus>=(int)p1->req_gpus){
            return i+1;
        }
    }
    return 0;
}

// a priority 1 job found no worker: kill just enough preemptible jobs on one worker to make room
int try_preempt(job_t *p1){
    // kills for this job are already on their way,wait for them instead of killing more
    unsigned int id=1;
    job_t *job=job_table_lookup(id);
    while(job!=NULL){
        if(job->state==JOB_RUNNING && job->held_for==p1->job_id){
            return 1;
        }
        id++;
        job=job_table_lookup(id);
    }

    // try the worker of each running preemptible job
    job_t *victims[64];
    id=1;
    job=job_table_lookup(id);
    while(job!=NULL){
        if(job->state==JOB_RUNNING && job->preemptible==1){
            int worker_id=job->assigned_worker_id;
            int n=pick_victims(p1,worker_id,victims);
            if(n>0){
                int sent=0;
                for(int i=0;i<n;i++){
                    struct cancel_payload kill={0};
                    kill.job_id=victims[i]->job_id;
                    pthread_mutex_lock(&job_table_lock);
                    victims[i]->held_for=p1->job_id;
                    pthread_mutex_unlock(&job_table_lock);
                    if(worker_send(worker_id,MSG_PREEMPT_KILL,&kill,sizeof(kill))==0){
                        sent=1;
                        log_line("SCHEDULER","Job %u preempted for Job %u (kill sent to Worker %d)",victims[i]->job_id,p1->job_id,worker_id);
                    }
                    else{
                        pthread_mutex_lock(&job_table_lock);
                        victims[i]->held_for=0;
                        pthread_mutex_unlock(&job_table_lock);
                    }
                }
                return sent;
            }
        }
        id++;
        job=job_table_lookup(id);
    }
    return 0;
}

// goes over the queue in order and gives each job a worker with room for it
void run_scheduling_pass(sched_algo_t algo){
    if(pthread_mutex_trylock(&pass_lock)!=0){
        return; // a pass is already running,the 1 s tick tries again
    }
    unsigned int ids[MAX_QUEUE_SIZE];
    int count=order_queued_jobs(algo,ids,MAX_QUEUE_SIZE);
    int total=worker_total_cores();

    for(int i=0;i<count;i++){
        job_t *job=job_table_lookup(ids[i]);
        struct worker_node worker;
        struct worker_node other;

        // a preempted job waits until the priority 1 job that took its place has started
        if(job->held_for!=0){
            job_t *p1=job_table_lookup(job->held_for);
            if(p1!=NULL && p1->state==JOB_QUEUED){
                continue;
            }
            pthread_mutex_lock(&job_table_lock);
            job->held_for=0;
            pthread_mutex_unlock(&job_table_lock);
        }

        // fair share: a user holding more than half the cores waits while another user is waiting
        if(user_cores(job->owner)*2>total){
            unsigned int favored=other_user_job(ids,count,job->owner,total);
            if(favored!=0){
                if(record_quota_skip(job,favored)){
                    job_t *f=job_table_lookup(favored);
                    log_line("SCHEDULER","Skipping Job %u (user %s, quota exceeded) in favor of Job %u (user %s)",job->job_id,job->owner,favored,f->owner);
                }
                continue;
            }
        }

        record_quota_skip(job,0);

        // match and choose: the least busy worker with room (not the one it migrated off),then reserve its resources
        int fits=worker_choose_best_ex(job->req_cores,job->req_ram_mb,job->req_gpus,NULL,job->migrated_from,&worker,&other);
        struct job_assign_payload head={0};
        char *bin=NULL;
        if(fits>0){
            bin=prepare_assignment(job,&head);
            if(head.sha256_hex[0]!='\0'){
                fits=worker_choose_best_ex(job->req_cores,job->req_ram_mb,job->req_gpus,head.sha256_hex,job->migrated_from,&worker,&other);
            }
        }

        int found=-1;
        if(fits>0){
            found=worker_allocate_resources(worker.worker_id,job->req_cores,job->req_ram_mb,job->req_gpus);
        }

        if(found==0){
            // choose: the job leaves the queue and runs on this worker
            queue_remove(job->job_id);
            pthread_mutex_lock(&job_table_lock);
            job->assigned_worker_id=worker.worker_id;
            job->state=JOB_RUNNING;
            job->exit_code=-1;
            job->migrated_from=0; // it has a new worker,nothing to skip next time
            job->migrate_requested=0;
            pthread_mutex_unlock(&job_table_lock);
            // log why this worker,before sending (sending marks the binary as cached)
            unsigned int id=job->job_id;
            int w=worker.worker_id;
            if(fits==1){
                log_line("SCHEDULER","Job %u -> Worker %d (only qualifying worker)",id,w);
            }
            else if(worker.running_jobs_count==0 && other.running_jobs_count>0){
                log_line("SCHEDULER","Job %u -> Worker %d (chosen over %d: idle vs busy)",id,w,other.worker_id);
            }
            else if(cache_tracker_has_sha(w,head.sha256_hex)==1 && cache_tracker_has_sha(other.worker_id,head.sha256_hex)==0){
                const char *group="both busy";
                if(worker.running_jobs_count==0){
                    group="both idle";
                }
                log_line("SCHEDULER","Job %u -> Worker %d (chosen over %d: binary cached vs not cached, %s)",id,w,other.worker_id,group);
            }
            else if(worker.cpu_load_pct<other.cpu_load_pct){
                log_line("SCHEDULER","Job %u -> Worker %d (chosen over %d: CPU %.0f%% vs %.0f%%)",id,w,other.worker_id,worker.cpu_load_pct,other.cpu_load_pct);
            }
            else{
                log_line("SCHEDULER","Job %u -> Worker %d (chosen over %d: %d vs %d running jobs)",id,w,other.worker_id,worker.running_jobs_count,other.running_jobs_count);
            }

            int sent=send_prepared_assignment(job,w,head,bin,1);
            free(bin);
            if(sent<0){
                continue;
            }

            // tell the owner it started,a retried job also shows its attempt
            char msg[100];
            if(job->retry_count>0){
                sprintf(msg,"[Event] Job %u (attempt %u) RUNNING on Worker %d.\n",id,job->retry_count+1,w);
            }
            else{
                sprintf(msg,"[Event] Job %u RUNNING on Worker %d.\n",id,w);
            }
            push_event(job->owner,msg);
        }
        else{
            // no match: a priority 1 job may preempt,and FIFO waits until the head fits
            free(bin);
            if((job->base_prio==1 && try_preempt(job)) || algo==ALGO_FIFO){
                break;
            }
        }
    }
    pthread_mutex_unlock(&pass_lock);
}
