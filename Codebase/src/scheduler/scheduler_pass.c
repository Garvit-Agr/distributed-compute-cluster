#include <pthread.h>
#include "common.h"
#include "protocol.h"
#include "job.h"
#include "worker_info.h"

// only one pass runs at a time,so a job never gets two workers
pthread_mutex_t pass_lock=PTHREAD_MUTEX_INITIALIZER;

// from worker_table.c
int worker_total_cores(void);

// last quota skip we logged,so the same pair isn't logged every second
unsigned int last_skipped=0;
unsigned int last_favored=0;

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

// sends the job to its worker,the binary bytes go right after it
void send_job_assign(job_t *job,int worker_id){
    struct job_assign_payload head={0};
    char *bin=NULL;
    uint32_t size=0;

    // PATH commands like ls send no bytes
    head.is_path_cmd=is_path_command(job->binary_path);
    if(head.is_path_cmd==0){
        read_binary_file(job->binary_path,&bin,&size);
    }
    head.job_id=job->job_id;
    strncpy(head.binary_name,job->binary_path,255);
    head.ram_mb=job->req_ram_mb;
    head.time_sec=job->time_limit_sec;
    head.binary_size=size;

    char *packet=malloc(sizeof(head)+size);
    memcpy(packet,&head,sizeof(head));
    if(size>0){
        memcpy(packet+sizeof(head),bin,size);
    }
    worker_send(worker_id,MSG_JOB_ASSIGN,packet,sizeof(head)+size);
    free(packet);
    free(bin);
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

// goes over the queue in order and gives each job a worker with room for it
void run_scheduling_pass(sched_algo_t algo){
    pthread_mutex_lock(&pass_lock);
    unsigned int ids[MAX_QUEUE_SIZE];
    int count=order_queued_jobs(algo,ids,MAX_QUEUE_SIZE);
    int total=worker_total_cores();

    for(int i=0;i<count;i++){
        job_t *job=job_table_lookup(ids[i]);
        struct worker_node worker;
        struct worker_node other;

        // fair share: a user holding more than half the cores waits while another user is waiting
        if(user_cores(job->owner)*2>total){
            unsigned int favored=other_user_job(ids,count,job->owner,total);
            if(favored!=0){
                if(job->job_id!=last_skipped || favored!=last_favored){
                    job_t *f=job_table_lookup(favored);
                    log_line("SCHEDULER","Skipping Job %u (user %s, quota exceeded) in favor of Job %u (user %s)",job->job_id,job->owner,favored,f->owner);
                    last_skipped=job->job_id;
                    last_favored=favored;
                }
                continue;
            }
        }

        // match and choose: the least busy worker with room,then reserve its resources
        int fits=worker_choose_best(job->req_cores,job->req_ram_mb,job->req_gpus,&worker,&other);
        int found=-1;
        if(fits>0){
            found=worker_allocate_resources(worker.worker_id,job->req_cores,job->req_ram_mb,job->req_gpus);
        }

        if(found==0){
            // choose: the job leaves the queue and runs on this worker
            queue_remove(job->job_id);
            job->assigned_worker_id=worker.worker_id;
            job_table_update_state(job->job_id,JOB_RUNNING);
            send_job_assign(job,worker.worker_id);

            // log why this worker
            unsigned int id=job->job_id;
            int w=worker.worker_id;
            if(fits==1){
                log_line("SCHEDULER","Job %u -> Worker %d (only qualifying worker)",id,w);
            }
            else if(worker.cpu_load_pct<other.cpu_load_pct){
                log_line("SCHEDULER","Job %u -> Worker %d (chosen over %d: CPU %.0f%% vs %.0f%%)",id,w,other.worker_id,worker.cpu_load_pct,other.cpu_load_pct);
            }
            else{
                log_line("SCHEDULER","Job %u -> Worker %d (chosen over %d: %d vs %d running jobs)",id,w,other.worker_id,worker.running_jobs_count,other.running_jobs_count);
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
        else if(algo==ALGO_FIFO){
            // no match: FIFO waits until the job at the head fits
            break;
        }
    }
    pthread_mutex_unlock(&pass_lock);
}
