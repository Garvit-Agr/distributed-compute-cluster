#include <pthread.h>
#include "common.h"
#include "job.h"
#include "worker_info.h"

// only one pass runs at a time,so a job never gets two workers
pthread_mutex_t pass_lock=PTHREAD_MUTEX_INITIALIZER;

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

    for(int i=0;i<count;i++){
        job_t *job=job_table_lookup(ids[i]);
        struct worker_node worker;

        // match: a worker with enough free cores,RAM and GPUs,then reserve them
        int found=worker_find_match(job->req_cores,job->req_ram_mb,job->req_gpus,&worker);
        if(found==0){
            found=worker_allocate_resources(worker.worker_id,job->req_cores,job->req_ram_mb,job->req_gpus);
        }

        if(found==0){
            // choose: the job leaves the queue and runs on this worker
            queue_remove(job->job_id);
            job->assigned_worker_id=worker.worker_id;
            job_table_update_state(job->job_id,JOB_RUNNING);
        }
        else if(algo==ALGO_FIFO){
            // no match: FIFO waits until the job at the head fits
            break;
        }
    }
    pthread_mutex_unlock(&pass_lock);
}
