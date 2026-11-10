#include "common.h"
#include "job.h"

// from queue.c
job_t *job_table_lookup(unsigned int job_id);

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
