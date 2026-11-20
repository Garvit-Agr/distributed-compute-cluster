#include "common.h"
#include "job.h"
#include "worker_info.h"

// sends text to the owner of every job running on this worker
void warn_worker_jobs(int worker_id,const char *text){
    unsigned int id=1;
    job_t *job=job_table_lookup(id);
    while(job!=NULL){
        if(job->state==JOB_RUNNING && job->assigned_worker_id==worker_id){
            push_event(job->owner,text);
        }
        id++;
        job=job_table_lookup(id);
    }
}

// stub,the real rescue comes in Milestone 2
void rescue_dead_worker_jobs(int worker_id){
    (void)worker_id;
}
