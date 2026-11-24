#include <time.h>
#include "common.h"
#include "protocol.h"
#include "job.h"

// stubs for now,the real dependency engine comes in phase 2

void dependency_mgr_init(void){
}

// no dependencies yet,every job goes straight into the queue like in milestone 2
int dependency_register_job(job_t *job,const struct job_submit_payload *req){
    (void)req; // unused till phase 2,keeps -Wextra quiet
    job->state=JOB_QUEUED;
    if(job->queue_enter_time==0){
        job->queue_enter_time=time(NULL); // aging counts from here
    }
    return queue_push(job->job_id); // 0 if added,QUEUE_FULL (-2) when full
}

void dependency_on_job_completed(unsigned int job_id){
    (void)job_id;
}

void dependency_on_job_failed_or_cancelled(unsigned int job_id){
    (void)job_id;
}
