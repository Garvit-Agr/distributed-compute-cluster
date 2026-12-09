#include "common.h"
#include "job.h"
#include "worker_info.h"

// from main.c
extern sched_algo_t scheduler_algo;

// sends text to the owner of every job running on this worker
void warn_worker_jobs(int worker_id,const char *text){
    unsigned int id=1;
    job_t *job=job_table_lookup(id);
    while(job!=NULL){
        if(job->state==JOB_RUNNING && (int)job->assigned_worker_id==worker_id){
            push_event(job->owner,text);
        }
        id++;
        job=job_table_lookup(id);
    }
}

// one job whose worker died: cancel it,requeue it,or give up after MAX_RETRIES tries
void rescue_job(job_t *job){
    unsigned int id=job->job_id;
    char text[128];

    // a cancel was already on its way,so the job just ends as CANCELLED
    if(job->cancel_requested==1){
        job_table_update_state(id,JOB_CANCELLED);
        log_line("SCHEDULER","Job %u RUNNING -> CANCELLED (requested by %s)",id,job->cancelled_by);
        sprintf(text,"[Event] Job %u RUNNING -> CANCELLED (requested by %s).\n",id,job->cancelled_by);
        push_event(job->owner,text);
        checkpoint_store_free(id);
        dependency_on_job_failed_or_cancelled(id);
        return;
    }

    job_table_update_state(id,JOB_LOST);
    job->retry_count++;
    if(job->retry_count<MAX_RETRIES){
        job->assigned_worker_id=0;
        job_table_update_state(id,JOB_QUEUED);
        queue_requeue(id);
        log_line("SCHEDULER","Job %u RUNNING -> LOST -> QUEUED",id);
        sprintf(text,"[Event] Job %u (attempt %u) moved back to QUEUED.\n",id,job->retry_count);
    }
    else{
        job_table_update_state(id,JOB_FAILED_PERMANENT);
        log_line("SCHEDULER","Job %u RUNNING -> LOST -> FAILED_PERMANENT",id);
        checkpoint_store_free(id);
        sprintf(text,"[Event] Job %u FAILED_PERMANENT (worker failed %d times).\n",id,MAX_RETRIES);
    }
    push_event(job->owner,text);
    if(job->state==JOB_FAILED_PERMANENT){
        dependency_on_job_failed_or_cancelled(id);
    }
}

// every RUNNING job on a dead worker gets rescued,then the pass gives them new workers
void rescue_dead_worker_jobs(int worker_id){
    unsigned int id=1;
    job_t *job=job_table_lookup(id);
    while(job!=NULL){
        if(job->state==JOB_RUNNING && (int)job->assigned_worker_id==worker_id){
            rescue_job(job);
        }
        id++;
        job=job_table_lookup(id);
    }
    run_scheduling_pass(scheduler_algo);
}
