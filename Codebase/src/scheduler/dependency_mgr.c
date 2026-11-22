#include <stdio.h>
#include <string.h>
#include <time.h>
#include <pthread.h>
#include "common.h"
#include "protocol.h"
#include "job.h"

// from queue.c,every dependency field lives in the job itself so the table is all we walk
extern job_t **job_table;
extern unsigned int job_count;
extern pthread_mutex_t job_table_lock;

// 1 if parent is one of this job's dependencies
static int depends_on(const job_t *job,uint32_t parent){
    for(int i=0;i<job->ndeps;i++){
        if(job->deps[i]==parent){
            return 1;
        }
    }
    return 0;
}

// adds parent to the job's list once,-1 if it already has MAX_DEPS
static int add_dep(job_t *job,uint32_t parent){
    if(depends_on(job,parent)){
        return 0;
    }
    if(job->ndeps>=MAX_DEPS){
        return -1;
    }
    job->deps[job->ndeps++]=parent;
    return 0;
}

// the dependency engine uses job_table_lock,nothing of its own to set up
void dependency_mgr_init(void){
}

// gives the new job its parents and starting state
// 0 queued,1 waiting,DEP_NOT_FOUND,QUEUE_FULL
// caller holds no locks,the job is already in the table
int dependency_register_job(job_t *job,const struct job_submit_payload *req){
    int result=0;
    uint32_t id=job->job_id;
    int remaining=0; // parents still going
    char why[64]=""; // reason for a rejected submit,for the scheduler log

    // the ids come off the wire,never trust the counts
    int n_deps=req->n_deps;
    if(n_deps<0) n_deps=0;
    if(n_deps>MAX_SUBMIT_DEPS) n_deps=MAX_SUBMIT_DEPS;
    int n_groups=req->n_dep_groups;
    if(n_groups<0) n_groups=0;
    if(n_groups>MAX_SUBMIT_GROUPS) n_groups=MAX_SUBMIT_GROUPS;

    // one lock for the whole check,so no parent can end halfway through it
    pthread_mutex_lock(&job_table_lock);

    // a cancel can land between job_table_register and here,leave it cancelled
    if(job->state==JOB_CANCELLED){
        pthread_mutex_unlock(&job_table_lock);
        return 0;
    }

    job->ndeps=0;
    // parent ids: only jobs submitted before this one existed at submit time
    for(int i=0;i<n_deps && result==0;i++){
        int32_t p=req->deps[i];
        if(p<1 || (uint32_t)p>=id){
            snprintf(why,sizeof(why),"job %d does not exist",p);
            result=DEP_NOT_FOUND;
        }
        else if(add_dep(job,p)<0){
            snprintf(why,sizeof(why),"more than %d dependencies",MAX_DEPS);
            result=DEP_NOT_FOUND;
        }
    }
    // g<id>: whoever is in that group right now,jobs that join later don't count
    for(int i=0;i<n_groups && result==0;i++){
        int32_t g=req->dep_groups[i];
        int found=0;
        for(uint32_t j=1;j<id && g>0 && result==0;j++){
            if((int32_t)job_table[j-1]->group_id==g){
                found=1;
                if(add_dep(job,j)<0){
                    snprintf(why,sizeof(why),"more than %d dependencies",MAX_DEPS);
                    result=DEP_NOT_FOUND;
                }
            }
        }
        if(!found && result==0){
            snprintf(why,sizeof(why),"group %d does not exist",g);
            result=DEP_NOT_FOUND;
        }
    }

    if(result==0){
        // count the parents still going
        for(int i=0;i<job->ndeps;i++){
            job_state_t s=job_table[job->deps[i]-1]->state;
            if(s!=JOB_COMPLETED){
                remaining++;
            }
        }
        job->deps_remaining=remaining;

        if(remaining>0){
            job->state=JOB_WAITING; // not pushed,the queue only gets it once every parent completes
            result=1;
        }
        else{
            job->state=JOB_QUEUED;
            if(job->queue_enter_time==0){
                job->queue_enter_time=time(NULL); // aging counts from here
            }
            result=queue_push(id); // takes queue_lock,fine since it always comes after job_table_lock
        }
    }
    // rejected or no room,the id stays used but the job never runs
    if(result==DEP_NOT_FOUND || result==QUEUE_FULL){
        job->state=JOB_FAILED;
    }
    pthread_mutex_unlock(&job_table_lock);

    if(result==DEP_NOT_FOUND){
        log_line("SCHEDULER","Job %u rejected (%s)",id,why);
    }
    else if(result==1){
        log_line("SCHEDULER","Job %u WAITING on %d %s",id,remaining,remaining==1 ? "dependency" : "dependencies"); // the local copy,the job can change once unlocked
    }
    return result;
}

// parents ending comes in 2.1b
void dependency_on_job_completed(unsigned int job_id){
    (void)job_id;
}

void dependency_on_job_failed_or_cancelled(unsigned int job_id){
    (void)job_id;
}
