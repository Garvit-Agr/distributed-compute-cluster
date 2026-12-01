#include <stdio.h>
#include <stdlib.h>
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

// from main.c
extern sched_algo_t scheduler_algo;

// one [Event] line to send once job_table_lock is let go
struct dep_event {
    unsigned int job_id;
    unsigned int parent; // the failed parent for a cancel,0 otherwise
    char owner[32];
    char text[128];
};

// events piled up under the lock,sent after it
struct dep_events {
    struct dep_event *list;
    int count;
};

// adds an event to the pile
static void add_event(struct dep_events *ev,unsigned int job_id,unsigned int parent,const char *owner,const char *text){
    ev->list=realloc(ev->list,(ev->count+1)*sizeof(struct dep_event));
    if(ev->list==NULL){
        printf("Out of memory\n");
        exit(1);
    }
    ev->list[ev->count].job_id=job_id;
    ev->list[ev->count].parent=parent;
    snprintf(ev->list[ev->count].owner,32,"%s",owner);
    snprintf(ev->list[ev->count].text,128,"%s",text);
    ev->count++;
}

// sends every piled up event,call with no locks held since push_event takes clients_lock
static void send_events(struct dep_events *ev){
    for(int i=0;i<ev->count;i++){
        push_event(ev->list[i].owner,ev->list[i].text);
    }
    free(ev->list);
}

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

static int has_failed(job_state_t s){
    return s==JOB_FAILED || s==JOB_CANCELLED || s==JOB_FAILED_PERMANENT;
}

// the dependency engine uses job_table_lock,nothing of its own to set up
void dependency_mgr_init(void){
}

// gives the new job its parents and starting state
// 0 queued (or cancelled at once,parent already failed),1 waiting,DEP_NOT_FOUND,QUEUE_FULL
// caller holds no locks,the job is already in the table
int dependency_register_job(job_t *job,const struct job_submit_payload *req){
    int result=0;
    uint32_t id=job->job_id;
    uint32_t failed_parent=0;
    int remaining=0; // parents still going
    char why[64]=""; // reason for a rejected submit,for the scheduler log
    char owner[32];
    struct dep_events ev={NULL,0};

    // the ids come off the wire,never trust the counts
    int n_deps=req->n_deps;
    if(n_deps<0) n_deps=0;
    if(n_deps>MAX_SUBMIT_DEPS) n_deps=MAX_SUBMIT_DEPS;
    int n_groups=req->n_dep_groups;
    if(n_groups<0) n_groups=0;
    if(n_groups>MAX_SUBMIT_GROUPS) n_groups=MAX_SUBMIT_GROUPS;

    // one lock for the whole check,so no parent can end halfway through it
    pthread_mutex_lock(&job_table_lock);
    strcpy(owner,job->owner);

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
        // count the parents still going,and look for one that already failed
        for(int i=0;i<job->ndeps;i++){
            job_state_t s=job_table[job->deps[i]-1]->state;
            if(has_failed(s)){
                if(failed_parent==0) failed_parent=job->deps[i];
            }
            else if(s!=JOB_COMPLETED){
                remaining++; // waiting,queued,running or lost
            }
        }
        job->deps_remaining=remaining;

        if(failed_parent!=0){
            job->state=JOB_CANCELLED;
            snprintf(job->fail_reason,sizeof(job->fail_reason),"Dependency Job %u failed",failed_parent);
            char text[128];
            snprintf(text,sizeof(text),"[Event] Job %u CANCELLED (dependency Job %u failed).\n",id,failed_parent);
            add_event(&ev,id,failed_parent,owner,text);
        }
        else if(remaining>0){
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
        job->group_id=0; // it never ran,so -depends-on g<id> shouldn't wait on it
        snprintf(job->fail_reason,sizeof(job->fail_reason),"Rejected: %s",result==QUEUE_FULL ? "queue full" : why); // so status says why
    }
    pthread_mutex_unlock(&job_table_lock);

    if(result==DEP_NOT_FOUND){
        log_line("SCHEDULER","Job %u rejected (%s)",id,why);
    }
    else if(result==1){
        log_line("SCHEDULER","Job %u WAITING on %d %s",id,remaining,remaining==1 ? "dependency" : "dependencies"); // the local copy,the job can change once unlocked
    }
    else if(failed_parent!=0){
        log_line("SCHEDULER","Job %u CANCELLED (dependency Job %u failed)",id,failed_parent);
    }
    send_events(&ev);
    return result;
}

// a parent completed: every child it was the last one for moves WAITING -> QUEUED
// caller holds no locks
void dependency_on_job_completed(unsigned int job_id){
    struct dep_events ev={NULL,0};
    char text[128];

    pthread_mutex_lock(&job_table_lock);
    // children always have bigger ids than their parents
    for(unsigned int c=job_id+1;c<=job_count;c++){
        job_t *child=job_table[c-1];
        if(child->state!=JOB_WAITING || !depends_on(child,job_id)){
            continue;
        }
        child->deps_remaining--;
        if(child->deps_remaining<=0){
            child->state=JOB_QUEUED;
            child->queue_enter_time=time(NULL); // aging starts now,not at submit
            queue_requeue(c); // never dropped,the job was already accepted
            snprintf(text,sizeof(text),"[Event] Job %u moved from WAITING to QUEUED (dependency satisfied).\n",c);
            add_event(&ev,c,job_id,child->owner,text);
        }
    }
    pthread_mutex_unlock(&job_table_lock);

    int queued=ev.count;
    for(int i=0;i<ev.count;i++){
        log_line("SCHEDULER","Job %u WAITING -> QUEUED (dependency satisfied)",ev.list[i].job_id);
    }
    send_events(&ev);
    if(queued>0){
        run_scheduling_pass(scheduler_algo); // takes pass_lock,so it runs only after we let go of job_table_lock
    }
}

// a parent failed or was cancelled: every waiting child is cancelled,then their children,all the way down
// caller holds no locks
void dependency_on_job_failed_or_cancelled(unsigned int job_id){
    struct dep_events ev={NULL,0};
    char text[128];

    pthread_mutex_lock(&job_table_lock);
    // jobs whose children still need cancelling,each job goes in at most once since it only goes in when it stops waiting
    unsigned int *todo=malloc((job_count+1)*sizeof(unsigned int));
    if(todo==NULL){
        printf("Out of memory\n");
        exit(1);
    }
    int head=0,tail=0;
    todo[tail++]=job_id;
    while(head<tail){
        unsigned int parent=todo[head++];
        for(unsigned int c=parent+1;c<=job_count;c++){
            job_t *child=job_table[c-1];
            if(child->state!=JOB_WAITING || !depends_on(child,parent)){
                continue;
            }
            child->state=JOB_CANCELLED;
            checkpoint_store_free(c); // store lock is innermost,fine under job_table_lock
            snprintf(child->fail_reason,sizeof(child->fail_reason),"Dependency Job %u failed",parent);
            snprintf(text,sizeof(text),"[Event] Job %u CANCELLED (dependency Job %u failed).\n",c,parent);
            add_event(&ev,c,parent,child->owner,text);
            todo[tail++]=c;
        }
    }
    pthread_mutex_unlock(&job_table_lock);
    free(todo);

    for(int i=0;i<ev.count;i++){
        log_line("SCHEDULER","Job %u WAITING -> CANCELLED (dependency Job %u failed)",ev.list[i].job_id,ev.list[i].parent);
    }
    send_events(&ev);
}
