#include <pthread.h>
#include "common.h"
#include "job.h"

// waiting job ids in order (oldest first)
unsigned int *queue=NULL;
int queue_len=0;
pthread_mutex_t queue_lock=PTHREAD_MUTEX_INITIALIZER;

// grows by one and puts the id in order,caller holds the lock
void queue_insert(unsigned int job_id){
    queue=realloc(queue,(queue_len+1)*sizeof(unsigned int));
    if(queue==NULL){
        printf("Out of memory\n");
        exit(1);
    }
    int i=queue_len;
    queue_len++;
    while(i>0 && queue[i-1]>job_id){
        queue[i]=queue[i-1];
        i--;
    }
    queue[i]=job_id;
}

// never blocks,0 if added or QUEUE_FULL
int queue_push(unsigned int job_id){
    int result=QUEUE_FULL;
    pthread_mutex_lock(&queue_lock);
    if(queue_len<MAX_QUEUE_SIZE){
        queue_insert(job_id);
        result=0;
    }
    pthread_mutex_unlock(&queue_lock);
    return result;
}

// puts a job back,never drops it even when full
void queue_requeue(unsigned int job_id){
    pthread_mutex_lock(&queue_lock);
    queue_insert(job_id);
    pthread_mutex_unlock(&queue_lock);
}

// takes a job out,0 if removed,-1 if not queued
int queue_remove(unsigned int job_id){
    int result=-1;
    pthread_mutex_lock(&queue_lock);
    for(int i=0;i<queue_len;i++){
        if(queue[i]==job_id){
            for(int j=i;j<queue_len-1;j++){
                queue[j]=queue[j+1];
            }
            queue_len--;
            result=0;
            break;
        }
    }
    pthread_mutex_unlock(&queue_lock);
    return result;
}

// copies up to max job ids into out,returns the count
int queue_snapshot(unsigned int *out,int max){
    pthread_mutex_lock(&queue_lock);
    int count=queue_len;
    if(count>max){
        count=max;
    }
    for(int i=0;i<count;i++){
        out[i]=queue[i];
    }
    pthread_mutex_unlock(&queue_lock);
    return count;
}

// every job ever submitted,job id N is at job_table[N-1]
job_t **job_table=NULL;
unsigned int job_count=0;
pthread_mutex_t job_table_lock = PTHREAD_MUTEX_INITIALIZER;

struct job_record {
    job_t job;
    unsigned int quota_favored_job;
};

// called only by the scheduling pass, with a job from the table
int record_quota_skip(job_t *job,unsigned int favored){
    struct job_record *record=(struct job_record *)job;
    int changed=record->quota_favored_job!=favored;
    record->quota_favored_job=favored;
    return changed;
}

// stores a copy,gives it the next job id and returns the copy
job_t *job_table_register(const job_t *job){
    pthread_mutex_lock(&job_table_lock);
    struct job_record *record=malloc(sizeof(*record));
    job_table=realloc(job_table,(job_count+1)*sizeof(job_t *));
    if(record==NULL || job_table==NULL){
        printf("Out of memory\n");
        exit(1);
    }
    record->quota_favored_job=0;
    job_t *copy=&record->job;
    *copy=*job;
    copy->effective_prio=copy->base_prio;
    copy->exit_code=-1;
    copy->log_buf=NULL;
    copy->log_len=0;
    job_count++;
    copy->job_id=job_count;
    job_table[job_count-1]=copy;
    pthread_mutex_unlock(&job_table_lock);
    return copy;
}

// finds a job by id,NULL if there is no such job
job_t *job_table_lookup(unsigned int job_id){
    job_t *job=NULL;
    pthread_mutex_lock(&job_table_lock);
    if(job_id >= 1 && job_id <= job_count){
        job=job_table[job_id-1];
    }
    pthread_mutex_unlock(&job_table_lock);
    return job;
}

// changes a job's state,0 on success,-1 if there is no such job
int job_table_update_state(unsigned int job_id,job_state_t state){
    int result=-1;
    pthread_mutex_lock(&job_table_lock);
    if(job_id >= 1 && job_id <= job_count){
        job_t *job=job_table[job_id-1];
        job->state=state;
        if(state==JOB_QUEUED){
            job->queue_enter_time=time(NULL);
            job->effective_prio=job->base_prio;
        }
        if(state==JOB_QUEUED || state==JOB_RUNNING){
            job->exit_code=-1;
        }
        result=0;
    }
    pthread_mutex_unlock(&job_table_lock);
    return result;
}
