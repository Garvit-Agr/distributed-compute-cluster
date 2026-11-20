#include <pthread.h>
#include "common.h"
#include "job.h"

// from queue.c
extern job_t **job_table;
extern unsigned int job_count;
extern pthread_mutex_t job_table_lock;

// adds output to a job's buffer,keeps only the newest LOG_BUFFER_SIZE bytes,caller holds the lock
void log_append(job_t *job,const char *data,uint32_t len){
    if(job->log_buf==NULL){
        job->log_buf=malloc(LOG_BUFFER_SIZE);
        if(job->log_buf==NULL){
            printf("Out of memory\n");
            exit(1);
        }
        job->log_len=0;
    }

    // chunk bigger than the whole buffer,keep only its end
    if(len>LOG_BUFFER_SIZE){
        data=data+(len-LOG_BUFFER_SIZE);
        len=LOG_BUFFER_SIZE;
    }

    // not enough room,drop the oldest bytes
    if(job->log_len+len>LOG_BUFFER_SIZE){
        size_t drop=job->log_len+len-LOG_BUFFER_SIZE;
        memmove(job->log_buf,job->log_buf+drop,job->log_len-drop);
        job->log_len=job->log_len-drop;
    }

    memcpy(job->log_buf+job->log_len,data,len);
    job->log_len=job->log_len+len;
}

// output chunk from a worker,0 on success,-1 if there is no such job
int job_append_log_chunk(unsigned int job_id,const char *data,uint32_t len){
    int result=-1;
    pthread_mutex_lock(&job_table_lock);
    if(job_id >= 1 && job_id <= job_count){
        log_append(job_table[job_id-1],data,len);
        result=0;
    }
    pthread_mutex_unlock(&job_table_lock);
    return result;
}

// copies a job's output into out,returns its length (0 if none or no such job)
int job_copy_log(unsigned int job_id,char *out){
    int log_len=0;
    pthread_mutex_lock(&job_table_lock);
    if(job_id >= 1 && job_id <= job_count && job_table[job_id-1]->log_len>0){
        log_len=job_table[job_id-1]->log_len;
        memcpy(out,job_table[job_id-1]->log_buf,log_len);
    }
    pthread_mutex_unlock(&job_table_lock);
    return log_len;
}

// stub,the real one sends eof to followers in Milestone 2
void log_buffer_job_finished(unsigned int job_id){
    (void)job_id;
}
