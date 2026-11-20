#include <pthread.h>
#include "common.h"
#include "job.h"

// from queue.c
extern job_t **job_table;
extern unsigned int job_count;
extern pthread_mutex_t job_table_lock;

// adds output to a job's 64 KB ring buffer,once full the newest bytes overwrite the oldest,caller holds the lock
void log_append(job_t *job,const char *data,uint32_t len){
    if(job->log_buf==NULL){
        job->log_buf=malloc(LOG_BUFFER_SIZE); // 64 KB on the first chunk only, NULL if out of memory
        if(job->log_buf==NULL){
            printf("Out of memory\n");
            exit(1);
        }
        job->log_len=0;
        job->log_head=0;
    }

    // chunk fills the whole buffer on its own,keep only its end
    if(len>=LOG_BUFFER_SIZE){
        memcpy(job->log_buf,data+(len-LOG_BUFFER_SIZE),LOG_BUFFER_SIZE); // memcpy(dest,src,bytes), src skips to the last 64 KB
        job->log_head=0;
        job->log_len=LOG_BUFFER_SIZE;
        return;
    }

    // write right after the newest byte,the part that runs off the end wraps to the start
    size_t pos=(job->log_head+job->log_len)%LOG_BUFFER_SIZE; // % wraps an index past the end back to the start
    size_t first=LOG_BUFFER_SIZE-pos; // room left before the end of log_buf
    if(first>len){
        first=len;
    }
    memcpy(job->log_buf+pos,data,first);
    memcpy(job->log_buf,data+first,len-first); // copies 0 bytes when nothing wrapped

    if(job->log_len+len<=LOG_BUFFER_SIZE){
        job->log_len=job->log_len+len;
    }
    else{
        // the oldest bytes got overwritten,so the start moves forward by that many
        size_t overflow=job->log_len+len-LOG_BUFFER_SIZE;
        job->log_head=(job->log_head+overflow)%LOG_BUFFER_SIZE;
        job->log_len=LOG_BUFFER_SIZE;
    }
}

// output chunk from a worker,0 on success,-1 if there is no such job
int job_append_log_chunk(unsigned int job_id,const char *data,uint32_t len){
    int result=-1;
    pthread_mutex_lock(&job_table_lock); // blocks till no other thread is touching the job table
    if(job_id >= 1 && job_id <= job_count){
        log_append(job_table[job_id-1],data,len); // ids start at 1, so job n sits at index n-1
        result=0;
    }
    pthread_mutex_unlock(&job_table_lock);
    return result;
}

// copies a job's output into out oldest first,returns its length (0 if none or no such job)
int job_copy_log(unsigned int job_id,char *out){
    int log_len=0;
    pthread_mutex_lock(&job_table_lock);
    if(job_id >= 1 && job_id <= job_count && job_table[job_id-1]->log_len>0){
        job_t *job=job_table[job_id-1];
        log_len=job->log_len;

        // oldest part runs from log_head to the end,the rest wrapped round to the start
        size_t first=LOG_BUFFER_SIZE-job->log_head;
        if(first>job->log_len){
            first=job->log_len;
        }
        memcpy(out,job->log_buf+job->log_head,first);
        memcpy(out+first,job->log_buf,job->log_len-first); // the wrapped part, 0 bytes if it never wrapped
    }
    pthread_mutex_unlock(&job_table_lock);
    return log_len;
}

// empty for now,main.c sends the eof itself
void log_buffer_job_finished(unsigned int job_id){
    (void)job_id;
}
