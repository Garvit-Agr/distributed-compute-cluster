#include <stddef.h>
#include <stdint.h>
#include "job.h"

// stubs until phase 2: nothing is stored yet,so every job looks like it has no checkpoint

void checkpoint_store_init(void){
    (void)0;
}

int checkpoint_store_save(unsigned int job_id,const void *data,uint32_t len){
    (void)job_id;
    (void)data;
    (void)len;
    return 0;
}

// 0 = none,so the pass skips MSG_CHECKPOINT_RESTORE and sends MSG_JOB_ASSIGN straight away
int checkpoint_store_get(unsigned int job_id,void **out_buf,uint32_t *out_len,int *out_num){
    (void)job_id;
    if(out_buf) *out_buf=NULL;
    if(out_len) *out_len=0;
    if(out_num) *out_num=0;
    return 0;
}

void checkpoint_store_meta(unsigned int job_id,int *out_num,uint32_t *out_size,int *out_age_sec){
    (void)job_id;
    if(out_num) *out_num=0;
    if(out_size) *out_size=0;
    if(out_age_sec) *out_age_sec=-1;
}

void checkpoint_store_free(unsigned int job_id){
    (void)job_id;
}
