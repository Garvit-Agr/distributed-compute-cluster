#include <stddef.h>
#include <stdint.h>
#include <stdlib.h>
#include <string.h>
#include <pthread.h>
#include <time.h>
#include "common.h" // MAX_CHECKPOINT_BYTES
#include "job.h"

// latest checkpoint of one job,ckpt_num 0 means it never sent one
struct checkpoint_entry {
    void *data; // NULL once the job ends,the numbers below stay for status
    uint32_t size;
    int ckpt_num; // 1,2,3... one per save
    time_t updated_at;
};

// slot i is job i,job ids start at 1 and only go up so this never needs a search
static struct checkpoint_entry *slots=NULL;
static unsigned int slot_cap=0;
// innermost lock: nothing here takes another lock,so any caller can hold theirs
static pthread_mutex_t store_lock=PTHREAD_MUTEX_INITIALIZER;

// makes room for job_id,call with store_lock held. 0 ok,-1 out of memory
static int grow_to(unsigned int job_id){
    if(job_id<slot_cap) return 0;
    unsigned int cap=slot_cap ? slot_cap : 64;
    while(cap<=job_id) cap*=2;
    struct checkpoint_entry *bigger=realloc(slots,cap*sizeof(*slots));
    if(bigger==NULL) return -1; // old slots are still fine
    memset(bigger+slot_cap,0,(cap-slot_cap)*sizeof(*slots)); // new slots start empty
    slots=bigger;
    slot_cap=cap;
    return 0;
}

// empty store,main.c calls it once at startup
void checkpoint_store_init(void){
    pthread_mutex_lock(&store_lock);
    for(unsigned int i=0;i<slot_cap;i++) free(slots[i].data);
    free(slots);
    slots=NULL;
    slot_cap=0;
    pthread_mutex_unlock(&store_lock);
}

// keeps a copy of data as the job's latest checkpoint,returns its number (>0),-1 if rejected
int checkpoint_store_save(unsigned int job_id,const void *data,uint32_t len){
    if(job_id==0 || data==NULL || len==0 || len>MAX_CHECKPOINT_BYTES) return -1;

    // copy before locking,so a big malloc doesn't hold up everyone else
    void *copy=malloc(len);
    if(copy==NULL) return -1; // the old checkpoint stays as it was
    memcpy(copy,data,len);

    pthread_mutex_lock(&store_lock);
    if(grow_to(job_id)<0){
        pthread_mutex_unlock(&store_lock);
        free(copy);
        return -1;
    }
    struct checkpoint_entry *e=&slots[job_id];
    free(e->data); // the older one isn't needed anymore,free(NULL) is fine
    e->data=copy;
    e->size=len;
    e->ckpt_num++;
    e->updated_at=time(NULL);
    int num=e->ckpt_num;
    pthread_mutex_unlock(&store_lock);
    return num;
}

// 1 and a malloc'd copy the caller frees,so it can send it after we unlock. 0 if there's nothing to restore
int checkpoint_store_get(unsigned int job_id,void **out_buf,uint32_t *out_len,int *out_num){
    *out_buf=NULL;
    *out_len=0;
    *out_num=0;

    pthread_mutex_lock(&store_lock);
    if(job_id>=slot_cap || slots[job_id].data==NULL || slots[job_id].size==0){
        pthread_mutex_unlock(&store_lock);
        return 0; // never checkpointed,or it already ended and the bytes were freed
    }
    struct checkpoint_entry *e=&slots[job_id];
    void *buf=malloc(e->size);
    if(buf==NULL){
        pthread_mutex_unlock(&store_lock);
        return 0; // the job just starts from scratch
    }
    memcpy(buf,e->data,e->size);
    *out_buf=buf;
    *out_len=e->size;
    *out_num=e->ckpt_num;
    pthread_mutex_unlock(&store_lock);
    return 1;
}

// number,size and age of the latest checkpoint,0,0,-1 if there's none. still works after the job ends
void checkpoint_store_meta(unsigned int job_id,int *out_num,uint32_t *out_size,int *out_age_sec){
    *out_num=0;
    *out_size=0;
    *out_age_sec=-1;

    pthread_mutex_lock(&store_lock);
    if(job_id<slot_cap && slots[job_id].ckpt_num>0){
        struct checkpoint_entry *e=&slots[job_id];
        int age=(int)(time(NULL)-e->updated_at);
        if(age<0) age=0; // the clock got moved back
        *out_num=e->ckpt_num;
        *out_size=e->size;
        *out_age_sec=age;
    }
    pthread_mutex_unlock(&store_lock);
}

// job reached a terminal state: drop the bytes,keep num/size/time so status still shows them
// safe to call twice,the second call sees data==NULL and does nothing
void checkpoint_store_free(unsigned int job_id){
    pthread_mutex_lock(&store_lock);
    if(job_id<slot_cap && slots[job_id].data!=NULL){
        free(slots[job_id].data);
        slots[job_id].data=NULL;
    }
    pthread_mutex_unlock(&store_lock);
}
