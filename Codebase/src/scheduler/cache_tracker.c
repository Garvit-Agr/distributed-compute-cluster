#include<pthread.h>
#include<string.h>
#include<stddef.h>
#include"common.h"
#include"worker_info.h"

// which binaries each worker has cached, own table since the worker table is private to worker_table.c

// same limit as worker_table.c (its MAX_WORKERS is private there)
#define MAX_TRACKED_WORKERS 64

// one worker's cached SHAs
struct worker_cache_slot{
    int in_use;
    int worker_id;
    int count;
    char shas[MAX_CACHED_BINARIES][SHA_HEX_LEN];
};

static struct worker_cache_slot table[MAX_TRACKED_WORKERS];
static pthread_mutex_t tracker_lock=PTHREAD_MUTEX_INITIALIZER;

// caller holds tracker_lock: slot index of this worker, -1 if not tracked
static int find_slot(int worker_id){
    for(int i=0;i<MAX_TRACKED_WORKERS;i++){
        if(table[i].in_use && table[i].worker_id==worker_id){
            return i;
        }
    }
    return -1;
}

// caller holds tracker_lock: existing slot, or claims a free one, -1 if full
static int get_or_alloc_slot(int worker_id){
    int idx=find_slot(worker_id);
    if(idx>=0){
        return idx;
    }
    for(int i=0;i<MAX_TRACKED_WORKERS;i++){
        if(!table[i].in_use){
            table[i].in_use=1;
            table[i].worker_id=worker_id;
            table[i].count=0;
            return i;
        }
    }
    return -1;
}

// caller holds tracker_lock: position of this SHA in the slot, -1 if absent
static int slot_contains_sha(const struct worker_cache_slot *slot,const char *sha256_hex){
    for(int i=0;i<slot->count;i++){
        if(strcmp(slot->shas[i],sha256_hex)==0){
            return i;
        }
    }
    return -1;
}

// copies one SHA into the next free entry, always '\0' terminated
static void slot_append(struct worker_cache_slot *slot,const char *sha256_hex){
    strncpy(slot->shas[slot->count],sha256_hex,SHA_HEX_LEN-1);
    slot->shas[slot->count][SHA_HEX_LEN-1]='\0';
    slot->count++;
}

// empty table at scheduler start
void cache_tracker_init(void){
    pthread_mutex_lock(&tracker_lock);
    memset(table,0,sizeof(table));
    pthread_mutex_unlock(&tracker_lock);
}

// on register: replaces the worker's whole list with what it reported
void cache_tracker_set_worker(int worker_id,char shas[][SHA_HEX_LEN],int n){
    pthread_mutex_lock(&tracker_lock);
    int idx=get_or_alloc_slot(worker_id);
    if(idx>=0){
        struct worker_cache_slot *slot=&table[idx];
        slot->count=0;

        if(shas!=NULL && n>0){
            if(n>MAX_CACHED_BINARIES){
                n=MAX_CACHED_BINARIES;
            }
            for(int i=0;i<n;i++){
                // skip empty entries and duplicates
                if(shas[i][0]=='\0'){
                    continue;
                }
                if(slot_contains_sha(slot,shas[i])>=0){
                    continue;
                }
                slot_append(slot,shas[i]);
            }
        }
    }
    pthread_mutex_unlock(&tracker_lock);
}

// worker DEAD or left: forget everything it had
void cache_tracker_clear_worker(int worker_id){
    pthread_mutex_lock(&tracker_lock);
    int idx=find_slot(worker_id);
    if(idx>=0){
        table[idx].in_use=0;
        table[idx].worker_id=0;
        table[idx].count=0;
    }
    pthread_mutex_unlock(&tracker_lock);
}

// 1 if this worker has the SHA, 0 otherwise (PATH commands have "" so always 0)
int cache_tracker_has_sha(int worker_id,const char *sha256_hex){
    if(sha256_hex==NULL || sha256_hex[0]=='\0'){
        return 0;
    }
    pthread_mutex_lock(&tracker_lock);
    int found=0;
    int idx=find_slot(worker_id);
    if(idx>=0 && slot_contains_sha(&table[idx],sha256_hex)>=0){
        found=1;
    }
    pthread_mutex_unlock(&tracker_lock);
    return found;
}

// after a full binary was sent: the worker has it now
void cache_tracker_add_sha(int worker_id,const char *sha256_hex){
    if(sha256_hex==NULL || sha256_hex[0]=='\0'){
        return;
    }
    pthread_mutex_lock(&tracker_lock);
    int idx=get_or_alloc_slot(worker_id);
    if(idx>=0){
        struct worker_cache_slot *slot=&table[idx];
        if(slot_contains_sha(slot,sha256_hex)<0 && slot->count<MAX_CACHED_BINARIES){
            slot_append(slot,sha256_hex);
        }
    }
    pthread_mutex_unlock(&tracker_lock);
}

// evicted or reported missing: drop it, last entry moves into the gap
void cache_tracker_remove_sha(int worker_id,const char *sha256_hex){
    if(sha256_hex==NULL || sha256_hex[0]=='\0'){
        return;
    }
    pthread_mutex_lock(&tracker_lock);
    int idx=find_slot(worker_id);
    if(idx>=0){
        struct worker_cache_slot *slot=&table[idx];
        int pos=slot_contains_sha(slot,sha256_hex);
        if(pos>=0){
            if(pos!=slot->count-1){
                memcpy(slot->shas[pos],slot->shas[slot->count-1],SHA_HEX_LEN);
            }
            slot->count--;
        }
    }
    pthread_mutex_unlock(&tracker_lock);
}
