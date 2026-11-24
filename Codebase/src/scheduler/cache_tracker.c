#include"common.h"
#include"worker_info.h"

// stub: tracks nothing, so the scheduler always sends the full binary

void cache_tracker_init(void){
}

void cache_tracker_set_worker(int worker_id,char shas[][SHA_HEX_LEN],int n){
    (void)worker_id;
    (void)shas;
    (void)n;
}

void cache_tracker_clear_worker(int worker_id){
    (void)worker_id;
}

// never cached for now
int cache_tracker_has_sha(int worker_id,const char *sha256_hex){
    (void)worker_id;
    (void)sha256_hex;
    return 0;
}

void cache_tracker_add_sha(int worker_id,const char *sha256_hex){
    (void)worker_id;
    (void)sha256_hex;
}

void cache_tracker_remove_sha(int worker_id,const char *sha256_hex){
    (void)worker_id;
    (void)sha256_hex;
}
