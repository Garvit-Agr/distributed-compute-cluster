#include<stdlib.h>
#include<sys/stat.h>
#include"common.h"
#include"worker_ops.h"

// stub: makes the cache folder but never stores or finds anything yet

// folder is OSN_CACHE_DIR or cache/, already existing is fine
void worker_cache_init(void){
    const char *dir=getenv("OSN_CACHE_DIR");
    if(dir==NULL || dir[0]=='\0'){
        dir="cache";
    }
    mkdir(dir,0755);
}

// nothing cached yet
int worker_cache_list(char shas[][SHA_HEX_LEN],int max){
    (void)shas;
    (void)max;
    return 0;
}

// always a miss
int worker_cache_lookup(const char *sha256_hex,char *out_path,size_t len){
    (void)sha256_hex;
    (void)out_path;
    (void)len;
    return -1;
}

int worker_cache_store(const char *sha256_hex,const char *name,const char *src_path,int sched_fd){
    (void)sha256_hex;
    (void)name;
    (void)src_path;
    (void)sched_fd;
    return 0;
}

void worker_cache_pin(const char *sha256_hex){
    (void)sha256_hex;
}

void worker_cache_unpin(const char *sha256_hex){
    (void)sha256_hex;
}
