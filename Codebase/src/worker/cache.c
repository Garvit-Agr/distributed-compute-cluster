#include<dirent.h>
#include<errno.h>
#include<pthread.h>
#include<stdint.h>
#include<stdio.h>
#include<stdlib.h>
#include<string.h>
#include<sys/stat.h>
#include"common.h"
#include"worker_ops.h"

// LRU cache of binaries this worker was sent, lives in OSN_CACHE_DIR (or cache/)

// one cached binary
struct cache_entry{
    char sha256[SHA_HEX_LEN];
    char filename[256]; // name of the file inside cache_dir
    uint64_t size; // bytes
    uint64_t last_used; // lru_tick when a job last started from it
    int pin_count; // running jobs using it, never evict while > 0
};

static struct cache_entry entries[MAX_CACHED_BINARIES];
static int entry_count=0;
static uint64_t total_bytes=0;
static uint64_t max_bytes=(uint64_t)DEFAULT_CACHE_SIZE_MB*1024ULL*1024ULL;
static char cache_dir[512]="cache";
static uint64_t lru_tick=0; // goes up on every use, so no two uses tie like time() would
static pthread_mutex_t cache_lock=PTHREAD_MUTEX_INITIALIZER;

// caller holds cache_lock: index of this SHA, -1 if not cached
static int find_entry_by_sha(const char *sha256_hex){
    if(sha256_hex==NULL || sha256_hex[0]=='\0'){
        return -1;
    }
    for(int i=0;i<entry_count;i++){
        if(strcmp(entries[i].sha256,sha256_hex)==0){
            return i;
        }
    }
    return -1;
}

// reads the env settings, makes the folder, hashes what's already in it
void worker_cache_init(void){
    pthread_mutex_lock(&cache_lock);

    // 1. start empty
    memset(entries,0,sizeof(entries));
    entry_count=0;
    total_bytes=0;
    lru_tick=0;

    // 2. folder, OSN_CACHE_DIR or cache
    const char *env_dir=getenv("OSN_CACHE_DIR");
    if(env_dir!=NULL && env_dir[0]!='\0'){
        snprintf(cache_dir,sizeof(cache_dir),"%s",env_dir);
    }else{
        snprintf(cache_dir,sizeof(cache_dir),"%s","cache");
    }

    // 3. size limit, OSN_CACHE_SIZE_MB or 512, bad values fall back to 512
    uint64_t limit_mb=DEFAULT_CACHE_SIZE_MB;
    const char *env_mb=getenv("OSN_CACHE_SIZE_MB");
    if(env_mb!=NULL && env_mb[0]!='\0'){
        char *endptr=NULL;
        unsigned long long parsed=strtoull(env_mb,&endptr,10);
        if(endptr!=env_mb && *endptr=='\0' && parsed>0){
            limit_mb=parsed;
        }
    }
    max_bytes=limit_mb*1024ULL*1024ULL;

    // 4. make sure the folder exists
    if(mkdir(cache_dir,0755)<0 && errno!=EEXIST){
        log_line("WORKER","Warning: could not create cache folder %s: %s",cache_dir,strerror(errno));
    }

    // 5. rebuild the table from the files already there (worker restart)
    DIR *dir=opendir(cache_dir);
    if(dir!=NULL){
        struct dirent *ent;
        while((ent=readdir(dir))!=NULL){
            if(entry_count>=MAX_CACHED_BINARIES){
                break;
            }
            if(strcmp(ent->d_name,".")==0 || strcmp(ent->d_name,"..")==0){
                continue;
            }

            // cache_dir/name, skip if it doesn't fit
            char full_path[1024];
            int n=snprintf(full_path,sizeof(full_path),"%s/%s",cache_dir,ent->d_name);
            if(n<0 || (size_t)n>=sizeof(full_path)){
                continue;
            }

            // only regular files
            struct stat st;
            if(stat(full_path,&st)!=0 || !S_ISREG(st.st_mode)){
                continue;
            }

            // identify it by content, not by name
            char sha[SHA_HEX_LEN];
            if(compute_file_sha256(full_path,sha)!=0){
                continue;
            }
            if(find_entry_by_sha(sha)>=0){
                continue;
            }

            struct cache_entry *e=&entries[entry_count];
            memcpy(e->sha256,sha,SHA_HEX_LEN);
            snprintf(e->filename,sizeof(e->filename),"%s",ent->d_name);
            e->size=(uint64_t)st.st_size;
            e->last_used=++lru_tick;
            e->pin_count=0;

            total_bytes+=e->size;
            entry_count++;
        }
        closedir(dir);
    }

    pthread_mutex_unlock(&cache_lock);
}

// copies up to max cached SHAs into shas (for the register payload), returns how many
int worker_cache_list(char shas[][SHA_HEX_LEN],int max){
    if(shas==NULL || max<=0){
        return 0;
    }
    pthread_mutex_lock(&cache_lock);
    int n=entry_count;
    if(n>max){
        n=max;
    }
    for(int i=0;i<n;i++){
        memcpy(shas[i],entries[i].sha256,SHA_HEX_LEN);
    }
    pthread_mutex_unlock(&cache_lock);
    return n;
}

// stubs until subphase 2.4

// always a miss for now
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
