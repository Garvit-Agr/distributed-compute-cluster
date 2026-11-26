#include<dirent.h>
#include<errno.h>
#include<fcntl.h>
#include<pthread.h>
#include<stdint.h>
#include<stdio.h>
#include<stdlib.h>
#include<string.h>
#include<sys/stat.h>
#include<unistd.h>
#include"common.h"
#include"protocol.h"
#include"worker_ops.h"

// from main.c, "WORKER <id>" once registered
extern char worker_tag[];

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
static unsigned int tmp_counter=0; // unique temp file names when two jobs store at once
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
            // skips . and .., hidden files and our own temp copies
            if(ent->d_name[0]=='.'){
                // leftover temp copy from a crash mid store, delete it
                if(strncmp(ent->d_name,".tmp_",5)==0){
                    char tmp_path[1024];
                    int t=snprintf(tmp_path,sizeof(tmp_path),"%s/%s",cache_dir,ent->d_name);
                    if(t>0 && (size_t)t<sizeof(tmp_path)){
                        unlink(tmp_path);
                    }
                }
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

// caller holds cache_lock: frees slot idx, last entry moves into the gap
static void remove_entry_at(int idx){
    if(entries[idx].size<=total_bytes){
        total_bytes-=entries[idx].size;
    }else{
        total_bytes=0;
    }
    if(idx!=entry_count-1){
        entries[idx]=entries[entry_count-1];
    }
    entry_count--;
}

// caller holds cache_lock: oldest unpinned entry, skipping protected_sha, -1 if none
static int find_lru_victim(const char *protected_sha){
    int victim_idx=-1;
    uint64_t oldest_tick=UINT64_MAX;
    for(int i=0;i<entry_count;i++){
        if(entries[i].pin_count>0){
            continue;
        }
        if(protected_sha!=NULL && strcmp(entries[i].sha256,protected_sha)==0){
            continue;
        }
        if(entries[i].last_used<oldest_tick){
            oldest_tick=entries[i].last_used;
            victim_idx=i;
        }
    }
    return victim_idx;
}

// caller holds cache_lock: deletes the victim's file, remembers its sha, drops it from the table
static void evict_entry(int v,char evicted[][SHA_HEX_LEN],int *evicted_count){
    char victim_path[1024];
    int n=snprintf(victim_path,sizeof(victim_path),"%s/%s",cache_dir,entries[v].filename);
    if(n>0 && (size_t)n<sizeof(victim_path)){
        unlink(victim_path);
    }
    // file is <sha>_<name>, log just the name part
    const char *shown=strchr(entries[v].filename,'_');
    shown=(shown!=NULL) ? shown+1 : entries[v].filename;
    log_line(worker_tag,"Cache full, evicted %s (sha %.8s...)",shown,entries[v].sha256);
    memcpy(evicted[*evicted_count],entries[v].sha256,SHA_HEX_LEN);
    (*evicted_count)++;
    remove_entry_at(v);
}

// no lock: copy src to a temp file in the same folder, then rename, so a half copy never has the real name
static int copy_file_atomic(const char *src_path,const char *tmp_path,const char *dst_path,uint64_t *out_size){
    FILE *in_fp=fopen(src_path,"rb");
    if(in_fp==NULL){
        return -1;
    }
    FILE *out_fp=fopen(tmp_path,"wb");
    if(out_fp==NULL){
        fclose(in_fp);
        return -1;
    }
    // jobs forked while we copy must not inherit this file
    fcntl(fileno(out_fp),F_SETFD,FD_CLOEXEC);

    unsigned char buf[8192];
    uint64_t written=0;
    size_t n;
    while((n=fread(buf,1,sizeof(buf),in_fp))>0){
        if(fwrite(buf,1,n,out_fp)!=n){
            fclose(in_fp);
            fclose(out_fp);
            unlink(tmp_path);
            return -1;
        }
        written+=n;
    }

    int err=ferror(in_fp);
    fclose(in_fp);
    if(fclose(out_fp)!=0 || err!=0){
        unlink(tmp_path);
        return -1;
    }

    chmod(tmp_path,0755);
    if(rename(tmp_path,dst_path)!=0){
        unlink(tmp_path);
        return -1;
    }
    *out_size=written;
    return 0;
}

// 0 and the cached file's path on a hit (counts as a use), -1 on a miss or if the file vanished
int worker_cache_lookup(const char *sha256_hex,char *out_path,size_t len){
    if(sha256_hex==NULL || sha256_hex[0]=='\0' || out_path==NULL || len==0){
        return -1;
    }
    pthread_mutex_lock(&cache_lock);
    int idx=find_entry_by_sha(sha256_hex);
    if(idx<0){
        pthread_mutex_unlock(&cache_lock);
        return -1;
    }

    char full_path[1024];
    int n=snprintf(full_path,sizeof(full_path),"%s/%s",cache_dir,entries[idx].filename);
    if(n<0 || (size_t)n>=sizeof(full_path)){
        pthread_mutex_unlock(&cache_lock);
        return -1;
    }

    // deleted by hand, forget it so main.c reports it missing
    if(access(full_path,R_OK)!=0){
        remove_entry_at(idx);
        pthread_mutex_unlock(&cache_lock);
        return -1;
    }

    // caller's buffer too small
    if((size_t)n>=len){
        pthread_mutex_unlock(&cache_lock);
        return -1;
    }

    entries[idx].last_used=++lru_tick;
    memcpy(out_path,full_path,(size_t)n+1);
    pthread_mutex_unlock(&cache_lock);
    return 0;
}

// a running job uses it, so eviction skips it
void worker_cache_pin(const char *sha256_hex){
    if(sha256_hex==NULL || sha256_hex[0]=='\0'){
        return;
    }
    pthread_mutex_lock(&cache_lock);
    int idx=find_entry_by_sha(sha256_hex);
    if(idx>=0){
        entries[idx].pin_count++;
        entries[idx].last_used=++lru_tick;
    }
    pthread_mutex_unlock(&cache_lock);
}

// job done with it, never below 0
void worker_cache_unpin(const char *sha256_hex){
    if(sha256_hex==NULL || sha256_hex[0]=='\0'){
        return;
    }
    pthread_mutex_lock(&cache_lock);
    int idx=find_entry_by_sha(sha256_hex);
    if(idx>=0 && entries[idx].pin_count>0){
        entries[idx].pin_count--;
    }
    pthread_mutex_unlock(&cache_lock);
}

// copies a freshly received binary into the cache as <sha>_<name>, evicts LRU files past the limit
// and tells the scheduler about each one, 0 ok, -1 not stored
int worker_cache_store(const char *sha256_hex,const char *name,const char *src_path,int sched_fd){
    if(sha256_hex==NULL || sha256_hex[0]=='\0' || src_path==NULL){
        return -1;
    }

    // 1. already cached: just count it as used
    pthread_mutex_lock(&cache_lock);
    int existing=find_entry_by_sha(sha256_hex);
    if(existing>=0){
        entries[existing].last_used=++lru_tick;
        pthread_mutex_unlock(&cache_lock);
        return 0;
    }
    char local_dir[512];
    snprintf(local_dir,sizeof(local_dir),"%s",cache_dir);
    unsigned int my_tmp=++tmp_counter;
    pthread_mutex_unlock(&cache_lock);

    // 2. file name per PDF 13: name and hash, no folders from the job's path
    const char *base="binary";
    if(name!=NULL && name[0]!='\0'){
        const char *slash=strrchr(name,'/');
        base=(slash!=NULL) ? slash+1 : name;
    }
    char filename[256];
    int n=snprintf(filename,sizeof(filename),"%s_%s",sha256_hex,base);
    if(n<0 || (size_t)n>=sizeof(filename) || base[0]=='\0'){
        snprintf(filename,sizeof(filename),"%s",sha256_hex);
    }

    char dst_path[1024],tmp_path[1024];
    n=snprintf(dst_path,sizeof(dst_path),"%s/%s",local_dir,filename);
    if(n<0 || (size_t)n>=sizeof(dst_path)){
        return -1;
    }
    n=snprintf(tmp_path,sizeof(tmp_path),"%s/.tmp_%d_%u",local_dir,(int)getpid(),my_tmp);
    if(n<0 || (size_t)n>=sizeof(tmp_path)){
        return -1;
    }

    // the disk copy happens without the lock
    uint64_t file_size=0;
    if(copy_file_atomic(src_path,tmp_path,dst_path,&file_size)!=0){
        return -1;
    }

    // 3. add to the table and evict under the lock
    char evicted[MAX_CACHED_BINARIES][SHA_HEX_LEN];
    int evicted_count=0;

    pthread_mutex_lock(&cache_lock);

    // another job stored the same binary while we copied
    existing=find_entry_by_sha(sha256_hex);
    if(existing>=0){
        entries[existing].last_used=++lru_tick;
        // same bytes under a different name, drop our extra copy
        if(strcmp(entries[existing].filename,filename)!=0){
            unlink(dst_path);
        }
        pthread_mutex_unlock(&cache_lock);
        return 0;
    }

    // table full: one unpinned entry has to go to free a slot
    if(entry_count>=MAX_CACHED_BINARIES){
        int v=find_lru_victim(NULL);
        if(v<0){
            pthread_mutex_unlock(&cache_lock);
            unlink(dst_path);
            return -1;
        }
        evict_entry(v,evicted,&evicted_count);
    }

    struct cache_entry *e=&entries[entry_count];
    snprintf(e->sha256,sizeof(e->sha256),"%s",sha256_hex);
    snprintf(e->filename,sizeof(e->filename),"%s",filename);
    e->size=file_size;
    e->last_used=++lru_tick;
    e->pin_count=0;
    total_bytes+=file_size;
    entry_count++;

    // over the size limit: oldest unpinned first, never the one just stored
    while(total_bytes>max_bytes){
        int v=find_lru_victim(sha256_hex);
        if(v<0){
            break;
        }
        evict_entry(v,evicted,&evicted_count);
    }

    pthread_mutex_unlock(&cache_lock);

    // 4. tell the scheduler, never while holding the lock
    if(sched_fd>=0){
        for(int i=0;i<evicted_count;i++){
            struct cache_evict_payload ev;
            memset(&ev,0,sizeof(ev));
            memcpy(ev.sha256_hex,evicted[i],SHA_HEX_LEN);
            send_packet(sched_fd,MSG_CACHE_EVICT_NOTIFY,&ev,sizeof(ev));
        }
    }
    return 0;
}
