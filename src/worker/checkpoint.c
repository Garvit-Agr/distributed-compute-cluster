#include<stdio.h>
#include<stdlib.h>
#include<stdint.h>
#include<pthread.h>
#include<time.h>
#include<string.h>
#include<errno.h>
#include<fcntl.h>
#include<dirent.h>
#include<limits.h>
#include<unistd.h>
#include<sys/stat.h>
#include"common.h"
#include"protocol.h"
#include"worker_ops.h"

// checkpoints for a job live in /tmp/osn_job_<id>/checkpoint/state

// deletes a file, or a folder and everything inside it, quietly does nothing if it's gone
static void rm_rf(const char *path){
    struct stat st;
    // lstat so a symlink is removed itself, never followed
    if(lstat(path,&st)!=0){
        return;
    }
    if(!S_ISDIR(st.st_mode)){
        unlink(path);
        return;
    }

    DIR *dir=opendir(path);
    if(dir==NULL){
        return;
    }
    struct dirent *ent;
    while((ent=readdir(dir))!=NULL){
        if(strcmp(ent->d_name,".")==0 || strcmp(ent->d_name,"..")==0){
            continue;
        }
        char child[PATH_MAX];
        int n=snprintf(child,sizeof(child),"%s/%s",path,ent->d_name);
        if(n<0 || (size_t)n>=sizeof(child)){
            continue;
        }
        rm_rf(child);
    }
    closedir(dir);
    rmdir(path);
}

// job ids with a restored checkpoint waiting for their MSG_JOB_ASSIGN
static int staged_ids[MAX_JOBS_PER_HEARTBEAT];
static int staged_used[MAX_JOBS_PER_HEARTBEAT];
static pthread_mutex_t staged_lock=PTHREAD_MUTEX_INITIALIZER;

static void checkpoint_mark_staged(int job_id){
    pthread_mutex_lock(&staged_lock);
    for(int i=0;i<MAX_JOBS_PER_HEARTBEAT;i++){
        if(staged_used[i] && staged_ids[i]==job_id){
            pthread_mutex_unlock(&staged_lock);
            return;
        }
    }
    for(int i=0;i<MAX_JOBS_PER_HEARTBEAT;i++){
        if(!staged_used[i]){
            staged_used[i]=1;
            staged_ids[i]=job_id;
            break;
        }
    }
    pthread_mutex_unlock(&staged_lock);
}

// 1 if a checkpoint was staged for this job and not used yet
int checkpoint_has_staged(int job_id){
    int found=0;
    pthread_mutex_lock(&staged_lock);
    for(int i=0;i<MAX_JOBS_PER_HEARTBEAT;i++){
        if(staged_used[i] && staged_ids[i]==job_id){
            found=1;
            break;
        }
    }
    pthread_mutex_unlock(&staged_lock);
    return found;
}

// job started or was dropped, its staged mark is used up
void checkpoint_clear_staged_flag(int job_id){
    pthread_mutex_lock(&staged_lock);
    for(int i=0;i<MAX_JOBS_PER_HEARTBEAT;i++){
        if(staged_used[i] && staged_ids[i]==job_id){
            staged_used[i]=0;
            staged_ids[i]=0;
        }
    }
    pthread_mutex_unlock(&staged_lock);
}

// writes a restored checkpoint as the job's state file before it starts, 0 ok, -1 error
int checkpoint_stage_for_job(int job_id,const void *data,uint32_t len){
    // bad input never creates folders
    if(len>MAX_CHECKPOINT_BYTES){
        return -1;
    }
    if(len>0 && data==NULL){
        return -1;
    }

    // each path built straight from job_id, so gcc can see it always fits
    char job_dir[64],ckpt_dir[64],tmp_path[64],final_path[64];
    snprintf(job_dir,sizeof(job_dir),"/tmp/osn_job_%d",job_id);
    snprintf(ckpt_dir,sizeof(ckpt_dir),"/tmp/osn_job_%d/checkpoint",job_id);
    snprintf(tmp_path,sizeof(tmp_path),"/tmp/osn_job_%d/checkpoint/state.tmp",job_id);
    snprintf(final_path,sizeof(final_path),"/tmp/osn_job_%d/checkpoint/state",job_id);

    // already existing is fine
    if(mkdir(job_dir,0777)!=0 && errno!=EEXIST){
        return -1;
    }
    if(mkdir(ckpt_dir,0755)!=0 && errno!=EEXIST){
        return -1;
    }

    // O_CLOEXEC so a job forked meanwhile never inherits it
    int fd=open(tmp_path,O_WRONLY|O_CREAT|O_TRUNC|O_CLOEXEC,0644);
    if(fd<0){
        return -1;
    }

    // write() may write less than asked, keep going until all of it is out
    const uint8_t *ptr=(const uint8_t *)data;
    uint32_t written=0;
    while(written<len){
        ssize_t n=write(fd,ptr+written,len-written);
        if(n<0){
            if(errno==EINTR){
                continue;
            }
            close(fd);
            unlink(tmp_path);
            return -1;
        }
        written+=(uint32_t)n;
    }

    if(close(fd)!=0){
        unlink(tmp_path);
        return -1;
    }

    // rename is atomic, the job sees the old state or the full new one, never half
    if(rename(tmp_path,final_path)!=0){
        unlink(tmp_path);
        return -1;
    }
    checkpoint_mark_staged(job_id);
    return 0;
}

// job never started: delete its folder and anything staged in it
void checkpoint_discard_staged(int job_id){
    checkpoint_clear_staged_flag(job_id);
    char job_dir[64];
    snprintf(job_dir,sizeof(job_dir),"/tmp/osn_job_%d",job_id);
    rm_rf(job_dir);
}

// one running job's poller, the job thread owns it from start to stop
struct ckpt_poller_ctx{
    int in_use;
    int job_id;
    int sched_fd;
    char state_path[PATH_MAX];
    pthread_t tid;
    pthread_mutex_t mtx;
    pthread_cond_t cv; // signalled on stop so the thread doesn't sleep out its 500 ms
    int stop_requested;
    int has_seen; // last_* hold the state file we already know about
    time_t last_sec;
    long last_nsec;
    off_t last_size;
};

// same limit as the running job table in process_exec.c
static struct ckpt_poller_ctx pollers[MAX_JOBS_PER_HEARTBEAT];
static pthread_mutex_t pollers_lock=PTHREAD_MUTEX_INITIALIZER;

// mtime down to the nanosecond, so two writes in the same second both count
static void get_stat_mtime(const struct stat *st,time_t *sec,long *nsec){
    *sec=st->st_mtime;
#ifdef __APPLE__
    *nsec=st->st_mtimespec.tv_nsec;
#else
    *nsec=st->st_mtim.tv_nsec;
#endif
}

// sends the state file to the scheduler if it changed since we last looked
static void check_and_send_checkpoint(struct ckpt_poller_ctx *ctx){
    struct stat st;
    if(stat(ctx->state_path,&st)!=0 || !S_ISREG(st.st_mode)){
        return;
    }
    time_t sec;
    long nsec;
    get_stat_mtime(&st,&sec,&nsec);

    // same as the restored file or the last one sent
    if(ctx->has_seen && sec==ctx->last_sec && nsec==ctx->last_nsec && st.st_size==ctx->last_size){
        return;
    }
    // remember it even if we skip it below, so a bad file isn't checked again every poll
    ctx->has_seen=1;
    ctx->last_sec=sec;
    ctx->last_nsec=nsec;
    ctx->last_size=st.st_size;

    if(st.st_size<=0 || st.st_size>MAX_CHECKPOINT_BYTES){
        return;
    }

    int fd=open(ctx->state_path,O_RDONLY|O_CLOEXEC);
    if(fd<0){
        return;
    }

    // header + up to 256 KB on the heap, too big for a thread's stack on macOS
    size_t head=sizeof(struct checkpoint_payload);
    uint8_t *pkt=malloc(head+MAX_CHECKPOINT_BYTES);
    if(pkt==NULL){
        close(fd);
        return;
    }

    // the job may rewrite it any moment, read at most MAX_CHECKPOINT_BYTES of what's there
    size_t total=0;
    while(total<(size_t)st.st_size && total<MAX_CHECKPOINT_BYTES){
        ssize_t r=read(fd,pkt+head+total,MAX_CHECKPOINT_BYTES-total);
        if(r<0){
            if(errno==EINTR){
                continue;
            }
            close(fd);
            free(pkt);
            return;
        }
        if(r==0){
            break;
        }
        total+=(size_t)r;
    }
    close(fd);

    if(total>0){
        struct checkpoint_payload *hdr=(struct checkpoint_payload *)pkt;
        hdr->job_id=ctx->job_id;
        hdr->ckpt_num=0; // the scheduler numbers them
        hdr->data_len=(uint32_t)total;
        send_packet(ctx->sched_fd,MSG_CHECKPOINT,pkt,(uint32_t)(head+total));
    }
    free(pkt);
}

// wakes every CHECKPOINT_POLL_MS until stop is asked
static void *poller_thread_fn(void *raw){
    struct ckpt_poller_ctx *ctx=raw;
    pthread_mutex_lock(&ctx->mtx);
    while(!ctx->stop_requested){
        // absolute deadline now + 500 ms, nsec carried into sec
        struct timespec ts;
        clock_gettime(CLOCK_REALTIME,&ts);
        ts.tv_nsec+=(long)CHECKPOINT_POLL_MS*1000000L;
        while(ts.tv_nsec>=1000000000L){
            ts.tv_sec++;
            ts.tv_nsec-=1000000000L;
        }
        pthread_cond_timedwait(&ctx->cv,&ctx->mtx,&ts);
        if(ctx->stop_requested){
            break;
        }
        // no lock while reading the file and sending
        pthread_mutex_unlock(&ctx->mtx);
        check_and_send_checkpoint(ctx);
        pthread_mutex_lock(&ctx->mtx);
    }
    pthread_mutex_unlock(&ctx->mtx);
    return NULL;
}

// job started: watch <ckpt_dir>/state, 0 ok, -1 no free slot or no thread
int start_checkpoint_poller(int job_id,int sched_fd,const char *ckpt_dir){
    if(ckpt_dir==NULL){
        return -1;
    }
    pthread_mutex_lock(&pollers_lock);
    struct ckpt_poller_ctx *ctx=NULL;
    for(int i=0;i<MAX_JOBS_PER_HEARTBEAT;i++){
        if(!pollers[i].in_use){
            ctx=&pollers[i];
            break;
        }
    }
    if(ctx==NULL){
        pthread_mutex_unlock(&pollers_lock);
        return -1;
    }
    memset(ctx,0,sizeof(*ctx));
    ctx->in_use=1;
    ctx->job_id=job_id;
    ctx->sched_fd=sched_fd;
    snprintf(ctx->state_path,sizeof(ctx->state_path),"%s/state",ckpt_dir);
    pthread_mutex_unlock(&pollers_lock);

    // a restored checkpoint is already known, don't send it straight back
    struct stat st;
    if(stat(ctx->state_path,&st)==0 && S_ISREG(st.st_mode)){
        ctx->has_seen=1;
        get_stat_mtime(&st,&ctx->last_sec,&ctx->last_nsec);
        ctx->last_size=st.st_size;
    }

    pthread_mutex_init(&ctx->mtx,NULL);
    pthread_cond_init(&ctx->cv,NULL);
    if(pthread_create(&ctx->tid,NULL,poller_thread_fn,ctx)!=0){
        pthread_cond_destroy(&ctx->cv);
        pthread_mutex_destroy(&ctx->mtx);
        pthread_mutex_lock(&pollers_lock);
        ctx->in_use=0;
        pthread_mutex_unlock(&pollers_lock);
        return -1;
    }
    return 0;
}

// job ended: stop the thread, then one last check so a checkpoint from the SIGTERM handler goes out before MSG_JOB_COMPLETE
void stop_and_flush_checkpoint_poller(int job_id,int sched_fd,const char *ckpt_dir){
    (void)sched_fd;
    (void)ckpt_dir;

    pthread_mutex_lock(&pollers_lock);
    struct ckpt_poller_ctx *ctx=NULL;
    for(int i=0;i<MAX_JOBS_PER_HEARTBEAT;i++){
        if(pollers[i].in_use && pollers[i].job_id==job_id){
            ctx=&pollers[i];
            break;
        }
    }
    pthread_mutex_unlock(&pollers_lock);
    if(ctx==NULL){
        return;
    }

    pthread_mutex_lock(&ctx->mtx);
    ctx->stop_requested=1;
    pthread_cond_signal(&ctx->cv);
    pthread_mutex_unlock(&ctx->mtx);
    pthread_join(ctx->tid,NULL);

    // final flush
    check_and_send_checkpoint(ctx);

    pthread_cond_destroy(&ctx->cv);
    pthread_mutex_destroy(&ctx->mtx);
    pthread_mutex_lock(&pollers_lock);
    ctx->in_use=0;
    pthread_mutex_unlock(&pollers_lock);
}
