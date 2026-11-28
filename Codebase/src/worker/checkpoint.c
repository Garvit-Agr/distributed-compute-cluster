#include<stdio.h>
#include<stdint.h>
#include<string.h>
#include<errno.h>
#include<fcntl.h>
#include<dirent.h>
#include<limits.h>
#include<unistd.h>
#include<sys/stat.h>
#include"common.h"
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
    return 0;
}

// job never started: delete its folder and anything staged in it
void checkpoint_discard_staged(int job_id){
    char job_dir[64];
    snprintf(job_dir,sizeof(job_dir),"/tmp/osn_job_%d",job_id);
    rm_rf(job_dir);
}

// stubs until subphase 2.2

int start_checkpoint_poller(int job_id,int sched_fd,const char *ckpt_dir){
    (void)job_id;
    (void)sched_fd;
    (void)ckpt_dir;
    return 0;
}

void stop_and_flush_checkpoint_poller(int job_id,int sched_fd,const char *ckpt_dir){
    (void)job_id;
    (void)sched_fd;
    (void)ckpt_dir;
}
